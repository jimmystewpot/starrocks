// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.extension.warehouse;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.proc.ProcResult;
import com.starrocks.extension.DefaultExtensionContext;
import com.starrocks.extension.ExtensionContext;
import com.starrocks.extension.JarScanner;
import com.starrocks.extension.SRModule;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.gson.DefaultGsonBuilderFactory;
import com.starrocks.persist.gson.IGsonBuilderFactory;
import com.starrocks.qe.ShowResultMetaFactory;
import com.starrocks.qe.ShowResultSetMetaData;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.warehouse.ShowNodesStmt;
import com.starrocks.sql.ast.warehouse.ShowWarehousesStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ManagedWarehouseTest {
    private boolean prevEnableMultiWarehouse;
    private long prevDrainQuietSec;

    @BeforeEach
    public void setUp() {
        prevEnableMultiWarehouse = Config.enable_multi_warehouse;
        prevDrainQuietSec = Config.warehouse_cngroup_drain_quiet_sec;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_multi_warehouse = prevEnableMultiWarehouse;
        Config.warehouse_cngroup_drain_quiet_sec = prevDrainQuietSec;
    }

    @Test
    public void testGsonRoundTripAndFactoryIdempotency() {
        MultiWarehouseGsonBuilderFactory factory1 = new MultiWarehouseGsonBuilderFactory();
        MultiWarehouseGsonBuilderFactory factory2 = new MultiWarehouseGsonBuilderFactory();
        // Calling create() multiple times across instances must be idempotent
        factory1.create();
        factory1.create();
        Gson gson = factory2.create().create();

        long createTime = 1_700_000_000_000L;
        long resumeTime = 1_700_000_050_000L;
        long updateTime = 1_700_000_100_000L;
        CNGroupMeta cnGroup = new CNGroupMeta(101L, CNGroupMeta.DEFAULT_CNGROUP_NAME, 2001L, true, createTime,
                Map.of("k", "v"));
        ManagedWarehouse wh = new ManagedWarehouse(
                10L,
                "wh_bi",
                "BI warehouse",
                WarehouseState.SUSPENDED,
                createTime,
                resumeTime,
                updateTime,
                Map.of(101L, cnGroup),
                Map.of(
                        WarehousePropertyValidator.PROP_SIZE, "x4",
                        WarehousePropertyValidator.PROP_REPLICA_NUM, "2",
                        "session.query_timeout", "60"));

        String jsonFromConcrete = gson.toJson(wh);
        String jsonFromBase = gson.toJson(wh, Warehouse.class);

        JsonObject concreteObj = JsonParser.parseString(jsonFromConcrete).getAsJsonObject();
        JsonObject baseObj = JsonParser.parseString(jsonFromBase).getAsJsonObject();
        assertThat(concreteObj.get("clazz").getAsString()).isEqualTo("ManagedWarehouse");
        assertThat(baseObj.get("clazz").getAsString()).isEqualTo("ManagedWarehouse");

        Warehouse restoredBase = gson.fromJson(jsonFromBase, Warehouse.class);
        assertThat(restoredBase).isInstanceOf(ManagedWarehouse.class);
        ManagedWarehouse restored = (ManagedWarehouse) restoredBase;
        assertThat(restored.getId()).isEqualTo(10L);
        assertThat(restored.getName()).isEqualTo("wh_bi");
        assertThat(restored.getComment()).isEqualTo("BI warehouse");
        assertThat(restored.getState()).isEqualTo(WarehouseState.SUSPENDED);
        assertThat(restored.getCreateTime()).isEqualTo(createTime);
        assertThat(restored.getResumeTime()).isEqualTo(resumeTime);
        assertThat(restored.getUpdateTime()).isEqualTo(updateTime);
        assertThat(restored.getCnGroups()).containsExactlyEntriesOf(Map.of(101L, cnGroup));
        assertThat(restored.getProperties()).containsExactlyInAnyOrderEntriesOf(wh.getProperties());
        assertThat(restored).isEqualTo(wh);
    }

    @Test
    public void testExtensionBootstrapFlagOnOffAndInitError() {
        MultiWarehouseExtension extension = new MultiWarehouseExtension();

        Config.enable_multi_warehouse = false;
        DefaultExtensionContext disabledCtx = new DefaultExtensionContext();
        extension.onLoad(disabledCtx);
        assertThat(disabledCtx.get(IGsonBuilderFactory.class))
                .isExactlyInstanceOf(DefaultGsonBuilderFactory.class);

        Config.enable_multi_warehouse = true;
        DefaultExtensionContext enabledCtx = new DefaultExtensionContext();
        extension.onLoad(enabledCtx);
        assertThat(enabledCtx.get(IGsonBuilderFactory.class))
                .isInstanceOf(MultiWarehouseGsonBuilderFactory.class);

        ExtensionContext failingCtx = Mockito.mock(ExtensionContext.class);
        Mockito.doThrow(new RuntimeException("boom"))
                .when(failingCtx).register(Mockito.eq(IGsonBuilderFactory.class), Mockito.any());
        assertThatThrownBy(() -> extension.onLoad(failingCtx))
                .isInstanceOf(MultiWarehouseInitError.class)
                .isInstanceOf(Error.class);
    }

    @Test
    public void testStateTransitionsAvailabilityAndSessionVariables() {
        long t0 = 1_700_000_000_000L;
        ManagedWarehouse running = ManagedWarehouse.create(
                20L,
                "wh_etl",
                "ETL",
                301L,
                4001L,
                Map.of(
                        WarehousePropertyValidator.PROP_SIZE, "x2",
                        WarehousePropertyValidator.PROP_REPLICA_NUM, "1",
                        "session.query_timeout", "60",
                        "session.exec_mem_limit", "4294967296",
                        WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "8"),
                t0);

        assertThat(running.isAvailable()).isTrue();
        assertThat(running.getState()).isEqualTo(WarehouseState.RUNNING);
        assertThat(running.getCreateTime()).isEqualTo(t0);
        assertThat(running.getResumeTime()).isEqualTo(t0);
        assertThat(running.getUpdateTime()).isEqualTo(t0);
        assertThat(running.getPrimaryWorkerGroupId()).isEqualTo(4001L);
        assertThat(running.getAnyWorkerGroupId()).isEqualTo(4001L);
        assertThat(running.getWorkerGroupIds()).containsExactly(4001L);
        assertThat(running.getProperty(WarehousePropertyValidator.PROP_SIZE)).contains("x2");
        assertThat(running.getProperty("missing")).isEmpty();
        assertThat(running.getWarehouseSessionVariable())
                .containsExactlyInAnyOrderEntriesOf(Map.of(
                        "query_timeout", "60",
                        "exec_mem_limit", "4294967296"));

        long t1 = t0 + 10_000L;
        ManagedWarehouse suspended = running.withState(WarehouseState.SUSPENDED, t1);
        assertThat(suspended.isAvailable()).isFalse();
        assertThat(suspended.getState()).isEqualTo(WarehouseState.SUSPENDED);
        assertThat(suspended.getCreateTime()).isEqualTo(t0);
        assertThat(suspended.getResumeTime()).isEqualTo(t0);
        assertThat(suspended.getUpdateTime()).isEqualTo(t1);

        long t2 = t0 + 20_000L;
        ManagedWarehouse resumed = suspended.withState(WarehouseState.RUNNING, t2);
        assertThat(resumed.isAvailable()).isTrue();
        assertThat(resumed.getState()).isEqualTo(WarehouseState.RUNNING);
        assertThat(resumed.getCreateTime()).isEqualTo(t0);
        assertThat(resumed.getResumeTime()).isEqualTo(t2);
        assertThat(resumed.getUpdateTime()).isEqualTo(t2);

        long t3 = t0 + 30_000L;
        ManagedWarehouse updated = resumed.withProperties(
                Map.of(WarehousePropertyValidator.PROP_SIZE, "x2", WarehousePropertyValidator.PROP_REPLICA_NUM, "2"),
                "Updated comment",
                t3);
        assertThat(updated.getComment()).isEqualTo("Updated comment");
        assertThat(updated.getProperty(WarehousePropertyValidator.PROP_REPLICA_NUM)).contains("2");
        assertThat(updated.getUpdateTime()).isEqualTo(t3);
        assertThat(updated.getCreateTime()).isEqualTo(t0);
        assertThat(updated.getResumeTime()).isEqualTo(t2);
        assertThat(updated.getWarehouseSessionVariable()).isEmpty();
    }

    @Test
    public void testShowWarehousesAndShowNodesExactSchemas() {
        long createTime = 1_700_000_000_000L;
        ManagedWarehouse wh = ManagedWarehouse.create(
                42L,
                "wh_analytics",
                "Analytics",
                1001L,
                5001L,
                Map.of(WarehousePropertyValidator.PROP_SIZE, "x4", WarehousePropertyValidator.PROP_REPLICA_NUM, "2"),
                createTime);

        ComputeNode aliveCn = new ComputeNode(101L, "10.0.0.1", 9050);
        aliveCn.setWarehouseId(42L);
        aliveCn.setWorkerGroupId(5001L);
        aliveCn.setBePort(9060);
        aliveCn.setHttpPort(8040);
        aliveCn.setBrpcPort(8060);
        aliveCn.setStarletPort(9070);
        aliveCn.setVersion("4.2.0");
        aliveCn.setCpuCores(16);
        aliveCn.setMemLimitBytes(1000L);
        aliveCn.updateResourceUsage(3, 250L, 450);
        aliveCn.setAlive(true);

        ComputeNode deadCn = new ComputeNode(102L, "10.0.0.2", 9050);
        deadCn.setWarehouseId(42L);
        deadCn.setWorkerGroupId(5001L);
        deadCn.setStarletPort(9070);
        deadCn.setAlive(false);

        ComputeNode otherWhCn = new ComputeNode(103L, "10.0.0.3", 9050);
        otherWhCn.setWarehouseId(99L);
        otherWhCn.setWorkerGroupId(9999L);
        otherWhCn.setAlive(true);

        SystemInfoService infoService = Mockito.mock(SystemInfoService.class);
        Mockito.when(infoService.backendAndComputeNodeStream())
                .thenAnswer(inv -> java.util.stream.Stream.of(aliveCn, deadCn, otherWhCn));

        BaseSlotTracker tracker = Mockito.mock(BaseSlotTracker.class);
        Mockito.when(tracker.getCurrentCurrency()).thenReturn(5);
        Mockito.when(tracker.getQueuePendingLength()).thenReturn(2L);

        BaseSlotManager slotManager = Mockito.mock(BaseSlotManager.class);
        Mockito.when(slotManager.getSlotTracker(42L)).thenReturn(tracker);

        StarOSAgent starOSAgent = Mockito.mock(StarOSAgent.class);
        Mockito.when(starOSAgent.getWorkerIdByNodeId(101L)).thenReturn(777L);
        Mockito.when(starOSAgent.getWorkerIdByNodeId(102L)).thenReturn(-1L);

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(infoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            ShowResultSetMetaData whMeta = new ShowResultMetaFactory().getMetadata(new ShowWarehousesStmt(null));
            assertThat(whMeta.getColumnCount()).isEqualTo(14);

            List<String> whRow = wh.getWarehouseInfo();
            assertThat(whRow).hasSize(14);
            assertThat(whRow.get(0)).isEqualTo("42");
            assertThat(whRow.get(1)).isEqualTo("wh_analytics");
            assertThat(whRow.get(2)).isEqualTo("RUNNING");
            assertThat(whRow.get(3)).isEqualTo("2");
            assertThat(whRow.get(4)).isEqualTo("1");
            assertThat(whRow.get(5)).isEqualTo("1");
            assertThat(whRow.get(6)).isEqualTo("1");
            assertThat(whRow.get(7)).isEqualTo("5");
            assertThat(whRow.get(8)).isEqualTo("2");
            assertThat(whRow.get(9)).isNotEmpty();
            assertThat(whRow.get(10)).isNotEmpty();
            assertThat(whRow.get(11)).isNotEmpty();
            assertThat(whRow.get(12)).contains("x4");
            assertThat(whRow.get(13)).isEqualTo("Analytics");

            ManagedWarehouse suspended = wh.withState(WarehouseState.SUSPENDED, createTime + 1000L);
            assertThat(suspended.withState(WarehouseState.SUSPENDED, createTime + 2000L)).isSameAs(suspended);
            ManagedWarehouse keptComment = wh.withProperties(Map.of("size", "x4"), null, createTime + 3000L);
            assertThat(keptComment.getComment()).isEqualTo("Analytics");

            List<String> suspendedRow = suspended.getWarehouseInfo();
            assertThat(suspendedRow.get(2)).isEqualTo("SUSPENDED");
            assertThat(suspendedRow.get(6)).isEqualTo("0");

            ShowResultSetMetaData nodesMeta = new ShowResultMetaFactory()
                    .getMetadata(new ShowNodesStmt(null, "wh_analytics", null, NodePosition.ZERO));
            assertThat(nodesMeta.getColumnCount()).isEqualTo(21);

            List<List<String>> nodeRows = wh.getWarehouseNodesInfo();
            assertThat(nodeRows).hasSize(2);
            List<String> row1 = nodeRows.get(0);
            assertThat(row1).hasSize(21);
            assertThat(row1.get(0)).isEqualTo("wh_analytics");
            assertThat(row1.get(1)).isEqualTo("1001");
            assertThat(row1.get(2)).isEqualTo("5001");
            assertThat(row1.get(3)).isEqualTo("101");
            assertThat(row1.get(4)).isEqualTo("777");
            assertThat(row1.get(5)).isEqualTo("10.0.0.1");
            assertThat(row1.get(6)).isEqualTo("9050");
            assertThat(row1.get(7)).isEqualTo("9060");
            assertThat(row1.get(8)).isEqualTo("8040");
            assertThat(row1.get(9)).isEqualTo("8060");
            assertThat(row1.get(10)).isEqualTo("9070");
            assertThat(row1.get(13)).isEqualTo("true");
            assertThat(row1.get(15)).isEqualTo("4.2.0");
            assertThat(row1.get(16)).isEqualTo("3");
            assertThat(row1.get(17)).isEqualTo("16");
            assertThat(row1.get(18)).isEqualTo("25.00 %");
            assertThat(row1.get(19)).isEqualTo("45.0 %");
            assertThat(row1.get(20)).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);

            List<String> row2 = nodeRows.get(1);
            assertThat(row2).hasSize(21);
            assertThat(row2.get(3)).isEqualTo("102");
            assertThat(row2.get(4)).isEqualTo("-1");
            assertThat(row2.get(13)).isEqualTo("false");

            ProcResult procResult = wh.fetchResult();
            assertThat(procResult.getColumnNames()).contains(
                    "CNGroupId", "CNGroupName", "WorkerGroupId", "Enabled", "CoreMismatch");
            assertThat(procResult.getRows()).hasSize(1);
            assertThat(procResult.getRows().get(0)).hasSize(procResult.getColumnNames().size());
            assertThat(procResult.getRows().get(0).get(1)).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);
        }
    }

    @Test
    public void testPartialJsonDefaultsAndJarScannerDiscovery(@TempDir Path tempDir) throws IOException {
        Gson gson = new MultiWarehouseGsonBuilderFactory().create().create();
        Warehouse partialBase = gson.fromJson(
                "{\"clazz\":\"ManagedWarehouse\",\"id\":7,\"name\":\"partial_wh\"}", Warehouse.class);
        assertThat(partialBase).isInstanceOf(ManagedWarehouse.class);
        ManagedWarehouse partial = (ManagedWarehouse) partialBase;
        assertThat(partial.getState()).isEqualTo(WarehouseState.RUNNING);
        assertThat(partial.getCnGroups()).isEmpty();
        assertThat(partial.getProperties()).isEmpty();
        assertThat(partial.getWorkerGroupIds()).isEmpty();
        assertThat(partial.getAnyWorkerGroupId()).isNull();
        assertThat(partial.getWarehouseSessionVariable()).isEmpty();

        SRModule annotation = MultiWarehouseExtension.class.getAnnotation(SRModule.class);
        assertThat(annotation).isNotNull();
        assertThat(annotation.name()).isEqualTo("multi-warehouse");

        // JarScanner discovers *ext.jar only
        Path nonExtJar = tempDir.resolve("fe-ext-warehouse-main.jar");
        writeExtensionClassJar(nonExtJar);
        JarScanner scanner = new JarScanner();
        assertThat(scanner.scanJarDirectory(tempDir.toString())).isEmpty();

        Path extJar = tempDir.resolve("starrocks-warehouse-ext.jar");
        Files.move(nonExtJar, extJar);
        Set<Class<?>> discovered = scanner.scanJarDirectory(tempDir.toString());
        assertThat(discovered).hasSize(1);
        assertThat(discovered.iterator().next().getName()).isEqualTo(MultiWarehouseExtension.class.getName());
    }

    private static void writeExtensionClassJar(Path jarPath) throws IOException {
        String resourceName = MultiWarehouseExtension.class.getName().replace('.', '/') + ".class";
        try (InputStream in = MultiWarehouseExtension.class.getClassLoader().getResourceAsStream(resourceName);
                OutputStream out = Files.newOutputStream(jarPath);
                JarOutputStream jos = new JarOutputStream(out)) {
            assertThat(in).isNotNull();
            jos.putNextEntry(new JarEntry(resourceName));
            in.transferTo(jos);
            jos.closeEntry();
        }
    }

    @Test
    public void testAddAndRemoveNodeCNGroup() throws DdlException {
        ManagedWarehouse wh = ManagedWarehouse.create(
                55L, "wh_nodes", "", 11L, 6001L, Map.of(), 1_700_000_000_000L);

        ComputeNode node = new ComputeNode(1L, "10.0.0.10", 9050);
        wh.addNodeToCNGroup(node, "");
        assertThat(node.getWarehouseId()).isEqualTo(55L);
        assertThat(node.getWorkerGroupId()).isEqualTo(6001L);

        ComputeNode node2 = new ComputeNode(2L, "10.0.0.11", 9050);
        wh.addNodeToCNGroup(node2, null);
        assertThat(node2.getWarehouseId()).isEqualTo(55L);
        assertThat(node2.getWorkerGroupId()).isEqualTo(6001L);

        assertThatThrownBy(() -> wh.addNodeToCNGroup(node, "custom_cngroup"))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("custom_cngroup");

        wh.validateRemoveNodeFromCNGroup(node, "");
        wh.validateRemoveNodeFromCNGroup(node, null);
        assertThatThrownBy(() -> wh.validateRemoveNodeFromCNGroup(node, "custom_cngroup"))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("custom_cngroup");

        assertThatThrownBy(() -> wh.createCNGroup(null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");
        assertThatThrownBy(() -> wh.dropCNGroup(null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");
        assertThatThrownBy(() -> wh.enableCNGroup(null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");
        assertThatThrownBy(() -> wh.disableCNGroup(null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");
        assertThatThrownBy(() -> wh.alterCNGroup(null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");
    }

    @Test
    public void testMultiCNGroupOrderingPrimaryFirstAndImmutableTransitions() throws DdlException {
        long t0 = 1_700_000_000_000L;
        ManagedWarehouse wh = ManagedWarehouse.create(
                70L, "wh_multi", "multi", 10L, 7001L, Map.of("size", "x2"), t0);
        assertThat(wh.hasMultipleCNGroups()).isFalse();
        assertThat(wh.getCNGroupByName(CNGroupMeta.DEFAULT_CNGROUP_NAME)).isNotNull();
        assertThat(wh.getCNGroupByWorkerGroupId(7001L)).isNotNull();

        // Add burst group with priority=1 (higher priority / lower number than primary's default 100)
        CNGroupMeta burstLowPrio = new CNGroupMeta(
                20L, "cg_burst_high", 7002L, true, t0 + 2000L,
                t0 + 2000L, 0L, "high prio", Map.of(WarehousePropertyValidator.PROP_PRIORITY, "1"));
        // Two groups with identical priority=50, different createTime
        CNGroupMeta burstMidLate = new CNGroupMeta(
                21L, "cg_mid_late", 7003L, true, t0 + 3000L,
                t0 + 3000L, 0L, "", Map.of(WarehousePropertyValidator.PROP_PRIORITY, "50"));
        CNGroupMeta burstMidEarlyHigherId = new CNGroupMeta(
                25L, "cg_mid_early_b", 7004L, true, t0 + 1000L,
                t0 + 1000L, 0L, "", Map.of(WarehousePropertyValidator.PROP_PRIORITY, "50"));
        CNGroupMeta burstMidEarlyLowerId = new CNGroupMeta(
                22L, "cg_mid_early_a", 7005L, true, t0 + 1000L,
                t0 + 1000L, 0L, "", Map.of(WarehousePropertyValidator.PROP_PRIORITY, "50"));

        wh = wh.withAddedCNGroup(burstMidLate, t0 + 3000L)
                .withAddedCNGroup(burstLowPrio, t0 + 4000L)
                .withAddedCNGroup(burstMidEarlyHigherId, t0 + 5000L)
                .withAddedCNGroup(burstMidEarlyLowerId, t0 + 6000L);

        assertThat(wh.hasMultipleCNGroups()).isTrue();
        assertThat(wh.getOrderedCNGroups())
                .extracting(CNGroupMeta::getName)
                .containsExactly(
                        CNGroupMeta.DEFAULT_CNGROUP_NAME,
                        "cg_burst_high",
                        "cg_mid_early_a",
                        "cg_mid_early_b",
                        "cg_mid_late");
        // Primary ALWAYS at index 0
        assertThat(wh.getWorkerGroupIds()).containsExactly(7001L, 7002L, 7005L, 7004L, 7003L);
        assertThat(wh.getAnyWorkerGroupId()).isEqualTo(7001L);

        // Add node to named secondary CNGroup
        ComputeNode burstNode = new ComputeNode(501L, "10.0.1.1", 9050);
        wh.addNodeToCNGroup(burstNode, "cg_burst_high");
        assertThat(burstNode.getWarehouseId()).isEqualTo(70L);
        assertThat(burstNode.getWorkerGroupId()).isEqualTo(7002L);

        // Disable, alter, re-enable transitions + primary-first invariant
        long tDisable = t0 + 10_000L;
        ManagedWarehouse disabled = wh.withCNGroupEnabled("cg_burst_high", false, tDisable);
        assertThat(disabled.getCNGroupByName("cg_burst_high").isEnabled()).isFalse();
        assertThat(disabled.getCNGroupByName("cg_burst_high").getDisabledTimeMs()).isEqualTo(tDisable);
        assertThat(disabled.getWorkerGroupIds().get(0)).isEqualTo(7001L);
        assertThat(disabled.getAnyWorkerGroupId()).isEqualTo(7001L);

        ManagedWarehouse altered = disabled.withAlteredCNGroup(
                "cg_burst_high", Map.of(WarehousePropertyValidator.PROP_PRIORITY, "2"), "burst updated", tDisable + 5000L);
        assertThat(altered.getCNGroupByName("cg_burst_high").getDisabledTimeMs()).isEqualTo(tDisable);
        assertThat(altered.getCNGroupByName("cg_burst_high").getComment()).isEqualTo("burst updated");

        // Gson round-trip preserves primary-first and all CNGroup fields
        Gson gson = new MultiWarehouseGsonBuilderFactory().create().create();
        ManagedWarehouse restored = (ManagedWarehouse) gson.fromJson(gson.toJson(altered, Warehouse.class), Warehouse.class);
        assertThat(restored).isEqualTo(altered);
        assertThat(restored.getWorkerGroupIds().get(0)).isEqualTo(7001L);
        assertThat(restored.getAnyWorkerGroupId()).isEqualTo(7001L);
        assertThat(restored.getCNGroupByName("cg_burst_high").getDisabledTimeMs()).isEqualTo(tDisable);

        // Re-enable resets disabledTimeMs
        ManagedWarehouse reEnabled = altered.withCNGroupEnabled("cg_burst_high", true, tDisable + 10_000L);
        assertThat(reEnabled.getCNGroupByName("cg_burst_high").isEnabled()).isTrue();
        assertThat(reEnabled.getCNGroupByName("cg_burst_high").getDisabledTimeMs()).isEqualTo(0L);

        // Drop secondaries back down to primary only
        ManagedWarehouse afterDrops = reEnabled
                .withDroppedCNGroup("cg_burst_high", tDisable + 11_000L)
                .withDroppedCNGroup("cg_mid_late", tDisable + 12_000L)
                .withDroppedCNGroup("cg_mid_early_a", tDisable + 13_000L)
                .withDroppedCNGroup("cg_mid_early_b", tDisable + 14_000L);
        assertThat(afterDrops.hasMultipleCNGroups()).isFalse();
        assertThat(afterDrops.getWorkerGroupIds()).containsExactly(7001L);
        assertThat(afterDrops.getAnyWorkerGroupId()).isEqualTo(7001L);

        // Cannot drop or disable default_cngroup
        ManagedWarehouse finalWh = afterDrops;
        assertThatThrownBy(() -> finalWh.withDroppedCNGroup(CNGroupMeta.DEFAULT_CNGROUP_NAME, tDisable + 15_000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> finalWh.withCNGroupEnabled(CNGroupMeta.DEFAULT_CNGROUP_NAME, false, tDisable + 15_000L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDrainGateValidateRemoveNodeFromCNGroup() throws DdlException {
        long nowMs = System.currentTimeMillis();
        Config.warehouse_cngroup_drain_quiet_sec = 60L;

        ManagedWarehouse wh = ManagedWarehouse.create(
                80L, "wh_drain", "", 100L, 8001L, Map.of(), nowMs - 300_000L);
        CNGroupMeta burst = new CNGroupMeta(
                101L, "cg_burst_1", 8002L, true, nowMs - 200_000L,
                nowMs - 200_000L, 0L, "", Map.of(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "2"));
        wh = wh.withAddedCNGroup(burst, nowMs - 200_000L);

        ComputeNode primaryCn = new ComputeNode(1L, "10.0.2.1", 9050);
        primaryCn.setWarehouseId(80L);
        primaryCn.setWorkerGroupId(8001L);
        primaryCn.setAlive(true);
        primaryCn.updateResourceUsage(5, 100L, 200);

        ComputeNode burstCn1 = new ComputeNode(2L, "10.0.2.2", 9050);
        burstCn1.setWarehouseId(80L);
        burstCn1.setWorkerGroupId(8002L);
        burstCn1.setAlive(true);

        ComputeNode burstCn2 = new ComputeNode(3L, "10.0.2.3", 9050);
        burstCn2.setWarehouseId(80L);
        burstCn2.setWorkerGroupId(8002L);
        burstCn2.setAlive(true);
        burstCn2.updateResourceUsage(0, 100L, 100);

        SystemInfoService infoService = Mockito.mock(SystemInfoService.class);
        Mockito.when(infoService.backendAndComputeNodeStream())
                .thenAnswer(inv -> java.util.stream.Stream.of(primaryCn, burstCn1, burstCn2));

        BaseSlotManager slotManager = Mockito.mock(BaseSlotManager.class);
        ResourceUsageMonitor resourceUsageMonitor = Mockito.mock(ResourceUsageMonitor.class);
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(infoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);
        Mockito.when(gsm.getResourceUsageMonitor()).thenReturn(resourceUsageMonitor);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            // Mismatched explicit cnGroupName rejected
            ManagedWarehouse enabledWh = wh;
            assertThatThrownBy(() -> enabledWh.validateRemoveNodeFromCNGroup(burstCn1, CNGroupMeta.DEFAULT_CNGROUP_NAME))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> enabledWh.validateRemoveNodeFromCNGroup(burstCn1, "non_existent"))
                    .isInstanceOf(DdlException.class);

            // Primary CNGroup keeps Phase 1 behavior even when enabled and running queries
            enabledWh.validateRemoveNodeFromCNGroup(primaryCn, "");
            enabledWh.validateRemoveNodeFromCNGroup(primaryCn, CNGroupMeta.DEFAULT_CNGROUP_NAME);

            // Available non-primary CN rejected while enabled
            assertThatThrownBy(() -> enabledWh.validateRemoveNodeFromCNGroup(burstCn1, ""))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("disable");

            // Dead, SHUTDOWN, and decommissioned non-primary CNs allowed unconditionally even while enabled
            ComputeNode deadCn = new ComputeNode(4L, "10.0.2.4", 9050);
            deadCn.setWarehouseId(80L);
            deadCn.setWorkerGroupId(8002L);
            deadCn.setAlive(true);
            deadCn.setAlive(false);
            enabledWh.validateRemoveNodeFromCNGroup(deadCn, "cg_burst_1");

            ComputeNode decommCn = new ComputeNode(5L, "10.0.2.5", 9050);
            decommCn.setWarehouseId(80L);
            decommCn.setWorkerGroupId(8002L);
            decommCn.setAlive(true);
            decommCn.setDecommissioned(true);
            enabledWh.validateRemoveNodeFromCNGroup(decommCn, "");

            ComputeNode shutdownCn = new ComputeNode(6L, "10.0.2.6", 9050);
            shutdownCn.setWarehouseId(80L);
            shutdownCn.setWorkerGroupId(8002L);
            shutdownCn.setAlive(true);
            BackendHbResponse shutdownHb = new BackendHbResponse(6L, TStatusCode.SHUTDOWN, "shutting down");
            shutdownCn.handleHbResponse(shutdownHb, false);
            assertThat(shutdownCn.isAvailable()).isFalse();
            enabledWh.validateRemoveNodeFromCNGroup(shutdownCn, "");

            // Disabled but still within quiet period -> rejected
            ManagedWarehouse recentlyDisabled = enabledWh.withCNGroupEnabled("cg_burst_1", false, nowMs - 10_000L);
            assertThatThrownBy(() -> recentlyDisabled.validateRemoveNodeFromCNGroup(burstCn1, ""))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("quiet");

            // Disabled past quiet period, but Leader slotManager reports running/pending slots on 8002 -> rejected
            ManagedWarehouse quietElapsed = enabledWh.withCNGroupEnabled("cg_burst_1", false, nowMs - 120_000L);
            TCNGroupLoadInfo busyBurst = new TCNGroupLoadInfo()
                    .setCngroup_id(101L)
                    .setWorker_group_id(8002L)
                    .setRunning_queries(1)
                    .setPending_queries(0);
            TCNGroupLoadInfo busyPrimary = new TCNGroupLoadInfo()
                    .setCngroup_id(100L)
                    .setWorker_group_id(8001L)
                    .setRunning_queries(5)
                    .setPending_queries(3);
            Mockito.when(slotManager.getCNGroupLoadInfos(80L)).thenReturn(List.of(busyPrimary, busyBurst));
            burstCn1.updateResourceUsage(0, 100L, 100);
            assertThatThrownBy(() -> quietElapsed.validateRemoveNodeFromCNGroup(burstCn1, ""))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("slot");

            // Zero slots on burst (even while primary is busy!), but burstCn1 has stale/no resource report -> fail closed
            TCNGroupLoadInfo idleBurst = new TCNGroupLoadInfo()
                    .setCngroup_id(101L)
                    .setWorker_group_id(8002L)
                    .setRunning_queries(0)
                    .setPending_queries(0);
            Mockito.when(slotManager.getCNGroupLoadInfos(80L)).thenReturn(List.of(busyPrimary, idleBurst));

            ComputeNode freshFailoverCn = new ComputeNode(7L, "10.0.2.7", 9050);
            freshFailoverCn.setWarehouseId(80L);
            freshFailoverCn.setWorkerGroupId(8002L);
            freshFailoverCn.setAlive(true);
            // No updateResourceUsage called -> isResourceUsageFresh() == false
            Mockito.when(infoService.backendAndComputeNodeStream())
                    .thenAnswer(inv -> java.util.stream.Stream.of(primaryCn, freshFailoverCn, burstCn2));
            assertThatThrownBy(() -> quietElapsed.validateRemoveNodeFromCNGroup(freshFailoverCn, ""))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("resource usage");

            // Fresh reports, but sibling alive CN in same CNGroup has numRunningQueries > 0 -> rejected
            freshFailoverCn.updateResourceUsage(0, 100L, 100);
            burstCn2.updateResourceUsage(2, 100L, 100);
            assertThatThrownBy(() -> quietElapsed.validateRemoveNodeFromCNGroup(freshFailoverCn, ""))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("running");

            // All 3 conditions hold (including dead sibling CN ignored) -> allowed!
            burstCn2.updateResourceUsage(0, 100L, 100);
            Mockito.when(infoService.backendAndComputeNodeStream())
                    .thenAnswer(inv -> java.util.stream.Stream.of(primaryCn, freshFailoverCn, burstCn2, deadCn));
            quietElapsed.validateRemoveNodeFromCNGroup(freshFailoverCn, "");
            quietElapsed.validateRemoveNodeFromCNGroup(freshFailoverCn, "cg_burst_1");

            // Tracker fallback when getCNGroupLoadInfos returns empty
            Mockito.when(slotManager.getCNGroupLoadInfos(80L)).thenReturn(List.of());
            BaseSlotTracker tracker = Mockito.mock(BaseSlotTracker.class);
            LogicalSlot activeBurstSlot = Mockito.mock(LogicalSlot.class);
            Mockito.when(activeBurstSlot.getWorkerGroupId()).thenReturn(8002L);
            Mockito.when(activeBurstSlot.getState()).thenReturn(LogicalSlot.State.ALLOCATED);
            Mockito.when(tracker.getSlots()).thenReturn(List.of(activeBurstSlot));
            Mockito.when(slotManager.getSlotTracker(80L)).thenReturn(tracker);
            assertThatThrownBy(() -> quietElapsed.validateRemoveNodeFromCNGroup(freshFailoverCn, ""))
                    .isInstanceOf(DdlException.class);

            // Quiet period <= 0 disables quiet wait
            Config.warehouse_cngroup_drain_quiet_sec = 0L;
            Mockito.when(slotManager.getCNGroupLoadInfos(80L)).thenReturn(List.of(idleBurst));
            recentlyDisabled.validateRemoveNodeFromCNGroup(freshFailoverCn, "");
        }
    }

    @Test
    public void testDrainGateIgnoresAliveDecommissionedSiblingCN() throws DdlException {
        long nowMs = System.currentTimeMillis();
        Config.warehouse_cngroup_drain_quiet_sec = 60L;

        ManagedWarehouse wh = ManagedWarehouse.create(
                81L, "wh_drain_decomm", "", 110L, 8101L, Map.of(), nowMs - 300_000L);
        CNGroupMeta burst = new CNGroupMeta(
                111L, "cg_burst_1", 8102L, true, nowMs - 200_000L,
                nowMs - 200_000L, 0L, "", Map.of());
        wh = wh.withAddedCNGroup(burst, nowMs - 200_000L)
                .withCNGroupEnabled("cg_burst_1", false, nowMs - 120_000L);

        ComputeNode cnA = new ComputeNode(10L, "10.0.2.10", 9050);
        cnA.setWarehouseId(81L);
        cnA.setWorkerGroupId(8102L);
        cnA.setAlive(true);
        cnA.updateResourceUsage(0, 100L, 100);
        assertThat(cnA.isAvailable()).isTrue();
        assertThat(cnA.isResourceUsageFresh()).isTrue();

        ComputeNode cnB = new ComputeNode(11L, "10.0.2.11", 9050);
        cnB.setWarehouseId(81L);
        cnB.setWorkerGroupId(8102L);
        cnB.setAlive(true);
        cnB.setDecommissioned(true);
        assertThat(cnB.isAlive()).isTrue();
        assertThat(cnB.isAvailable()).isFalse();
        assertThat(cnB.isResourceUsageFresh()).isFalse();

        SystemInfoService infoService = Mockito.mock(SystemInfoService.class);
        Mockito.when(infoService.backendAndComputeNodeStream())
                .thenAnswer(inv -> java.util.stream.Stream.of(cnA, cnB));

        BaseSlotManager slotManager = Mockito.mock(BaseSlotManager.class);
        TCNGroupLoadInfo idleBurst = new TCNGroupLoadInfo()
                .setCngroup_id(111L)
                .setWorker_group_id(8102L)
                .setRunning_queries(0)
                .setPending_queries(0);
        Mockito.when(slotManager.getCNGroupLoadInfos(81L)).thenReturn(List.of(idleBurst));

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(infoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            wh.validateRemoveNodeFromCNGroup(cnA, "", nowMs);
            wh.validateRemoveNodeFromCNGroup(cnA, "cg_burst_1", nowMs);
        }
    }

    @Test
    public void testShowWarehousesMultiCNGroupAndShowProcCoreMismatch() {
        long t0 = 1_700_000_000_000L;
        ManagedWarehouse wh = ManagedWarehouse.create(
                90L, "wh_obs", "obs", 200L, 9001L, Map.of("size", "x4"), t0);
        CNGroupMeta burst1 = new CNGroupMeta(
                201L, "cg_burst_1", 9002L, true, t0 + 1000L, t0 + 1000L, 0L, "burst 1",
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "10",
                        WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "2"));
        CNGroupMeta burst2 = new CNGroupMeta(
                202L, "cg_burst_2", 9003L, false, t0 + 2000L, t0 + 2000L, t0 + 3000L, "disabled burst",
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "20",
                        WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "1"));
        wh = wh.withAddedCNGroup(burst1, t0 + 1000L).withAddedCNGroup(burst2, t0 + 2000L);

        ComputeNode cnPrimary = new ComputeNode(10L, "10.0.3.1", 9050);
        cnPrimary.setWarehouseId(90L);
        cnPrimary.setWorkerGroupId(9001L);
        cnPrimary.setCpuCores(16);
        cnPrimary.setAlive(true);

        ComputeNode cnBurst1a = new ComputeNode(11L, "10.0.3.2", 9050);
        cnBurst1a.setWarehouseId(90L);
        cnBurst1a.setWorkerGroupId(9002L);
        cnBurst1a.setCpuCores(16);
        cnBurst1a.setAlive(true);

        ComputeNode cnBurst1b = new ComputeNode(12L, "10.0.3.3", 9050);
        cnBurst1b.setWarehouseId(90L);
        cnBurst1b.setWorkerGroupId(9002L);
        cnBurst1b.setCpuCores(16);
        cnBurst1b.setAlive(true);

        ComputeNode cnBurst2 = new ComputeNode(13L, "10.0.3.4", 9050);
        cnBurst2.setWarehouseId(90L);
        cnBurst2.setWorkerGroupId(9003L);
        cnBurst2.setCpuCores(0); // unreported cores must not trigger mismatch
        cnBurst2.setAlive(true);

        SystemInfoService infoService = Mockito.mock(SystemInfoService.class);
        Mockito.when(infoService.backendAndComputeNodeStream())
                .thenAnswer(inv -> java.util.stream.Stream.of(cnPrimary, cnBurst1a, cnBurst1b, cnBurst2));

        ComputeResourceProvider provider = Mockito.mock(ComputeResourceProvider.class);
        Mockito.when(provider.getAliveComputeNodes(Mockito.argThat(r -> r != null && r.getWorkerGroupId() == 9001L)))
                .thenReturn(List.of(cnPrimary));
        // Only 1 of 2 nodes registered in StarMgr for burst1 -> below min_routable_nodes=2
        Mockito.when(provider.getAliveComputeNodes(Mockito.argThat(r -> r != null && r.getWorkerGroupId() == 9002L)))
                .thenReturn(List.of(cnBurst1a));
        Mockito.when(provider.getAliveComputeNodes(Mockito.argThat(r -> r != null && r.getWorkerGroupId() == 9003L)))
                .thenReturn(List.of(cnBurst2));

        WarehouseManager warehouseMgr = Mockito.mock(WarehouseManager.class);
        Mockito.when(warehouseMgr.getComputeResourceProvider()).thenReturn(provider);

        BaseSlotManager slotManager = Mockito.mock(BaseSlotManager.class);
        Mockito.when(slotManager.getCNGroupLoadInfos(90L)).thenReturn(List.of(
                new TCNGroupLoadInfo().setCngroup_id(200L).setWorker_group_id(9001L)
                        .setRunning_queries(4).setPending_queries(1),
                new TCNGroupLoadInfo().setCngroup_id(201L).setWorker_group_id(9002L)
                        .setRunning_queries(2).setPending_queries(0),
                new TCNGroupLoadInfo().setCngroup_id(202L).setWorker_group_id(9003L)
                        .setRunning_queries(0).setPending_queries(0)));

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(infoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(warehouseMgr);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());

        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

            // MaxClusterCount=3, CurrentClusterCount=2 (2 enabled), StartedClusters=1 (burst1 only has 1 registered < 2)
            List<String> info1 = wh.getWarehouseInfo();
            assertThat(info1.get(3)).isEqualTo("4"); // NodeCount
            assertThat(info1.get(4)).isEqualTo("2"); // CurrentClusterCount
            assertThat(info1.get(5)).isEqualTo("3"); // MaxClusterCount
            assertThat(info1.get(6)).isEqualTo("1"); // StartedClusters

            // Once both burst1 nodes are registered-alive -> StartedClusters=2
            Mockito.when(provider.getAliveComputeNodes(Mockito.argThat(r -> r != null && r.getWorkerGroupId() == 9002L)))
                    .thenReturn(List.of(cnBurst1a, cnBurst1b));
            List<String> info2 = wh.getWarehouseInfo();
            assertThat(info2.get(6)).isEqualTo("2");

            // SUSPENDED -> StartedClusters=0
            ManagedWarehouse suspended = wh.withState(WarehouseState.SUSPENDED, t0 + 5000L);
            assertThat(suspended.getWarehouseInfo().get(6)).isEqualTo("0");

            // SHOW PROC: homogeneous cores (16, 16, 16, 0) -> CoreMismatch=false
            ProcResult procHomogeneous = wh.fetchResult();
            int mismatchIdx = procHomogeneous.getColumnNames().indexOf("CoreMismatch");
            assertThat(mismatchIdx).isGreaterThan(0);
            assertThat(procHomogeneous.getRows()).hasSize(3);
            assertThat(procHomogeneous.getRows().get(0).get(1)).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);
            assertThat(procHomogeneous.getRows().get(1).get(1)).isEqualTo("cg_burst_1");
            assertThat(procHomogeneous.getRows().get(2).get(1)).isEqualTo("cg_burst_2");
            assertThat(procHomogeneous.getRows().get(0).get(mismatchIdx)).isEqualTo("false");
            assertThat(procHomogeneous.getRows().get(1).get(mismatchIdx)).isEqualTo("false");

            // Heterogeneous cores (16 vs 32) -> CoreMismatch=true
            cnBurst1b.setCpuCores(32);
            ProcResult procHeterogeneous = wh.fetchResult();
            assertThat(procHeterogeneous.getRows().get(0).get(mismatchIdx)).isEqualTo("true");
            assertThat(procHeterogeneous.getRows().get(1).get(mismatchIdx)).isEqualTo("true");
        }
    }
}
