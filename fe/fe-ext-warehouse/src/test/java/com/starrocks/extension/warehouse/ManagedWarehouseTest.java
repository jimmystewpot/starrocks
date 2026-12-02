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
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.ast.warehouse.ShowClustersStmt;
import com.starrocks.sql.ast.warehouse.ShowNodesStmt;
import com.starrocks.sql.ast.warehouse.ShowWarehousesStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.Warehouse;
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

    @BeforeEach
    public void setUp() {
        prevEnableMultiWarehouse = Config.enable_multi_warehouse;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_multi_warehouse = prevEnableMultiWarehouse;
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

            ShowResultSetMetaData clustersMeta = new ShowResultMetaFactory()
                    .getMetadata(new ShowClustersStmt("wh_analytics", NodePosition.ZERO));
            ProcResult procResult = wh.fetchResult();
            assertThat(procResult.getColumnNames()).hasSize(clustersMeta.getColumnCount());
            assertThat(procResult.getRows()).hasSize(1);
            assertThat(procResult.getRows().get(0)).hasSize(8);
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
                .hasMessageContaining("CNGroup feature not implemented");

        wh.validateRemoveNodeFromCNGroup(node, "");
        wh.validateRemoveNodeFromCNGroup(node, null);
        assertThatThrownBy(() -> wh.validateRemoveNodeFromCNGroup(node, "custom_cngroup"))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("CNGroup feature not implemented");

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
}
