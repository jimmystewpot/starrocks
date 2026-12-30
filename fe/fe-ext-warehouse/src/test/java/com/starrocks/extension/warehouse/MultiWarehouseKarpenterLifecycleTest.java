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

import com.google.gson.stream.JsonReader;
import com.staros.client.StarClient;
import com.staros.client.StarClientException;
import com.staros.proto.StatusCode;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerInfo;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.lake.StarMgrMetaSyncer;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.HistoricalNodeMgr;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end Kubernetes / Karpenter CN lifecycle test covering:
 * ADD INTO WAREHOUSE -> SHUTDOWN immediate exclusion -> DROP + HistoricalNodeMgr isolation ->
 * Spot kill + recycled IP self-healing via StarMgrMetaSyncer + StarOSAgent.
 */
public class MultiWarehouseKarpenterLifecycleTest {
    private boolean prevTraceHistorical;
    private long prevCacheTtlMs;
    private boolean prevEnableMultiWarehouse;

    private MultiWarehouseManager manager;
    private SystemInfoService systemInfoService;
    private HistoricalNodeMgr historicalNodeMgr;
    private StarOSAgent starOSAgent;
    private StarClient starClient;
    private Map<Long, List<WorkerInfo>> starMgrWorkersByGroup;
    private Map<String, WorkerInfo> starMgrWorkersByIp;
    private AtomicLong nextWorkerId;

    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeAll
    public static void beforeAll() {
        MetricRepo.init();
    }

    @BeforeEach
    public void setUp() throws Exception {
        prevTraceHistorical = Config.enable_trace_historical_node;
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;
        prevEnableMultiWarehouse = Config.enable_multi_warehouse;

        Config.enable_trace_historical_node = true;
        Config.warehouse_compute_node_cache_ttl_ms = 60_000L;
        Config.enable_multi_warehouse = true;

        manager = new MultiWarehouseManager();
        manager.initDefaultWarehouse();

        systemInfoService = new SystemInfoService();
        historicalNodeMgr = new HistoricalNodeMgr();
        starMgrWorkersByGroup = new LinkedHashMap<>();
        starMgrWorkersByIp = new LinkedHashMap<>();
        nextWorkerId = new AtomicLong(7000L);

        starClient = Mockito.mock(StarClient.class);
        starOSAgent = new StarOSAgent();
        setField(starOSAgent, "client", starClient);
        setField(starOSAgent, "serviceId", "svc-k8s");

        Mockito.when(starClient.createWorkerGroup(
                        Mockito.anyString(), Mockito.anyString(), Mockito.any(), Mockito.anyMap(),
                        Mockito.anyMap(), Mockito.anyInt(), Mockito.any(), Mockito.any()))
                .thenAnswer(new org.mockito.stubbing.Answer<WorkerGroupDetailInfo>() {
                    private long nextWg = 2000L;

                    @Override
                    public WorkerGroupDetailInfo answer(org.mockito.invocation.InvocationOnMock inv) {
                        long wgId = ++nextWg;
                        return WorkerGroupDetailInfo.newBuilder().setGroupId(wgId).build();
                    }
                });

        Mockito.when(starClient.listWorkerGroup(Mockito.eq("svc-k8s"), Mockito.anyList(), Mockito.anyBoolean()))
                .thenAnswer(inv -> {
                    @SuppressWarnings("unchecked")
                    List<Long> reqIds = (List<Long>) inv.getArgument(1);
                    List<WorkerGroupDetailInfo> result = new ArrayList<>();
                    if (reqIds.isEmpty()) {
                        for (Map.Entry<Long, List<WorkerInfo>> e : starMgrWorkersByGroup.entrySet()) {
                            result.add(WorkerGroupDetailInfo.newBuilder()
                                    .setGroupId(e.getKey())
                                    .addAllWorkersInfo(e.getValue())
                                    .build());
                        }
                    } else {
                        for (Long wgId : reqIds) {
                            List<WorkerInfo> workers = starMgrWorkersByGroup.getOrDefault(wgId, List.of());
                            result.add(WorkerGroupDetailInfo.newBuilder()
                                    .setGroupId(wgId)
                                    .addAllWorkersInfo(workers)
                                    .build());
                        }
                    }
                    return result;
                });

        Mockito.when(starClient.addWorker(Mockito.eq("svc-k8s"), Mockito.anyString(), Mockito.anyLong()))
                .thenAnswer(inv -> {
                    String ipPort = inv.getArgument(1);
                    long wgId = inv.getArgument(2);
                    if (starMgrWorkersByIp.containsKey(ipPort)) {
                        throw new StarClientException(StatusCode.ALREADY_EXIST, "already exists");
                    }
                    long workerId = nextWorkerId.incrementAndGet();
                    WorkerInfo info = WorkerInfo.newBuilder().setWorkerId(workerId).setIpPort(ipPort).build();
                    starMgrWorkersByIp.put(ipPort, info);
                    starMgrWorkersByGroup.computeIfAbsent(wgId, k -> new ArrayList<>()).add(info);
                    return workerId;
                });

        Mockito.when(starClient.getWorkerInfo(Mockito.eq("svc-k8s"), Mockito.anyString()))
                .thenAnswer(inv -> {
                    String ipPort = inv.getArgument(1);
                    WorkerInfo info = starMgrWorkersByIp.get(ipPort);
                    if (info == null) {
                        throw new StarClientException(StatusCode.NOT_EXIST, "not exist");
                    }
                    return info;
                });

        Mockito.doAnswer(inv -> {
            long workerId = inv.getArgument(1);
            long wgId = inv.getArgument(2);
            List<WorkerInfo> workers = starMgrWorkersByGroup.get(wgId);
            if (workers != null) {
                workers.removeIf(w -> w.getWorkerId() == workerId);
            }
            starMgrWorkersByIp.entrySet().removeIf(e -> e.getValue().getWorkerId() == workerId);
            return null;
        }).when(starClient).removeWorker(Mockito.eq("svc-k8s"), Mockito.anyLong(), Mockito.anyLong());

        EditLog editLog = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doNothing().when(editLog).logJsonObject(Mockito.anyShort(), Mockito.any());
        Mockito.doAnswer(inv -> {
            Object obj = inv.getArgument(1);
            WALApplier applier = inv.getArgument(2);
            if (applier != null) {
                applier.apply(obj);
            }
            return null;
        }).when(editLog).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any(WALApplier.class));

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        AtomicLong nextId = new AtomicLong(500L);
        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(manager);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getHistoricalNodeMgr()).thenReturn(historicalNodeMgr);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getEditLog()).thenReturn(editLog);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());
        Mockito.when(gsm.getSlotManager()).thenReturn(Mockito.mock(BaseSlotManager.class));
        Mockito.when(gsm.getResourceUsageMonitor()).thenReturn(Mockito.mock(ResourceUsageMonitor.class));
        Mockito.when(gsm.getNextId()).thenAnswer(inv -> nextId.incrementAndGet());

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
        gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);

        runModeStatic = Mockito.mockStatic(RunMode.class);
        runModeStatic.when(RunMode::isSharedDataMode).thenReturn(true);
    }

    @AfterEach
    public void tearDown() {
        if (runModeStatic != null) {
            runModeStatic.close();
        }
        if (gsmStatic != null) {
            gsmStatic.close();
        }
        Config.enable_trace_historical_node = prevTraceHistorical;
        Config.warehouse_compute_node_cache_ttl_ms = prevCacheTtlMs;
        Config.enable_multi_warehouse = prevEnableMultiWarehouse;
    }

    @Test
    public void testCnDrainShutdownDropHistoricalIsolationAndRecycledIpSelfHealing(@TempDir Path tempDir)
            throws Exception {
        // 1. Create wh_a and wh_b
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_a", Map.of(), null));
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_b", Map.of(), null));
        ManagedWarehouse whA = (ManagedWarehouse) manager.getWarehouse("wh_a");
        ManagedWarehouse whB = (ManagedWarehouse) manager.getWarehouse("wh_b");
        long wgA = whA.getPrimaryWorkerGroupId();
        long wgB = whB.getPrimaryWorkerGroupId();
        starMgrWorkersByGroup.put(wgA, new ArrayList<>());
        starMgrWorkersByGroup.put(wgB, new ArrayList<>());

        // 2. Scale out CN1 into wh_a and CN2 into wh_b via SystemInfoService + StarOSAgent heartbeat
        systemInfoService.addComputeNode("10.0.1.5", 9050, "wh_a", "");
        ComputeNode cn1 = systemInfoService.getComputeNodeWithHeartbeatPort("10.0.1.5", 9050);
        assertThat(cn1).isNotNull();
        assertThat(cn1.getWarehouseId()).isEqualTo(whA.getId());
        assertThat(cn1.getWorkerGroupId()).isEqualTo(wgA);
        cn1.setStarletPort(9070);
        cn1.setAlive(true);
        starOSAgent.addWorker(cn1.getId(), "10.0.1.5:9070", wgA);

        systemInfoService.addComputeNode("10.0.2.6", 9050, "wh_b", "");
        ComputeNode cn2 = systemInfoService.getComputeNodeWithHeartbeatPort("10.0.2.6", 9050);
        assertThat(cn2).isNotNull();
        assertThat(cn2.getWarehouseId()).isEqualTo(whB.getId());
        assertThat(cn2.getWorkerGroupId()).isEqualTo(wgB);
        cn2.setStarletPort(9070);
        cn2.setAlive(true);
        starOSAgent.addWorker(cn2.getId(), "10.0.2.6:9070", wgB);

        // Clear any empty worker-group cache entry recorded during initial addComputeNode (pre-heartbeat),
        // then warm the 60s provider TTL cache with live workers and verify SHOW NODES schema + isolation.
        MultiWarehouseComputeResourceProvider provider =
                (MultiWarehouseComputeResourceProvider) manager.getComputeResourceProvider();
        provider.invalidateWorkerGroupCache(wgA);
        provider.invalidateWorkerGroupCache(wgB);
        assertThat(manager.acquireComputeResource(whA.getId()).getWorkerGroupId()).isEqualTo(wgA);
        assertThat(manager.acquireComputeResource(whB.getId()).getWorkerGroupId()).isEqualTo(wgB);
        assertThat(whA.getWarehouseNodesInfo()).hasSize(1);
        assertThat(whA.getWarehouseNodesInfo().get(0)).hasSize(21);
        assertThat(whA.getWarehouseNodesInfo().get(0).get(0)).isEqualTo("wh_a");

        // 3. Graceful drain: SHUTDOWN heartbeat excludes CN1 immediately (0 ms delay even on 60s TTL cache)
        cn1.handleHbResponse(new BackendHbResponse(cn1.getId(), TStatusCode.SHUTDOWN, "SIGTERM"), false);
        assertThat(cn1.isAlive()).isFalse();
        assertThatThrownBy(() -> manager.acquireComputeResource(whA.getId()))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));
        // wh_b remains completely unaffected
        assertThat(manager.acquireComputeResource(whB.getId()).getWorkerGroupId()).isEqualTo(wgB);

        // 4. Drop CN1 from wh_a and verify HistoricalNodeMgr snapshots are isolated per warehouse
        systemInfoService.dropComputeNode("10.0.1.5", 9050, "wh_a", "");
        assertThat(systemInfoService.getComputeNodeWithHeartbeatPort("10.0.1.5", 9050)).isNull();
        // Force historical snapshot recording on drop/update and verify isolation
        historicalNodeMgr.updateHistoricalComputeNodeIds(whA.getId(), wgA, List.of(cn1.getId()), 1_700_000_010_000L);
        historicalNodeMgr.updateHistoricalComputeNodeIds(whB.getId(), wgB, List.of(cn2.getId()), 1_700_000_010_000L);
        assertThat(historicalNodeMgr.getHistoricalComputeNodeIds(whA.getId(), wgA)).containsExactly(cn1.getId());
        assertThat(historicalNodeMgr.getHistoricalComputeNodeIds(whB.getId(), wgB)).containsExactly(cn2.getId());

        // Checkpoint save/load preserves wh_b's historical snapshot (wh_a has 0 alive CNs so isAvailable==false)
        ByteArrayOutputStream histOut = new ByteArrayOutputStream();
        ImageWriter histWriter = new ImageWriter(tempDir.toString(), 10L);
        histWriter.setOutputStream(histOut);
        historicalNodeMgr.save(histWriter);
        histWriter.getDataOutputStream().flush();

        HistoricalNodeMgr restoredHistMgr = new HistoricalNodeMgr();
        try (JsonReader jsonReader = new JsonReader(
                new InputStreamReader(new ByteArrayInputStream(histOut.toByteArray()), StandardCharsets.UTF_8))) {
            SRMetaBlockReader reader = new SRMetaBlockReaderV2(jsonReader);
            restoredHistMgr.load(reader);
            reader.close();
        }
        assertThat(restoredHistMgr.getHistoricalComputeNodeIds(whB.getId(), wgB)).containsExactly(cn2.getId());

        // Now wh_a has 0 CNs -> DROP WAREHOUSE wh_a succeeds cleanly
        manager.dropWarehouse(new DropWarehouseStmt(false, "wh_a"));
        assertThat(manager.warehouseExists("wh_a")).isFalse();

        // 5. Spot hard-kill + recycled K8s pod IP self-healing
        // Recreate wh_spot (wgSpot) and register Spot CN at 10.0.9.9:9070
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_spot", Map.of(), null));
        ManagedWarehouse whSpot = (ManagedWarehouse) manager.getWarehouse("wh_spot");
        long wgSpot = whSpot.getPrimaryWorkerGroupId();
        starMgrWorkersByGroup.put(wgSpot, new ArrayList<>());

        systemInfoService.addComputeNode("10.0.9.9", 9050, "wh_spot", "");
        ComputeNode spotDeadCn = systemInfoService.getComputeNodeWithHeartbeatPort("10.0.9.9", 9050);
        spotDeadCn.setStarletPort(9070);
        spotDeadCn.setAlive(true);
        starOSAgent.addWorker(spotDeadCn.getId(), "10.0.9.9:9070", wgSpot);
        long staleWorkerId = starOSAgent.getWorkerIdByNodeId(spotDeadCn.getId());
        assertThat(staleWorkerId).isGreaterThan(0L);

        // Spot pod dies uncleanly: Operator drops node from FE (and FE map entry clears / restarts)
        // while stale worker stays in StarMgr wgSpot
        systemInfoService.dropComputeNode(spotDeadCn);
        starOSAgent.removeWorkerFromMap(staleWorkerId, "10.0.9.9:9070");
        assertThat(starMgrWorkersByGroup.get(wgSpot)).hasSize(1);

        // K8s recycles 10.0.9.9 to a brand-new pod added INTO WAREHOUSE wh_b (wgB)
        systemInfoService.addComputeNode("10.0.9.9", 9050, "wh_b", "");
        ComputeNode recycledCn = systemInfoService.getComputeNodeWithHeartbeatPort("10.0.9.9", 9050);
        recycledCn.setStarletPort(9070);
        recycledCn.setAlive(true);
        // Initial heartbeat hits ALREADY_EXIST and adopts stale workerId in workerToId
        starOSAgent.addWorker(recycledCn.getId(), "10.0.9.9:9070", wgB);
        assertThat(starOSAgent.getWorkerIdByNodeId(recycledCn.getId())).isEqualTo(staleWorkerId);

        // Even BEFORE StarMgrMetaSyncer cleans up the stale worker in wgSpot,
        // MultiWarehouseComputeResourceProvider must filter out recycledCn because it belongs to wh_b (wgB).
        provider.invalidateWorkerGroupCache(wgSpot);
        assertThat(manager.getAllComputeNodeIds(whSpot.getId())).isEmpty();
        assertThat(provider.getAliveComputeNodes(WarehouseComputeResource.of(whSpot.getId()))).isEmpty();
        assertThat(provider.isResourceAvailable(WarehouseComputeResource.of(whSpot.getId()))).isFalse();

        // StarMgrMetaSyncer detects misplaced worker (wgSpot != expected wgB) and removes it via removeWorkerById
        StarMgrMetaSyncer syncer = new StarMgrMetaSyncer();
        int removed = syncer.deleteUnusedWorker();
        assertThat(removed).isEqualTo(1);
        assertThat(starMgrWorkersByGroup.get(wgSpot)).isEmpty();
        assertThat(starOSAgent.getWorkerIdByNodeId(recycledCn.getId())).isEqualTo(-1L);

        // Next heartbeat cleanly registers recycledCn into wgB with a fresh workerId!
        starOSAgent.addWorker(recycledCn.getId(), "10.0.9.9:9070", wgB);
        long newWorkerId = starOSAgent.getWorkerIdByNodeId(recycledCn.getId());
        assertThat(newWorkerId).isGreaterThan(staleWorkerId);
        assertThat(starMgrWorkersByGroup.get(wgB))
                .extracting(WorkerInfo::getIpPort)
                .containsExactlyInAnyOrder("10.0.2.6:9070", "10.0.9.9:9070");

        // Provider cache refresh picks up both CNs in wh_b
        ((MultiWarehouseComputeResourceProvider) manager.getComputeResourceProvider()).invalidateWorkerGroupCache(wgB);
        assertThat(manager.getAllComputeNodeIds(whB.getId()))
                .containsExactlyInAnyOrder(cn2.getId(), recycledCn.getId());
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        f.set(target, value);
    }
}
