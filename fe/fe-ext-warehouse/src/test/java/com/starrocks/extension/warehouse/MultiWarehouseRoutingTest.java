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

import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.CRAcquireStrategy;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MultiWarehouseRoutingTest {
    private String prevCompactionWh;
    private String prevBackgroundWh;
    private String prevFallbackPolicy;
    private long prevCacheTtlMs;

    private MultiWarehouseManager manager;
    private GlobalStateMgr gsm;
    private BaseSlotManager slotManager;
    private SystemInfoService systemInfoService;
    private StarOSAgent starOSAgent;
    private Map<Long, List<Long>> wgToNodeIds;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeEach
    public void setUp() throws Exception {
        prevCompactionWh = Config.lake_compaction_warehouse;
        prevBackgroundWh = Config.lake_background_warehouse;
        prevFallbackPolicy = Config.warehouse_background_fallback_policy;
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;

        Config.lake_compaction_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.lake_background_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.warehouse_background_fallback_policy = "PREFER_CONFIGURED";
        Config.warehouse_compute_node_cache_ttl_ms = 0L;

        manager = new MultiWarehouseManager();
        manager.initDefaultWarehouse();

        wgToNodeIds = new HashMap<>();
        systemInfoService = new SystemInfoService();
        starOSAgent = Mockito.mock(StarOSAgent.class);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(Mockito.anyLong()))
                .thenAnswer(inv -> wgToNodeIds.getOrDefault((Long) inv.getArgument(0), Collections.emptyList()));

        slotManager = Mockito.mock(BaseSlotManager.class);
        Mockito.when(slotManager.getCNGroupLoadInfos(Mockito.anyLong())).thenReturn(Collections.emptyList());

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.isLeader()).thenReturn(true);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(manager);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());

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
        Config.lake_compaction_warehouse = prevCompactionWh;
        Config.lake_background_warehouse = prevBackgroundWh;
        Config.warehouse_background_fallback_policy = prevFallbackPolicy;
        Config.warehouse_compute_node_cache_ttl_ms = prevCacheTtlMs;
    }

    private ManagedWarehouse registerWarehouse(long id, String name, long wgId) {
        ManagedWarehouse wh = ManagedWarehouse.create(
                id, name, "", id * 10L, wgId, Map.of(), 1_700_000_000_000L);
        manager.replayCreateWarehouse(wh);
        return wh;
    }

    private void attachAliveNode(long nodeId, long warehouseId, long workerGroupId) {
        ComputeNode cn = new ComputeNode(nodeId, "10.0.0." + nodeId, 9050);
        cn.setWarehouseId(warehouseId);
        cn.setWorkerGroupId(workerGroupId);
        cn.setAlive(true);
        systemInfoService.addComputeNode(cn);
        wgToNodeIds.computeIfAbsent(workerGroupId, k -> new java.util.ArrayList<>()).add(nodeId);
    }

    @Test
    public void testPerTable3TierRoutingPauseRuleAndStaleAffinityReset() {
        ManagedWarehouse whEtl = registerWarehouse(10L, "wh_etl", 1001L);
        ManagedWarehouse whCompact = registerWarehouse(20L, "wh_compact", 2001L);
        ManagedWarehouse whBg = registerWarehouse(30L, "wh_bg", 3001L);

        attachAliveNode(1L, WarehouseManager.DEFAULT_WAREHOUSE_ID, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        attachAliveNode(2L, whEtl.getId(), whEtl.getPrimaryWorkerGroupId());
        attachAliveNode(3L, whCompact.getId(), whCompact.getPrimaryWorkerGroupId());
        attachAliveNode(4L, whBg.getId(), whBg.getPrimaryWorkerGroupId());

        long tableId = 777L;

        // Tier 3: no config, no recorded affinity -> default_warehouse
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // Tier 2: recorded affinity routes compaction and background to wh_etl
        manager.recordWarehouseInfoForTable(tableId, WarehouseComputeResource.of(whEtl.getId()));
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());

        // Tier 1: explicit lake_compaction_warehouse / lake_background_warehouse overrides Tier 2
        Config.lake_compaction_warehouse = "wh_compact";
        Config.lake_background_warehouse = "wh_bg";
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whCompact.getId());
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId()).isEqualTo(whBg.getId());

        // Reset Tier 1 back to default_warehouse -> Tier 2 takes over again
        Config.lake_compaction_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.lake_background_warehouse = "";

        // Pause-on-suspended: even with default_warehouse alive, suspended Tier 2 MUST throw ERR_WAREHOUSE_SUSPENDED
        ManagedWarehouse suspendedEtl = whEtl.withState(WarehouseState.SUSPENDED, 1_700_000_005_000L);
        manager.replayAlterWarehouse(suspendedEtl);
        assertThatThrownBy(() -> manager.getCompactionComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));
        assertThatThrownBy(() -> manager.getBackgroundComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));

        // Pause-on-0-CNs: running warehouse with 0 alive CNs MUST throw ERR_WAREHOUSE_UNAVAILABLE
        manager.replayAlterWarehouse(whEtl);
        wgToNodeIds.put(whEtl.getPrimaryWorkerGroupId(), Collections.emptyList());
        assertThatThrownBy(() -> manager.getCompactionComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));
        assertThatThrownBy(() -> manager.getBackgroundComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));

        // Re-attach CN, then test Stale Affinity Reset (Review Focus #5)
        wgToNodeIds.put(whEtl.getPrimaryWorkerGroupId(), List.of(2L));
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());

        manager.recordWarehouseInfoForTable(tableId, WarehouseManager.DEFAULT_RESOURCE);
        assertThat(manager.getTableIdToWarehouseIdForTesting()).doesNotContainKey(tableId);
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // Dropped warehouse fallback: if recorded warehouse is dropped, fall back to default_warehouse & evict
        long table2 = 888L;
        manager.recordWarehouseInfoForTable(table2, WarehouseComputeResource.of(whEtl.getId()));
        manager.replayDropWarehouse(new DropWarehouseLog("wh_etl"));
        assertThat(manager.getCompactionComputeResource(table2).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(table2).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getTableIdToWarehouseIdForTesting()).doesNotContainKey(table2);
    }

    @Test
    public void testTablelessBackgroundWarehouseFallbackPolicies() {
        ManagedWarehouse whBg = registerWarehouse(30L, "wh_bg", 3001L);
        ManagedWarehouse whBi = registerWarehouse(40L, "wh_bi", 4001L);

        attachAliveNode(1L, WarehouseManager.DEFAULT_WAREHOUSE_ID, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        attachAliveNode(4L, whBg.getId(), whBg.getPrimaryWorkerGroupId());
        attachAliveNode(5L, whBi.getId(), whBi.getPrimaryWorkerGroupId());

        // 1. PIN_DEFAULT always returns default_warehouse regardless of lake_background_warehouse
        Config.lake_background_warehouse = "wh_bg";
        Config.warehouse_background_fallback_policy = "PIN_DEFAULT";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // 2. PREFER_CONFIGURED uses lake_background_warehouse when usable
        Config.warehouse_background_fallback_policy = "PREFER_CONFIGURED";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBg.getId());

        // If configured wh_bg is suspended, PREFER_CONFIGURED prefers default_warehouse when alive
        manager.replayAlterWarehouse(whBg.withState(WarehouseState.SUSPENDED, 1_700_000_005_000L));
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // If default_warehouse is scaled to 0 CNs too, PREFER_CONFIGURED floats to any RUNNING warehouse (wh_bi)
        wgToNodeIds.put(StarOSAgent.DEFAULT_WORKER_GROUP_ID, Collections.emptyList());
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBi.getId());

        // 3. STRICT returns only lake_background_warehouse and pauses when suspended/0-CN
        Config.warehouse_background_fallback_policy = "STRICT";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBg.getId());
        assertThatThrownBy(() -> manager.getBackgroundComputeResource())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));

        // Under STRICT with 0 CNs on running wh_bg -> ERR_WAREHOUSE_UNAVAILABLE
        manager.replayAlterWarehouse(whBg);
        wgToNodeIds.put(whBg.getPrimaryWorkerGroupId(), Collections.emptyList());
        assertThatThrownBy(() -> manager.getBackgroundComputeResource())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));

        // Under STRICT with missing configured warehouse -> ERR_UNKNOWN_WAREHOUSE
        Config.lake_background_warehouse = "wh_missing";
        assertThatThrownBy(() -> manager.getBackgroundWarehouse())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));
        ComputeResource defaultCr = WarehouseManager.DEFAULT_RESOURCE;
        assertThat(defaultCr.getWarehouseId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
    }

    @Test
    public void testFiftyConcurrentSelectsHerdControlAndErrorPathInFlightNonNegative() throws Exception {
        long whId = 50L;
        long baseWg = 5001L;
        long burstWg = 5002L;
        ManagedWarehouse wh = ManagedWarehouse.create(whId, "wh_herd", "", 500L, baseWg, Map.of(), 1_700_000_000_000L)
                .withAddedCNGroup(new CNGroupMeta(501L, "cg_burst_1", burstWg, true,
                        1_700_000_001_000L, Map.of("priority", "10")), 1_700_000_001_000L);
        manager.replayCreateWarehouse(wh);
        attachAliveNode(5010L, whId, baseWg);
        attachAliveNode(5020L, whId, burstWg);

        // Snapshot shows 0 running/pending on both groups before any slot registers, with concurrency cap 10 on base
        Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(
                new TCNGroupLoadInfo().setCngroup_id(500L).setWorker_group_id(baseWg)
                        .setRunning_queries(0).setPending_queries(0).setConcurrency_limit(10)
                        .setAllocated_slots(0).setMax_slots(100),
                new TCNGroupLoadInfo().setCngroup_id(501L).setWorker_group_id(burstWg)
                        .setRunning_queries(0).setPending_queries(0).setConcurrency_limit(50)
                        .setAllocated_slots(0).setMax_slots(100)));

        int totalQueries = 50;
        List<ConnectContext> contexts = new ArrayList<>(totalQueries);
        for (int i = 0; i < totalQueries; i++) {
            ConnectContext ctx = new ConnectContext();
            ctx.setGlobalStateMgr(gsm);
            contexts.add(ctx);
        }

        CountDownLatch ready = new CountDownLatch(totalQueries);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger baseCount = new AtomicInteger(0);
        AtomicInteger burstCount = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(totalQueries);
        try {
            List<Future<ComputeResource>> futures = new ArrayList<>(totalQueries);
            for (int i = 0; i < totalQueries; i++) {
                final ConnectContext ctx = contexts.get(i);
                futures.add(pool.submit(() -> {
                    try (MockedStatic<GlobalStateMgr> threadGsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
                            MockedStatic<RunMode> threadRunModeStatic = Mockito.mockStatic(RunMode.class)) {
                        threadGsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
                        threadGsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);
                        threadRunModeStatic.when(RunMode::isSharedDataMode).thenReturn(true);
                        ready.countDown();
                        go.await(5, TimeUnit.SECONDS);
                        ComputeResource res = manager.acquireComputeResource(CRAcquireContext.of(
                                whId, CRAcquireStrategy.STANDARD, null, CRAcquireContext.Intent.READ_QUERY, ctx));
                        if (res.getWorkerGroupId() == baseWg) {
                            baseCount.incrementAndGet();
                        } else if (res.getWorkerGroupId() == burstWg) {
                            burstCount.incrementAndGet();
                        }
                        return res;
                    }
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            for (Future<ComputeResource> f : futures) {
                ComputeResource res = f.get(10, TimeUnit.SECONDS);
                assertThat(res).isExactlyInstanceOf(CNGroupComputeResource.class);
            }
        } finally {
            pool.shutdownNow();
        }

        // Herd control MUST spill beyond base capacity of 10 before any slot registers
        assertThat(baseCount.get()).isEqualTo(10);
        assertThat(burstCount.get()).isEqualTo(40);
        assertThat(manager.getInFlightCount(baseWg)).isEqualTo(10);
        assertThat(manager.getInFlightCount(burstWg)).isEqualTo(40);

        // Simulate admission + error/cancel/duplicate finally releases -> inFlight returns to 0 and never goes negative
        for (ConnectContext ctx : contexts) {
            manager.releaseInFlightComputeResource(ctx);
            manager.releaseInFlightComputeResource(ctx);
        }
        manager.releaseInFlightComputeResource(new ConnectContext());
        assertThat(manager.getInFlightCount(baseWg)).isZero();
        assertThat(manager.getInFlightCount(burstWg)).isZero();
    }

    @Test
    public void testPooledConnectionStatementAlternationNoLeakAndNonPinning() {
        long whId = 60L;
        long baseWg = 6001L;
        long burstWg = 6002L;
        ManagedWarehouse wh = ManagedWarehouse.create(whId, "wh_pool", "", 600L, baseWg, Map.of(), 1_700_000_000_000L)
                .withAddedCNGroup(new CNGroupMeta(601L, "cg_burst_1", burstWg, true,
                        1_700_000_001_000L, Map.of("priority", "10")), 1_700_000_001_000L);
        manager.replayCreateWarehouse(wh);
        attachAliveNode(6010L, whId, baseWg);
        attachAliveNode(6020L, whId, burstWg);

        // Base saturated so READ_QUERY bursts to cg_burst_1
        Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(
                new TCNGroupLoadInfo().setCngroup_id(600L).setWorker_group_id(baseWg)
                        .setRunning_queries(10).setPending_queries(2).setConcurrency_limit(10),
                new TCNGroupLoadInfo().setCngroup_id(601L).setWorker_group_id(burstWg)
                        .setRunning_queries(0).setPending_queries(0).setConcurrency_limit(10)));

        ConnectContext pooledCtx = new ConnectContext();
        pooledCtx.setGlobalStateMgr(gsm);
        pooledCtx.setCurrentWarehouse("wh_pool");

        // 1. SELECT bursts to cg_burst_1
        StmtExecutor selectExec = mockExecutor(Mockito.mock(QueryStatement.class), false);
        pooledCtx.setExecutor(selectExec);
        pooledCtx.prepareComputeResourceForStatement(true);
        ComputeResource selectLazy = pooledCtx.getCurrentComputeResource();
        assertThat(selectLazy).isInstanceOf(LazyComputeResource.class);
        ComputeResource materializedSelect = ((LazyComputeResource) selectLazy).get();
        assertThat(materializedSelect).isExactlyInstanceOf(CNGroupComputeResource.class);
        assertThat(((CNGroupComputeResource) materializedSelect).getCnGroupName()).isEqualTo("cg_burst_1");
        // Audit/SHOW PROCESSLIST still observe the burst CNGroup before next statement starts
        assertThat(manager.getComputeResourceName(pooledCtx.getCurrentComputeResourceNoAcquire()))
                .isEqualTo("cg_burst_1");
        assertThat(manager.getWarehouseComputeResourceName(pooledCtx.getCurrentComputeResourceNoAcquire()))
                .isEqualTo("wh_pool(cg_burst_1)");
        manager.releaseInFlightComputeResource(pooledCtx);

        // 2. Non-SELECT statements on the same pooled connection must NEVER see CNGroupComputeResource
        List<StatementBase> nonSelectStmts = List.of(
                Mockito.mock(BeginStmt.class),
                Mockito.mock(InsertStmt.class),
                Mockito.mock(CreateTableAsSelectStmt.class),
                Mockito.mock(AlterTableStmt.class),
                Mockito.mock(DeleteStmt.class),
                Mockito.mock(SetStmt.class));
        for (StatementBase stmt : nonSelectStmts) {
            pooledCtx.setExecutor(mockExecutor(stmt, false));
            pooledCtx.prepareComputeResourceForStatement(false);
            ComputeResource cr = ((LazyComputeResource) pooledCtx.getCurrentComputeResource()).get();
            assertThat(cr)
                    .as("Statement %s must use stock WarehouseComputeResource on primary", stmt.getClass().getSimpleName())
                    .isExactlyInstanceOf(WarehouseComputeResource.class);
            assertThat(cr.getWorkerGroupId()).isEqualTo(baseWg);
        }

        // 3. Subsequent SELECT after INSERT/SET must NOT stay pinned to stock primary -> bursts again!
        pooledCtx.setExecutor(selectExec);
        pooledCtx.prepareComputeResourceForStatement(true);
        ComputeResource postInsertSelect = ((LazyComputeResource) pooledCtx.getCurrentComputeResource()).get();
        assertThat(postInsertSelect).isExactlyInstanceOf(CNGroupComputeResource.class);
        assertThat(((CNGroupComputeResource) postInsertSelect).getCnGroupName()).isEqualTo("cg_burst_1");
        manager.releaseInFlightComputeResource(pooledCtx);
        assertThat(manager.getInFlightCount(burstWg)).isZero();
    }

    @Test
    public void testStatisticsAndInternalContextsReceiveDefaultIntentAndStayOnPrimary() {
        long whId = 70L;
        long baseWg = 7001L;
        long burstWg = 7002L;
        ManagedWarehouse wh = ManagedWarehouse.create(whId, "wh_stats", "", 700L, baseWg, Map.of(), 1_700_000_000_000L)
                .withAddedCNGroup(new CNGroupMeta(701L, "cg_burst_1", burstWg, true,
                        1_700_000_001_000L, Map.of("priority", "10")), 1_700_000_001_000L);
        manager.replayCreateWarehouse(wh);
        attachAliveNode(1L, WarehouseManager.DEFAULT_WAREHOUSE_ID, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        attachAliveNode(7010L, whId, baseWg);
        attachAliveNode(7020L, whId, burstWg);

        Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(
                new TCNGroupLoadInfo().setCngroup_id(700L).setWorker_group_id(baseWg)
                        .setRunning_queries(10).setPending_queries(3).setConcurrency_limit(10),
                new TCNGroupLoadInfo().setCngroup_id(701L).setWorker_group_id(burstWg)
                        .setRunning_queries(0).setPending_queries(0).setConcurrency_limit(10)));

        // StatisticUtils.buildConnectContext() (both MYSQL and HTTP) must be flagged as statistics job
        ConnectContext statsMysqlCtx = StatisticUtils.buildConnectContext();
        assertThat(statsMysqlCtx.isStatisticsJob()).isTrue();
        ConnectContext statsHttpCtx = StatisticUtils.buildConnectContext(TResultSinkType.HTTP_PROTOCAL);
        assertThat(statsHttpCtx.isStatisticsJob()).isTrue();

        StmtExecutor selectExec = mockExecutor(Mockito.mock(QueryStatement.class), false);
        for (ConnectContext statsCtx : List.of(statsMysqlCtx, statsHttpCtx)) {
            statsCtx.setCurrentWarehouse("wh_stats");
            statsCtx.setExecutor(selectExec);
            ComputeResource cr = ((LazyComputeResource) statsCtx.getCurrentComputeResource()).get();
            assertThat(cr).isExactlyInstanceOf(WarehouseComputeResource.class);
            assertThat(cr.getWorkerGroupId()).isEqualTo(baseWg);
        }

        // StatisticExecutor statisticsConnection, metadata context, and internal StmtExecutor all stay on primary
        ConnectContext statsConnCtx = new ConnectContext();
        statsConnCtx.setGlobalStateMgr(gsm);
        statsConnCtx.setCurrentWarehouse("wh_stats");
        statsConnCtx.setStatisticsConnection(true);
        statsConnCtx.setExecutor(selectExec);
        assertThat(statsConnCtx.isStatisticsConnection()).isTrue();
        assertThat(((LazyComputeResource) statsConnCtx.getCurrentComputeResource()).get())
                .isExactlyInstanceOf(WarehouseComputeResource.class);

        ConnectContext metadataCtx = new ConnectContext();
        metadataCtx.setGlobalStateMgr(gsm);
        metadataCtx.setCurrentWarehouse("wh_stats");
        metadataCtx.setMetadataContext(true);
        metadataCtx.setExecutor(selectExec);
        assertThat(((LazyComputeResource) metadataCtx.getCurrentComputeResource()).get())
                .isExactlyInstanceOf(WarehouseComputeResource.class);

        ConnectContext internalCtx = new ConnectContext();
        internalCtx.setGlobalStateMgr(gsm);
        internalCtx.setCurrentWarehouse("wh_stats");
        internalCtx.setExecutor(mockExecutor(Mockito.mock(QueryStatement.class), true));
        assertThat(((LazyComputeResource) internalCtx.getCurrentComputeResource()).get())
                .isExactlyInstanceOf(WarehouseComputeResource.class);

        // None of these should have bumped inFlight
        assertThat(manager.getInFlightCount(baseWg)).isZero();
        assertThat(manager.getInFlightCount(burstWg)).isZero();
    }

    @Test
    public void testBeginUninitializedLazyComputeResourceDoesNotAliasSelectBurstOrIncrementInFlight() {
        long whId = 80L;
        long baseWg = 8001L;
        long burstWg = 8002L;
        ManagedWarehouse wh = ManagedWarehouse.create(whId, "wh_txn_alias", "", 800L, baseWg, Map.of(),
                1_700_000_000_000L)
                .withAddedCNGroup(new CNGroupMeta(801L, "cg_burst_1", burstWg, true,
                        1_700_000_001_000L, Map.of("priority", "10")), 1_700_000_001_000L);
        manager.replayCreateWarehouse(wh);
        attachAliveNode(8010L, whId, baseWg);
        attachAliveNode(8020L, whId, burstWg);

        // Base saturated so user SELECT bursts to cg_burst_1
        Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(
                new TCNGroupLoadInfo().setCngroup_id(800L).setWorker_group_id(baseWg)
                        .setRunning_queries(10).setPending_queries(2).setConcurrency_limit(10),
                new TCNGroupLoadInfo().setCngroup_id(801L).setWorker_group_id(burstWg)
                        .setRunning_queries(0).setPending_queries(0).setConcurrency_limit(10)));

        ConnectContext ctx = new ConnectContext();
        ctx.setGlobalStateMgr(gsm);
        ctx.setCurrentWarehouse("wh_txn_alias");

        // 1. BEGIN creates an uninitialized LazyComputeResource (txnResource) WITHOUT calling .get()
        StmtExecutor beginExec = mockExecutor(Mockito.mock(BeginStmt.class), false);
        ctx.setExecutor(beginExec);
        ctx.prepareComputeResourceForStatement(false);
        ComputeResource txnResourceRaw = ctx.getCurrentComputeResource();
        assertThat(txnResourceRaw).isInstanceOf(LazyComputeResource.class);
        LazyComputeResource txnResource = (LazyComputeResource) txnResourceRaw;
        assertThat(txnResource.isInitialized()).isFalse();

        // 2. Subsequent SELECT runs prepareComputeResourceForStatement(true) and acquires CNGroupComputeResource(cg_burst_1)
        StmtExecutor selectExec = mockExecutor(Mockito.mock(QueryStatement.class), false);
        ctx.setExecutor(selectExec);
        ctx.prepareComputeResourceForStatement(true);
        // Preparing SELECT must detach the stale BEGIN lazy resource without materializing it
        assertThat(txnResource.isInitialized()).isFalse();

        ComputeResource selectLazy = ctx.getCurrentComputeResource();
        assertThat(selectLazy).isInstanceOf(LazyComputeResource.class);
        assertThat(selectLazy).isNotSameAs(txnResource);
        ComputeResource selectMaterialized = ((LazyComputeResource) selectLazy).get();
        assertThat(selectMaterialized).isExactlyInstanceOf(CNGroupComputeResource.class);
        assertThat(((CNGroupComputeResource) selectMaterialized).getCnGroupName()).isEqualTo("cg_burst_1");
        assertThat(manager.getInFlightCount(baseWg)).isZero();
        assertThat(manager.getInFlightCount(burstWg)).isEqualTo(1);

        // 3. Materializing txnResource.get() while ctx.executor is STILL selectExec must resolve to stock
        // WarehouseComputeResource (NEVER CNGroupComputeResource) and MUST NOT increment or clobber inFlight.
        ComputeResource txnMaterialized = txnResource.get();
        assertThat(txnMaterialized).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(txnMaterialized.getWorkerGroupId()).isEqualTo(baseWg);
        assertThat(manager.getInFlightCount(baseWg)).isZero();
        assertThat(manager.getInFlightCount(burstWg)).isEqualTo(1);

        // Releasing SELECT's in-flight binding cleanly returns burst inFlight to 0
        manager.releaseInFlightComputeResource(ctx);
        assertThat(manager.getInFlightCount(baseWg)).isZero();
        assertThat(manager.getInFlightCount(burstWg)).isZero();
    }

    private static StmtExecutor mockExecutor(StatementBase parsedStmt, boolean internal) {
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getParsedStmt()).thenReturn(parsedStmt);
        Mockito.when(executor.isInternalStmt()).thenReturn(internal);
        return executor;
    }
}
