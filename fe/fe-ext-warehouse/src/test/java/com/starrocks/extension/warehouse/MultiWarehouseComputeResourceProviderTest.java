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
import com.starrocks.common.StarRocksException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.SessionVariableConstants.ComputationFragmentSchedulingPolicy;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TWarehouseInfo;
import com.starrocks.warehouse.Warehouse;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MultiWarehouseComputeResourceProviderTest {
    private static final long WH_ID = 10L;
    private static final long CN_GROUP_ID = 100L;
    private static final long WG_ID = 2001L;

    private long prevCacheTtlMs;
    private long prevLoadStaleMs;
    private boolean prevEnableQueryQueueV2;
    private double prevGlobalMemLimit;
    private int prevGlobalCpuLimit;
    private int prevGlobalConcurrencyLimit;
    private AtomicLong fakeClockMs;
    private MultiWarehouseComputeResourceProvider provider;
    private WarehouseManager warehouseManager;
    private GlobalStateMgr gsm;
    private BaseSlotManager slotManager;
    private SystemInfoService systemInfoService;
    private StarOSAgent starOSAgent;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeEach
    public void setUp() {
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;
        prevLoadStaleMs = Config.warehouse_cngroup_load_stale_ms;
        prevEnableQueryQueueV2 = Config.enable_query_queue_v2;
        prevGlobalMemLimit = GlobalVariable.getQueryQueueMemUsedPctLimit();
        prevGlobalCpuLimit = GlobalVariable.getQueryQueueCpuUsedPermilleLimit();
        prevGlobalConcurrencyLimit = GlobalVariable.getQueryQueueConcurrencyLimit();

        Config.warehouse_compute_node_cache_ttl_ms = 1000L;
        Config.warehouse_cngroup_load_stale_ms = 5000L;
        Config.enable_query_queue_v2 = true;
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.0);
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(0);
        GlobalVariable.setQueryQueueConcurrencyLimit(0);

        fakeClockMs = new AtomicLong(1_000_000L);
        provider = new MultiWarehouseComputeResourceProvider(fakeClockMs::get);
        warehouseManager = new WarehouseManager(provider, new ArrayList<>());
        warehouseManager.initDefaultWarehouse();

        systemInfoService = Mockito.mock(SystemInfoService.class);
        starOSAgent = Mockito.mock(StarOSAgent.class);
        slotManager = Mockito.mock(BaseSlotManager.class);
        Mockito.when(slotManager.getCNGroupLoadInfos(Mockito.anyLong())).thenReturn(Collections.emptyList());

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.isLeader()).thenReturn(true);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(warehouseManager);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getSlotManager()).thenReturn(slotManager);
        Mockito.when(gsm.getResourceUsageMonitor()).thenReturn(Mockito.mock(ResourceUsageMonitor.class));
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);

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
        Config.warehouse_compute_node_cache_ttl_ms = prevCacheTtlMs;
        Config.warehouse_cngroup_load_stale_ms = prevLoadStaleMs;
        Config.enable_query_queue_v2 = prevEnableQueryQueueV2;
        GlobalVariable.setQueryQueueMemUsedPctLimit(prevGlobalMemLimit);
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(prevGlobalCpuLimit);
        GlobalVariable.setQueryQueueConcurrencyLimit(prevGlobalConcurrencyLimit);
    }

    private ManagedWarehouse createWarehouse(long id, String name, long cnGroupId, long wgId, WarehouseState state) {
        ManagedWarehouse running = ManagedWarehouse.create(
                id, name, "test", cnGroupId, wgId, Map.of("size", "x1", "replica_num", "1"), 1_700_000_000_000L);
        return state == WarehouseState.RUNNING ? running : running.withState(state, 1_700_000_001_000L);
    }

    private ComputeNode newComputeNode(long id, String host, boolean alive) {
        return newComputeNode(id, host, alive, WH_ID, WG_ID);
    }

    private ComputeNode newComputeNode(long id, String host, boolean alive, long warehouseId, long workerGroupId) {
        ComputeNode node = new ComputeNode(id, host, 9050);
        node.setWarehouseId(warehouseId);
        node.setWorkerGroupId(workerGroupId);
        node.setAlive(alive);
        return node;
    }

    @Test
    public void testAcquireReturnsStockWarehouseComputeResourceAndRejectsSuspended() throws StarRocksException {
        ManagedWarehouse runningWh = createWarehouse(WH_ID, "wh_bi", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING);
        warehouseManager.addWarehouse(runningWh);

        ComputeNode aliveNode = newComputeNode(101L, "10.0.0.1", true);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(aliveNode);

        CRAcquireContext ctx = CRAcquireContext.of(WH_ID);
        Optional<ComputeResource> acquired = provider.acquireComputeResource(runningWh, ctx);
        assertThat(acquired).isPresent();
        assertThat(acquired.get()).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(acquired.get().getWarehouseId()).isEqualTo(WH_ID);
        assertThat(acquired.get().getWorkerGroupId()).isEqualTo(WG_ID);

        // Suspended warehouse must reject with ErrorReportException(ERR_WAREHOUSE_SUSPENDED)
        ManagedWarehouse suspendedWh = runningWh.withState(WarehouseState.SUSPENDED, 1_700_000_005_000L);
        warehouseManager.addWarehouse(suspendedWh);
        assertThatThrownBy(() -> provider.acquireComputeResource(suspendedWh, ctx))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> {
                    ErrorReportException err = (ErrorReportException) t;
                    assertThat(err.getErrorCode()).isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED);
                    assertThat(err.getMessage()).contains("wh_bi");
                });

        // Running warehouse with 0 alive CNs returns Optional.empty()
        warehouseManager.addWarehouse(runningWh);
        aliveNode.setAlive(false);
        assertThat(provider.acquireComputeResource(runningWh, ctx)).isEmpty();

        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(Collections.emptyList());
        provider.clearCache();
        assertThat(provider.acquireComputeResource(runningWh, ctx)).isEmpty();

        // Null warehouse rejects with ERR_UNKNOWN_WAREHOUSE (matching upstream)
        assertThatThrownBy(() -> provider.acquireComputeResource(null, CRAcquireContext.of(999L)))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> {
                    ErrorReportException err = (ErrorReportException) t;
                    assertThat(err.getErrorCode()).isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE);
                    assertThat(err.getMessage()).contains("id: 999");
                });

        // Non-ManagedWarehouse whose isAvailable() is false returns Optional.empty()
        Warehouse unavailableWh = Mockito.mock(Warehouse.class);
        Mockito.when(unavailableWh.getId()).thenReturn(77L);
        Mockito.when(unavailableWh.getName()).thenReturn("wh_unavailable");
        Mockito.when(unavailableWh.isAvailable()).thenReturn(false);
        assertThat(provider.acquireComputeResource(unavailableWh, CRAcquireContext.of(77L))).isEmpty();
    }

    @Test
    public void testGetAllComputeNodeIdsNeverThrowsOnSuspendedAndFiltersNullNodes() throws StarRocksException {
        ManagedWarehouse suspendedWh = createWarehouse(WH_ID, "wh_susp", CN_GROUP_ID, WG_ID, WarehouseState.SUSPENDED);
        warehouseManager.addWarehouse(suspendedWh);

        ComputeNode node101 = newComputeNode(101L, "10.0.0.1", true);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L, 999L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(node101);
        Mockito.when(systemInfoService.getBackendOrComputeNode(999L)).thenReturn(null);

        ComputeResource cr = WarehouseComputeResource.of(WH_ID);
        List<Long> ids = provider.getAllComputeNodeIds(cr);
        assertThat(ids).containsExactly(101L);

        // Must be mutable (e.g. PulsarUtil calls Collections.shuffle) and safe for DefaultSharedDataWorkerProvider
        Collections.shuffle(ids);
        DefaultSharedDataWorkerProvider workerProvider = new DefaultSharedDataWorkerProvider.Factory()
                .captureAvailableWorkers(systemInfoService, true, -1,
                        ComputationFragmentSchedulingPolicy.ALL_NODES, cr);
        assertThat(workerProvider.getAllAvailableNodes()).containsExactly(101L);

        // If 101L is later dropped on FE while TTL cache is warm, live null filtering immediately excludes 101L
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(null);
        assertThat(provider.getAllComputeNodeIds(cr)).isEmpty();
        Mockito.verify(starOSAgent, Mockito.times(1)).getWorkersByWorkerGroup(WG_ID);

        // Null ComputeResource returns empty list; unknown warehouse throws ERR_UNKNOWN_WAREHOUSE (matching upstream)
        assertThat(provider.getAllComputeNodeIds(null)).isEmpty();
        assertThat(provider.getAliveComputeNodes(null)).isEmpty();
        assertThatThrownBy(() -> provider.getAllComputeNodeIds(WarehouseComputeResource.of(404L)))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));
        assertThatThrownBy(() -> provider.getAliveComputeNodes(WarehouseComputeResource.of(404L)))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));

        // StarRocksException from StarMgr returns empty list and must NOT be cached
        provider.clearCache();
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(node101);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID))
                .thenThrow(new StarRocksException("starmgr temporary failure"))
                .thenReturn(List.of(101L));
        assertThat(provider.getAllComputeNodeIds(cr)).isEmpty();
        assertThat(provider.getAllComputeNodeIds(cr)).containsExactly(101L);
    }

    @Test
    public void testTtlCacheReducesStarMgrRpcsWhileIsAliveExcludesShutdownImmediately() throws StarRocksException {
        ManagedWarehouse runningWh = createWarehouse(WH_ID, "wh_etl", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING);
        warehouseManager.addWarehouse(runningWh);

        ComputeNode node101 = newComputeNode(101L, "10.0.0.1", true);
        ComputeNode node102 = newComputeNode(102L, "10.0.0.2", true);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID))
                .thenReturn(List.of(101L))
                .thenReturn(List.of(101L, 102L))
                .thenReturn(List.of(102L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(node101);
        Mockito.when(systemInfoService.getBackendOrComputeNode(102L)).thenReturn(node102);

        ComputeResource cr = WarehouseComputeResource.of(WH_ID);

        // First call at t=1_000_000 populates TTL cache (expireAt = 1_001_000)
        assertThat(provider.getAliveComputeNodes(cr)).containsExactly(node101);
        // Second call within TTL uses cached worker list (only 1 RPC total)
        fakeClockMs.addAndGet(500L);
        assertThat(provider.getAliveComputeNodes(cr)).containsExactly(node101);
        Mockito.verify(starOSAgent, Mockito.times(1)).getWorkersByWorkerGroup(WG_ID);

        // Transition node 101L to SHUTDOWN via real ComputeNode heartbeat handler: 0 ms exclusion even on warm cache
        BackendHbResponse shutdownHb = new BackendHbResponse(101L, TStatusCode.SHUTDOWN, "pod terminating");
        node101.handleHbResponse(shutdownHb, false);
        assertThat(node101.isAlive()).isFalse();
        assertThat(provider.getAliveComputeNodes(cr)).isEmpty();
        assertThat(provider.isResourceAvailable(cr)).isFalse();
        Mockito.verify(starOSAgent, Mockito.times(1)).getWorkersByWorkerGroup(WG_ID);

        // Advance clock to exact TTL expiry boundary (t = 1_001_000): StarMgr is re-queried and sees 102L
        fakeClockMs.addAndGet(500L);
        assertThat(provider.getAliveComputeNodes(cr)).containsExactly(node102);
        assertThat(provider.isResourceAvailable(cr)).isTrue();
        Mockito.verify(starOSAgent, Mockito.times(2)).getWorkersByWorkerGroup(WG_ID);

        // Explicit invalidateWorkerGroupCache forces immediate refresh before TTL expiry
        provider.invalidateWorkerGroupCache(WG_ID);
        assertThat(provider.getAliveComputeNodes(cr)).containsExactly(node102);
        Mockito.verify(starOSAgent, Mockito.times(3)).getWorkersByWorkerGroup(WG_ID);

        // Transitioning node 102L to DISCONNECTED (isAlive == false) also excludes it immediately on warm cache
        node102.setAlive(false);
        assertThat(provider.getAliveComputeNodes(cr)).isEmpty();
        Mockito.verify(starOSAgent, Mockito.times(3)).getWorkersByWorkerGroup(WG_ID);

        // ttl <= 0 bypasses cache completely and clears prior cached entry
        Config.warehouse_compute_node_cache_ttl_ms = 0L;
        provider.getAllComputeNodeIds(cr);
        provider.getAllComputeNodeIds(cr);
        Mockito.verify(starOSAgent, Mockito.times(5)).getWorkersByWorkerGroup(WG_ID);

        Config.warehouse_compute_node_cache_ttl_ms = -1L;
        provider.getAllComputeNodeIds(cr);
        Mockito.verify(starOSAgent, Mockito.times(6)).getWorkersByWorkerGroup(WG_ID);
    }

    @Test
    public void testOfComputeResourceReturnsStockWarehouseComputeResource() {
        ComputeResource cr = provider.ofComputeResource(WH_ID, WG_ID);
        assertThat(cr).isNotNull();
        assertThat(cr).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(cr.getWarehouseId()).isEqualTo(WH_ID);

        ComputeResource negativeCr = provider.ofComputeResource(-1L, 100L);
        assertThat(negativeCr).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(negativeCr.getWarehouseId()).isEqualTo(-1L);
    }

    @Test
    public void testGetComputeResourcesIsResourceAvailableAndInstanceIsolation() throws StarRocksException {
        ManagedWarehouse runningWh = createWarehouse(WH_ID, "wh_iso", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING);
        warehouseManager.addWarehouse(runningWh);
        ComputeNode node101 = newComputeNode(101L, "10.0.0.1", true);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(node101);

        List<ComputeResource> resources = provider.getComputeResources(runningWh);
        assertThat(resources).hasSize(1);
        assertThat(resources.get(0)).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(resources.get(0).getWarehouseId()).isEqualTo(WH_ID);

        assertThatThrownBy(() -> provider.getComputeResources(null))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));

        // isResourceAvailable returns false without polluting active ConnectContext error state
        ConnectContext ctx = new ConnectContext();
        try (var scope = ctx.bindScope()) {
            assertThat(provider.isResourceAvailable(null)).isFalse();
            assertThat(provider.isResourceAvailable(WarehouseComputeResource.of(9999L))).isFalse();

            ManagedWarehouse suspendedWh = runningWh.withState(WarehouseState.SUSPENDED, 1_700_000_002_000L);
            warehouseManager.addWarehouse(suspendedWh);
            assertThat(provider.isResourceAvailable(WarehouseComputeResource.of(WH_ID))).isFalse();
            assertThat(ctx.getState().isError()).isFalse();
        }

        // Shared-nothing mode matches upstream: isResourceAvailable returns true and acquire succeeds
        warehouseManager.addWarehouse(runningWh);
        runModeStatic.when(RunMode::isSharedDataMode).thenReturn(false);
        assertThat(provider.isResourceAvailable(WarehouseComputeResource.of(9999L))).isTrue();
        assertThat(provider.acquireComputeResource(runningWh, CRAcquireContext.of(WH_ID))).isPresent();

        // Instance isolation: two provider instances maintain independent caches
        runModeStatic.when(RunMode::isSharedDataMode).thenReturn(true);
        MultiWarehouseComputeResourceProvider secondProvider = new MultiWarehouseComputeResourceProvider();
        ComputeResource cr = WarehouseComputeResource.of(WH_ID);
        provider.getAllComputeNodeIds(cr);
        secondProvider.getAllComputeNodeIds(cr);
        Mockito.verify(starOSAgent, Mockito.times(2)).getWorkersByWorkerGroup(WG_ID);

        // Clearing first provider cache leaves second provider cache warm
        provider.clearCache();
        secondProvider.getAllComputeNodeIds(cr);
        Mockito.verify(starOSAgent, Mockito.times(2)).getWorkersByWorkerGroup(WG_ID);
    }

    @Test
    public void testFiltersRecycledIpNodeOwnedByDifferentWarehouseOrWorkerGroup() throws StarRocksException {
        ManagedWarehouse whOld = createWarehouse(WH_ID, "wh_old", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING);
        warehouseManager.addWarehouse(whOld);

        // Node 201 belongs to a different warehouse (simulating Pod IP recycled into another warehouse)
        ComputeNode otherWhNode = newComputeNode(201L, "10.0.0.50", true, WH_ID + 1, WG_ID + 1);
        // Node 202 has matching warehouseId but mismatched workerGroupId
        ComputeNode otherWgNode = newComputeNode(202L, "10.0.0.51", true, WH_ID, WG_ID + 2);
        // Node 203 genuinely belongs to whOld / WG_ID
        ComputeNode ownedNode = newComputeNode(203L, "10.0.0.52", true, WH_ID, WG_ID);

        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(201L, 202L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(201L)).thenReturn(otherWhNode);
        Mockito.when(systemInfoService.getBackendOrComputeNode(202L)).thenReturn(otherWgNode);
        Mockito.when(systemInfoService.getBackendOrComputeNode(203L)).thenReturn(ownedNode);

        ComputeResource cr = WarehouseComputeResource.of(WH_ID);
        assertThat(provider.getAllComputeNodeIds(cr)).isEmpty();
        assertThat(provider.getAliveComputeNodes(cr)).isEmpty();
        assertThat(provider.isResourceAvailable(cr)).isFalse();
        assertThat(provider.acquireComputeResource(whOld, CRAcquireContext.of(WH_ID))).isEmpty();

        // Once an owned node exists alongside mismatched ones, only the owned node is returned
        provider.invalidateWorkerGroupCache(WG_ID);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(201L, 202L, 203L));
        assertThat(provider.getAllComputeNodeIds(cr)).containsExactly(203L);
        assertThat(provider.getAliveComputeNodes(cr)).containsExactly(ownedNode);
        assertThat(provider.isResourceAvailable(cr)).isTrue();
    }

    @Test
    public void testMultiCNGroupOfComputeResourceAndGetComputeResourcesCacheSelectSafety() {
        long burstCgId = 101L;
        long burstWgId = 2002L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_multi", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burstCgId, "cg_burst_1", burstWgId, true,
                        1_700_000_002_000L, Map.of("priority", "10")), 1_700_000_002_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeResource primaryCr = provider.ofComputeResource(WH_ID, WG_ID);
        assertThat(primaryCr).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(primaryCr.getWarehouseId()).isEqualTo(WH_ID);

        ComputeResource burstCr = provider.ofComputeResource(WH_ID, burstWgId);
        assertThat(burstCr).isExactlyInstanceOf(CNGroupComputeResource.class);
        CNGroupComputeResource cgr = (CNGroupComputeResource) burstCr;
        assertThat(cgr.getWarehouseId()).isEqualTo(WH_ID);
        assertThat(cgr.getWorkerGroupId()).isEqualTo(burstWgId);
        assertThat(cgr.getCnGroupId()).isEqualTo(burstCgId);
        assertThat(cgr.getCnGroupName()).isEqualTo("cg_burst_1");

        ComputeResource unknownWgCr = provider.ofComputeResource(WH_ID, 9999L);
        assertThat(unknownWgCr).isExactlyInstanceOf(CNGroupComputeResource.class);
        CNGroupComputeResource unknownCgr = (CNGroupComputeResource) unknownWgCr;
        assertThat(unknownCgr.getWorkerGroupId()).isEqualTo(9999L);
        assertThat(unknownCgr.getCnGroupId()).isEqualTo(-1L);
        assertThat(unknownCgr.getCnGroupName()).isEmpty();

        // getComputeResources MUST always return a single stock WarehouseComputeResource (CACHE SELECT rollback safety)
        List<ComputeResource> resources = provider.getComputeResources(multiWh);
        assertThat(resources).hasSize(1);
        assertThat(resources.get(0)).isExactlyInstanceOf(WarehouseComputeResource.class);
        assertThat(resources.get(0).getWarehouseId()).isEqualTo(WH_ID);
    }

    @Test
    public void testIsResourceAvailableLazyUnwrappingAndMidPlanningDisableDrain() throws StarRocksException {
        long burstCgId = 101L;
        long burstWgId = 2002L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_drain", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burstCgId, "cg_burst_1", burstWgId, true,
                        1_700_000_002_000L, Map.of("priority", "10")), 1_700_000_002_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeNode primaryNode = newComputeNode(101L, "10.0.0.1", true, WH_ID, WG_ID);
        ComputeNode burstNode = newComputeNode(102L, "10.0.0.2", true, WH_ID, burstWgId);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burstWgId)).thenReturn(List.of(102L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(primaryNode);
        Mockito.when(systemInfoService.getBackendOrComputeNode(102L)).thenReturn(burstNode);

        // Uninitialized LazyComputeResource must NOT materialize when checking availability
        AtomicInteger supplierCalls = new AtomicInteger(0);
        LazyComputeResource uninitLazy = LazyComputeResource.of(WH_ID, () -> {
            supplierCalls.incrementAndGet();
            return CNGroupComputeResource.of(WH_ID, burstWgId, burstCgId, "cg_burst_1");
        });
        assertThat(provider.isResourceAvailable(uninitLazy)).isTrue();
        assertThat(uninitLazy.isInitialized()).isFalse();
        assertThat(supplierCalls.get()).isZero();

        // Initialized LazyComputeResource(CNGroupComputeResource) stays available after DISABLE CNGROUP (mid-planning drain)
        LazyComputeResource initLazy = LazyComputeResource.of(WH_ID,
                () -> CNGroupComputeResource.of(WH_ID, burstWgId, burstCgId, "cg_burst_1"));
        assertThat(initLazy.get()).isInstanceOf(CNGroupComputeResource.class);
        assertThat(initLazy.isInitialized()).isTrue();
        assertThat(provider.isResourceAvailable(initLazy)).isTrue();

        ManagedWarehouse disabledBurstWh = multiWh.withCNGroupEnabled("cg_burst_1", false, 1_700_000_003_000L);
        warehouseManager.addWarehouse(disabledBurstWh);
        assertThat(provider.isResourceAvailable(initLazy)).isTrue();

        // When burst nodes die, availability becomes false
        burstNode.setAlive(false);
        assertThat(provider.isResourceAvailable(initLazy)).isFalse();

        // Restoring node alive restores availability, then dropping the CNGroup makes it false
        burstNode.setAlive(true);
        assertThat(provider.isResourceAvailable(initLazy)).isTrue();
        ManagedWarehouse droppedBurstWh = disabledBurstWh.withDroppedCNGroup("cg_burst_1", 1_700_000_004_000L);
        warehouseManager.addWarehouse(droppedBurstWh);
        assertThat(provider.isResourceAvailable(initLazy)).isFalse();
    }

    @Test
    public void testStandardSpilloverTriggersPriorityAndDefaultIntentPinning() throws StarRocksException {
        long burst1Id = 101L;
        long burst1Wg = 2002L;
        long burst2Id = 102L;
        long burst2Wg = 2003L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_std", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burst2Id, "cg_burst_2", burst2Wg, true,
                        1_700_000_002_000L, Map.of("priority", "20")), 1_700_000_002_000L)
                .withAddedCNGroup(new CNGroupMeta(burst1Id, "cg_burst_1", burst1Wg, true,
                        1_700_000_003_000L, Map.of("priority", "10")), 1_700_000_003_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeNode n1 = newComputeNode(101L, "10.0.0.1", true, WH_ID, WG_ID);
        ComputeNode n2 = newComputeNode(102L, "10.0.0.2", true, WH_ID, burst1Wg);
        ComputeNode n3 = newComputeNode(103L, "10.0.0.3", true, WH_ID, burst2Wg);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burst1Wg)).thenReturn(List.of(102L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burst2Wg)).thenReturn(List.of(103L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(n1);
        Mockito.when(systemInfoService.getBackendOrComputeNode(102L)).thenReturn(n2);
        Mockito.when(systemInfoService.getBackendOrComputeNode(103L)).thenReturn(n3);

        CRAcquireContext readCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.STANDARD, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        CRAcquireContext defaultCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.STANDARD, null,
                CRAcquireContext.Intent.DEFAULT, null);

        // 1. Idle -> STANDARD picks primary (as CNGroupComputeResource)
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 0, 0, 10, 0.2, 100, false, 0, 16),
                loadInfo(burst1Id, burst1Wg, 0, 0, 10, 0.1, 50, false, 0, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.1, 50, false, 0, 16)));
        Optional<ComputeResource> idleRes = provider.acquireComputeResource(multiWh, readCtx);
        assertThat(idleRes).isPresent();
        assertThat(idleRes.get()).isExactlyInstanceOf(CNGroupComputeResource.class);
        assertThat(((CNGroupComputeResource) idleRes.get()).getCnGroupName()).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);

        // 2. Primary saturated by pending > 0 -> spills to cg_burst_1 (priority 10 < 20), while DEFAULT stays stock
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 2, 1, 10, 0.2, 100, false, 2, 16),
                loadInfo(burst1Id, burst1Wg, 0, 0, 10, 0.1, 50, false, 0, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.1, 50, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");
        assertThat(provider.acquireComputeResource(multiWh, defaultCtx).orElseThrow())
                .isExactlyInstanceOf(WarehouseComputeResource.class);

        // 3. Primary saturated by concurrency limit -> spills to cg_burst_1
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 10, 0, 10, 0.2, 100, false, 10, 16),
                loadInfo(burst1Id, burst1Wg, 3, 0, 10, 0.1, 50, false, 3, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.1, 50, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // 4. Primary saturated by V2 physical slots (allocatedSlots >= maxSlots) -> spills to cg_burst_1
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 4, 0, 0, 0.2, 100, false, 16, 16),
                loadInfo(burst1Id, burst1Wg, 1, 0, 0, 0.1, 50, false, 4, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 0, 0.1, 50, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // 5. Primary saturated by memory_gate_blocked -> spills to cg_burst_1
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 1, 0, 10, 0.5, 100, true, 1, 16),
                loadInfo(burst1Id, burst1Wg, 0, 0, 10, 0.1, 50, false, 0, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.1, 50, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // 6. Primary saturated by max_mem_used_pct >= effectiveMemLimit -> spills to cg_burst_1
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.8);
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 1, 0, 10, 0.85, 100, false, 1, 16),
                loadInfo(burst1Id, burst1Wg, 0, 0, 10, 0.20, 50, false, 0, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.20, 50, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.0);

        // 7. Primary saturated by max_cpu_used_permille >= effectiveCpuLimit -> spills to cg_burst_1
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(800);
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 1, 0, 10, 0.20, 850, false, 1, 16),
                loadInfo(burst1Id, burst1Wg, 0, 0, 10, 0.20, 200, false, 0, 16),
                loadInfo(burst2Id, burst2Wg, 0, 0, 10, 0.20, 200, false, 0, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(0);

        // 8. All saturated -> lowest relative load, ties by fewest pending then priority order
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 10, 5, 10, 0.5, 100, false, 10, 16), // rel=1.5, pending=5
                loadInfo(burst1Id, burst1Wg, 9, 3, 10, 0.5, 100, false, 9, 16),    // rel=1.2, pending=3
                loadInfo(burst2Id, burst2Wg, 10, 2, 10, 0.5, 100, false, 10, 16))); // rel=1.2, pending=2 -> wins!
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, readCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_2");
    }

    @Test
    public void testRandomSpreadRoundRobinTieBreakAndLocalFirstFallback() throws StarRocksException {
        long burst1Id = 101L;
        long burst1Wg = 2002L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_rand", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burst1Id, "cg_burst_1", burst1Wg, true,
                        1_700_000_002_000L, Map.of("priority", "10")), 1_700_000_002_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeNode n1 = newComputeNode(101L, "10.0.0.1", true, WH_ID, WG_ID);
        ComputeNode n2 = newComputeNode(102L, "10.0.0.2", true, WH_ID, burst1Wg);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burst1Wg)).thenReturn(List.of(102L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(n1);
        Mockito.when(systemInfoService.getBackendOrComputeNode(102L)).thenReturn(n2);

        // Equal load -> RANDOM alternates via round-robin cursor
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 2, 0, 10, 0.2, 100, false, 2, 16),
                loadInfo(burst1Id, burst1Wg, 2, 0, 10, 0.2, 100, false, 2, 16)));
        CRAcquireContext randomCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.RANDOM, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        String first = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randomCtx).orElseThrow())
                .getCnGroupName();
        String second = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randomCtx).orElseThrow())
                .getCnGroupName();
        assertThat(first).isNotEqualTo(second);

        // Uneven load -> RANDOM picks lowest relative load
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 6, 0, 10, 0.2, 100, false, 6, 16),
                loadInfo(burst1Id, burst1Wg, 1, 0, 10, 0.2, 100, false, 1, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randomCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // LOCAL_FIRST behaves as STANDARD
        CRAcquireContext localFirstCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.LOCAL_FIRST, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, localFirstCtx).orElseThrow())
                .getCnGroupName()).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);

        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 10, 1, 10, 0.2, 100, false, 10, 16),
                loadInfo(burst1Id, burst1Wg, 1, 0, 10, 0.2, 100, false, 1, 16)));
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, localFirstCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");
    }

    @Test
    public void testMinRoutableNodesStarMgrRegistrationFilterAndObserverStaleFallback() throws StarRocksException {
        long burstId = 101L;
        long burstWg = 2002L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_obs", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burstId, "cg_burst_1", burstWg, true,
                        1_700_000_002_000L, Map.of("min_routable_nodes", "2", "priority", "10")),
                        1_700_000_002_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeNode primaryNode = newComputeNode(101L, "10.0.0.1", true, WH_ID, WG_ID);
        ComputeNode burstNode1 = newComputeNode(201L, "10.0.0.2", true, WH_ID, burstWg);
        ComputeNode burstNode2 = newComputeNode(202L, "10.0.0.3", true, WH_ID, burstWg);
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(primaryNode);
        Mockito.when(systemInfoService.getBackendOrComputeNode(201L)).thenReturn(burstNode1);
        Mockito.when(systemInfoService.getBackendOrComputeNode(202L)).thenReturn(burstNode2);

        // Only 1 burst node registered in StarMgr (even though 2 are alive in FE) -> below min_routable_nodes=2
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burstWg)).thenReturn(List.of(201L));
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 10, 2, 10, 0.9, 900, true, 16, 16),
                loadInfo(burstId, burstWg, 0, 0, 10, 0.1, 100, false, 0, 16)));

        CRAcquireContext stdCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.STANDARD, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        CRAcquireContext randCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.RANDOM, null,
                CRAcquireContext.Intent.READ_QUERY, null);

        // Burst skipped because only 1 StarMgr-registered node < min_routable_nodes=2 -> primary chosen
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, stdCtx).orElseThrow())
                .getCnGroupName()).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);

        // Register 2nd burst node in StarMgr -> burst becomes eligible
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burstWg)).thenReturn(List.of(201L, 202L));
        provider.invalidateWorkerGroupCache(burstWg);
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, stdCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // Switch to Observer FE with CNGroupLoadSyncDaemon
        Mockito.when(gsm.isLeader()).thenReturn(false);
        TGetWarehousesResponse resp = new TGetWarehousesResponse()
                .setStatus(new TStatus(TStatusCode.OK))
                .setWarehouse_infos(List.of(new TWarehouseInfo()
                        .setId(WH_ID)
                        .setWarehouse("wh_obs")
                        .setCngroup_loads(List.of(
                                loadInfo(CN_GROUP_ID, WG_ID, 10, 2, 10, 0.9, 900, true, 16, 16),
                                loadInfo(burstId, burstWg, 0, 0, 10, 0.1, 100, false, 0, 16)))));
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> resp, fakeClockMs::get);
        provider.setLoadSyncDaemon(daemon);
        assertThat(provider.getLoadSyncDaemon()).isSameAs(daemon);

        // Before first sync (missing snapshot): STANDARD falls back to primary, RANDOM round-robins
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, stdCtx).orElseThrow())
                .getCnGroupName()).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);
        String r1 = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randCtx).orElseThrow())
                .getCnGroupName();
        String r2 = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randCtx).orElseThrow())
                .getCnGroupName();
        assertThat(r1).isNotEqualTo(r2);

        // After fresh sync: Observer spills to cg_burst_1 under STANDARD
        daemon.runAfterCatalogReady();
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, stdCtx).orElseThrow())
                .getCnGroupName()).isEqualTo("cg_burst_1");

        // Advance clock past stale threshold -> Observer treats snapshot as stale and falls back to primary / round-robin
        fakeClockMs.addAndGet(Config.warehouse_cngroup_load_stale_ms + 100L);
        assertThat(((CNGroupComputeResource) provider.acquireComputeResource(multiWh, stdCtx).orElseThrow())
                .getCnGroupName()).isEqualTo(CNGroupMeta.DEFAULT_CNGROUP_NAME);
        String s1 = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randCtx).orElseThrow())
                .getCnGroupName();
        String s2 = ((CNGroupComputeResource) provider.acquireComputeResource(multiWh, randCtx).orElseThrow())
                .getCnGroupName();
        assertThat(s1).isNotEqualTo(s2);
    }

    @Test
    public void testInvalidateWarehouseRemovesRoutingState() throws StarRocksException {
        long burstId = 101L;
        long burstWg = 2002L;
        ManagedWarehouse multiWh = createWarehouse(WH_ID, "wh_inval", CN_GROUP_ID, WG_ID, WarehouseState.RUNNING)
                .withAddedCNGroup(new CNGroupMeta(burstId, "cg_burst_1", burstWg, true,
                        1_700_000_002_000L, Map.of("priority", "10")), 1_700_000_002_000L);
        warehouseManager.addWarehouse(multiWh);

        ComputeNode n1 = newComputeNode(101L, "10.0.0.1", true, WH_ID, WG_ID);
        ComputeNode n2 = newComputeNode(102L, "10.0.0.2", true, WH_ID, burstWg);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(WG_ID)).thenReturn(List.of(101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burstWg)).thenReturn(List.of(102L));
        Mockito.when(systemInfoService.getBackendOrComputeNode(101L)).thenReturn(n1);
        Mockito.when(systemInfoService.getBackendOrComputeNode(102L)).thenReturn(n2);
        Mockito.when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(List.of(
                loadInfo(CN_GROUP_ID, WG_ID, 0, 0, 10, 0.1, 50, false, 0, 16),
                loadInfo(burstId, burstWg, 0, 0, 10, 0.1, 50, false, 0, 16)));

        CRAcquireContext randomCtx = CRAcquireContext.of(WH_ID, CRAcquireStrategy.RANDOM, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        assertThat(provider.acquireComputeResource(multiWh, randomCtx)).isPresent();
        assertThat(provider.hasRoundRobinCursorForTesting(WH_ID)).isTrue();
        assertThat(provider.hasSelectionLockForTesting(WH_ID)).isTrue();

        provider.invalidateWarehouse(WH_ID);
        assertThat(provider.hasRoundRobinCursorForTesting(WH_ID)).isFalse();
        assertThat(provider.hasSelectionLockForTesting(WH_ID)).isFalse();
    }

    @Test
    public void testAcquireComputeResourceMicroBenchmark16Groups200NodesP99Under1Ms() throws StarRocksException {
        Config.warehouse_compute_node_cache_ttl_ms = 60_000L;
        SystemInfoService realClusterInfo = new SystemInfoService();
        NodeMgr realNodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(realNodeMgr.getClusterInfo()).thenReturn(realClusterInfo);
        Mockito.when(gsm.getNodeMgr()).thenReturn(realNodeMgr);

        long baseWhId = 50L;
        long baseWgId = 5000L;
        ManagedWarehouse wh = createWarehouse(baseWhId, "wh_bench", 500L, baseWgId, WarehouseState.RUNNING);
        Map<Long, List<Long>> wgWorkers = new LinkedHashMap<>();
        List<TCNGroupLoadInfo> loadInfos = new ArrayList<>();

        long nodeIdSeq = 10_000L;
        int totalGroups = 16;
        int nodesPerGroup = 200;
        for (int g = 0; g < totalGroups; g++) {
            long cgId = 500L + g;
            long wgId = baseWgId + g;
            if (g > 0) {
                wh = wh.withAddedCNGroup(new CNGroupMeta(cgId, "cg_burst_" + g, wgId, true,
                        1_700_000_000_000L + g, Map.of("priority", String.valueOf(g * 10))),
                        1_700_000_000_000L + g);
            }
            List<Long> workerIds = new ArrayList<>(nodesPerGroup);
            for (int n = 0; n < nodesPerGroup; n++) {
                long nodeId = ++nodeIdSeq;
                ComputeNode node = new ComputeNode(nodeId, "10." + g + "." + (n / 256) + "." + (n % 256), 9050);
                node.setWarehouseId(baseWhId);
                node.setWorkerGroupId(wgId);
                node.setAlive(true);
                realClusterInfo.addComputeNode(node);
                workerIds.add(nodeId);
            }
            wgWorkers.put(wgId, workerIds);
            // Saturate groups 0..14 so routing scans all 16 groups
            loadInfos.add(loadInfo(cgId, wgId, g < 15 ? 10 : 1, g < 15 ? 1 : 0, 10, 0.3, 200, false, 4, 64));
        }
        warehouseManager.addWarehouse(wh);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(Mockito.anyLong()))
                .thenAnswer(inv -> wgWorkers.getOrDefault((Long) inv.getArgument(0), Collections.emptyList()));

        // Use Observer snapshot path (immutable in-memory snapshot, zero RPCs on hot path)
        Mockito.when(gsm.isLeader()).thenReturn(false);
        TGetWarehousesResponse resp = new TGetWarehousesResponse()
                .setStatus(new TStatus(TStatusCode.OK))
                .setWarehouse_infos(List.of(new TWarehouseInfo()
                        .setId(baseWhId)
                        .setWarehouse("wh_bench")
                        .setCngroup_loads(loadInfos)));
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> resp, fakeClockMs::get);
        daemon.runAfterCatalogReady();
        provider.setLoadSyncDaemon(daemon);

        CRAcquireContext readCtx = CRAcquireContext.of(baseWhId, CRAcquireStrategy.STANDARD, null,
                CRAcquireContext.Intent.READ_QUERY, null);

        // Warmup TTL cache + JIT
        for (int i = 0; i < 500; i++) {
            Optional<ComputeResource> res = provider.acquireComputeResource(wh, readCtx);
            assertThat(res).isPresent();
            assertThat(((CNGroupComputeResource) res.get()).getCnGroupName()).isEqualTo("cg_burst_15");
        }
        Mockito.clearInvocations(starOSAgent);

        int iterations = 1000;
        long[] latenciesNs = new long[iterations];
        for (int i = 0; i < iterations; i++) {
            long startNs = System.nanoTime();
            Optional<ComputeResource> res = provider.acquireComputeResource(wh, readCtx);
            latenciesNs[i] = System.nanoTime() - startNs;
            assertThat(res).isPresent();
        }
        Arrays.sort(latenciesNs);
        long p99Ns = latenciesNs[(int) Math.ceil(iterations * 0.99) - 1];
        assertThat(p99Ns)
                .as("acquireComputeResource p99 at 16 CNGroups x 200 nodes must be < 1 ms (actual=%.3f ms)",
                        p99Ns / 1_000_000.0)
                .isLessThan(1_000_000L);
        Mockito.verifyNoInteractions(starOSAgent);
    }

    private static TCNGroupLoadInfo loadInfo(long cgId, long wgId, int running, int pending, int concurrencyLimit,
                                             double maxMemPct, int maxCpuPermille, boolean memGateBlocked,
                                             int allocatedSlots, int maxSlots) {
        return new TCNGroupLoadInfo()
                .setCngroup_id(cgId)
                .setWorker_group_id(wgId)
                .setRunning_queries(running)
                .setPending_queries(pending)
                .setConcurrency_limit(concurrencyLimit)
                .setMax_mem_used_pct(maxMemPct)
                .setMax_cpu_used_permille(maxCpuPermille)
                .setMemory_gate_blocked(memGateBlocked)
                .setAllocated_slots(allocatedSlots)
                .setMax_slots(maxSlots);
    }
}
