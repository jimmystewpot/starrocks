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
import com.starrocks.qe.SessionVariableConstants.ComputationFragmentSchedulingPolicy;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.BackendHbResponse;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MultiWarehouseComputeResourceProviderTest {
    private static final long WH_ID = 10L;
    private static final long CN_GROUP_ID = 100L;
    private static final long WG_ID = 2001L;

    private long prevCacheTtlMs;
    private AtomicLong fakeClockMs;
    private MultiWarehouseComputeResourceProvider provider;
    private WarehouseManager warehouseManager;
    private SystemInfoService systemInfoService;
    private StarOSAgent starOSAgent;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeEach
    public void setUp() {
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;
        Config.warehouse_compute_node_cache_ttl_ms = 1000L;
        fakeClockMs = new AtomicLong(1_000_000L);
        provider = new MultiWarehouseComputeResourceProvider(fakeClockMs::get);
        warehouseManager = new WarehouseManager(provider, new ArrayList<>());
        warehouseManager.initDefaultWarehouse();

        systemInfoService = Mockito.mock(SystemInfoService.class);
        starOSAgent = Mockito.mock(StarOSAgent.class);
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(warehouseManager);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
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
}
