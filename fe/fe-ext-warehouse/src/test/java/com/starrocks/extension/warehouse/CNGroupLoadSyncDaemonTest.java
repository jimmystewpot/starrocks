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
import com.starrocks.common.Pair;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TGetWarehousesRequest;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TWarehouseInfo;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

public class CNGroupLoadSyncDaemonTest {
    private static final long WH_BI_ID = 1001L;
    private static final long WG_BASE_ID = 2001L;
    private static final long WG_BURST_ID = 2002L;

    private long prevSyncIntervalMs;
    private long prevStaleMs;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private GlobalStateMgr mockGsm;
    private WarehouseManager mockWarehouseMgr;

    @BeforeEach
    public void setUp() {
        prevSyncIntervalMs = Config.warehouse_cngroup_load_sync_interval_ms;
        prevStaleMs = Config.warehouse_cngroup_load_stale_ms;
        Config.warehouse_cngroup_load_sync_interval_ms = 500L;
        Config.warehouse_cngroup_load_stale_ms = 5000L;

        mockGsm = Mockito.mock(GlobalStateMgr.class);
        mockWarehouseMgr = Mockito.mock(WarehouseManager.class);
        Mockito.when(mockGsm.getWarehouseMgr()).thenReturn(mockWarehouseMgr);

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(mockGsm);
    }

    @AfterEach
    public void tearDown() {
        if (gsmStatic != null) {
            gsmStatic.close();
        }
        Config.warehouse_cngroup_load_sync_interval_ms = prevSyncIntervalMs;
        Config.warehouse_cngroup_load_stale_ms = prevStaleMs;
    }

    private static ManagedWarehouse createSingleCNGroupWarehouse(long whId, String name, long wgId) {
        return ManagedWarehouse.create(whId, name, "", whId * 10L, wgId, Map.of(), 1_700_000_000_000L);
    }

    private static ManagedWarehouse createMultiCNGroupWarehouse(long whId, String name, long baseWgId, long burstWgId) {
        ManagedWarehouse single = createSingleCNGroupWarehouse(whId, name, baseWgId);
        CNGroupMeta burst = new CNGroupMeta(
                whId * 10L + 1L, "cg_burst_1", burstWgId, true, 1_700_000_001_000L, Map.of());
        return single.withAddedCNGroup(burst, 1_700_000_001_000L);
    }

    private static TCNGroupLoadInfo buildLoadInfo(long cgId, long wgId, int running, int pending,
                                                  int concurrencyLimit, double maxMemUsedPct,
                                                  int maxCpuPermille, boolean memGateBlocked,
                                                  int aliveNodes, int allocatedSlots, int maxSlots) {
        return new TCNGroupLoadInfo()
                .setCngroup_id(cgId)
                .setWorker_group_id(wgId)
                .setRunning_queries(running)
                .setPending_queries(pending)
                .setConcurrency_limit(concurrencyLimit)
                .setMax_mem_used_pct(maxMemUsedPct)
                .setMax_cpu_used_permille(maxCpuPermille)
                .setMemory_gate_blocked(memGateBlocked)
                .setAlive_nodes(aliveNodes)
                .setAllocated_slots(allocatedSlots)
                .setMax_slots(maxSlots);
    }

    private static TGetWarehousesResponse okResponse(TWarehouseInfo... infos) {
        return new TGetWarehousesResponse()
                .setStatus(new TStatus(TStatusCode.OK))
                .setWarehouse_infos(Arrays.asList(infos));
    }

    @Test
    public void testSnapshotEmptyAndStalenessSemantics() {
        CNGroupLoadSnapshot empty = CNGroupLoadSnapshot.empty();
        assertThat(empty.getFetchedAtMs()).isEqualTo(0L);
        assertThat(empty.getLoad(WH_BI_ID, WG_BASE_ID)).isNull();
        assertThat(empty.getAgeMs(10_000L)).isEqualTo(Long.MAX_VALUE);
        assertThat(empty.isStale(10_000L, 5_000L)).isTrue();
        assertThat(empty.isStale(0L, 5_000L)).isTrue();

        // Null response is handled safely and treated as empty/stale.
        CNGroupLoadSnapshot fromNull = CNGroupLoadSnapshot.fromResponse(null, 10_000L);
        assertThat(fromNull.getFetchedAtMs()).isEqualTo(0L);
        assertThat(fromNull.getLoad(WH_BI_ID, WG_BASE_ID)).isNull();
        assertThat(fromNull.isStale(10_000L, 5_000L)).isTrue();
    }

    @Test
    public void testSnapshotFromResponseMapsLoadsImmutablyAndChecksBoundaries() {
        TCNGroupLoadInfo baseLoad = buildLoadInfo(10L, WG_BASE_ID, 8, 2, 10, 0.72, 650, false, 4, 16, 32);
        TCNGroupLoadInfo burstLoad = buildLoadInfo(11L, WG_BURST_ID, 1, 0, 10, 0.15, 120, false, 4, 2, 32);
        TCNGroupLoadInfo zeroWgLoad = buildLoadInfo(1L, 0L, 3, 0, 20, 0.30, 200, false, 2, 4, 16);
        TCNGroupLoadInfo unsetWgLoad = new TCNGroupLoadInfo().setRunning_queries(99);

        TWarehouseInfo whBi = new TWarehouseInfo()
                .setId(WH_BI_ID)
                .setWarehouse("wh_bi")
                .setCngroup_loads(Arrays.asList(baseLoad, burstLoad, null, unsetWgLoad));
        TWarehouseInfo whDefault = new TWarehouseInfo()
                .setId(0L)
                .setWarehouse("default_warehouse")
                .setCngroup_loads(Collections.singletonList(zeroWgLoad));
        TWarehouseInfo unsetIdWh = new TWarehouseInfo().setWarehouse("invalid");

        TGetWarehousesResponse response = okResponse(whBi, whDefault, null, unsetIdWh);
        CNGroupLoadSnapshot snapshot = CNGroupLoadSnapshot.fromResponse(response, 10_000L);

        // Mutate original Thrift structs after snapshot creation to prove snapshot immutability.
        baseLoad.setRunning_queries(999);
        whBi.getCngroup_loads().set(0, burstLoad);

        assertThat(snapshot.getFetchedAtMs()).isEqualTo(10_000L);
        TCNGroupLoadInfo fetchedBase = snapshot.getLoad(WH_BI_ID, WG_BASE_ID);
        assertThat(fetchedBase).isNotNull();
        assertThat(fetchedBase.getRunning_queries()).isEqualTo(8);
        assertThat(fetchedBase.getPending_queries()).isEqualTo(2);
        assertThat(fetchedBase.getMax_mem_used_pct()).isEqualTo(0.72);

        TCNGroupLoadInfo fetchedBurst = snapshot.getLoad(WH_BI_ID, WG_BURST_ID);
        assertThat(fetchedBurst).isNotNull();
        assertThat(fetchedBurst.getRunning_queries()).isEqualTo(1);
        assertThat(fetchedBurst.getAlive_nodes()).isEqualTo(4);

        // worker_group_id = 0 is valid when explicitly set.
        assertThat(snapshot.getLoad(0L, 0L)).isNotNull();
        assertThat(snapshot.getLoad(0L, 0L).getRunning_queries()).isEqualTo(3);

        // Missing keys return null.
        assertThat(snapshot.getLoad(WH_BI_ID, 9999L)).isNull();
        assertThat(snapshot.getLoad(9999L, WG_BASE_ID)).isNull();

        // Age & staleness boundary checks.
        assertThat(snapshot.getAgeMs(9_500L)).isEqualTo(0L);
        assertThat(snapshot.getAgeMs(10_000L)).isEqualTo(0L);
        assertThat(snapshot.getAgeMs(15_000L)).isEqualTo(5_000L);
        assertThat(snapshot.isStale(15_000L, 5_000L)).isFalse();
        assertThat(snapshot.isStale(15_001L, 5_000L)).isTrue();
    }

    @Test
    public void testDaemonSkipsPollingOnLeaderFE() {
        Mockito.when(mockGsm.isLeader()).thenReturn(true);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicInteger rpcCount = new AtomicInteger();
        AtomicLong clock = new AtomicLong(50_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            rpcCount.incrementAndGet();
            return okResponse();
        }, clock::get);

        daemon.runAfterCatalogReady();

        assertThat(rpcCount.get()).isEqualTo(0);
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(0L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);

        // Even as clock advances, Leader always reports sync age 0.
        clock.addAndGet(20_000L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);
    }

    @Test
    public void testDaemonSkipsPollingOnObserverWhenAllWarehousesAreSingleCNGroup() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        Warehouse defaultWh = new DefaultWarehouse(0L, "default_warehouse");
        ManagedWarehouse singleWh = createSingleCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Arrays.asList(defaultWh, singleWh));

        AtomicInteger rpcCount = new AtomicInteger();
        AtomicLong clock = new AtomicLong(10_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            rpcCount.incrementAndGet();
            return okResponse();
        }, clock::get);

        daemon.runAfterCatalogReady();

        assertThat(rpcCount.get()).isEqualTo(0);
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(0L);
    }

    @Test
    public void testDaemonPollsWithCNGroupLoadsOnlyAndPublishesImmutableSnapshot() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        List<TGetWarehousesRequest> capturedRequests = new ArrayList<>();
        AtomicLong clock = new AtomicLong(100_000L);
        TCNGroupLoadInfo baseLoad = buildLoadInfo(10L, WG_BASE_ID, 12, 3, 12, 0.85, 810, true, 4, 32, 32);
        TCNGroupLoadInfo burstLoad = buildLoadInfo(11L, WG_BURST_ID, 0, 0, 12, 0.10, 50, false, 4, 0, 32);

        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            capturedRequests.add(req);
            TWarehouseInfo whInfo = new TWarehouseInfo()
                    .setId(WH_BI_ID)
                    .setWarehouse("wh_bi")
                    .setCngroup_loads(Arrays.asList(baseLoad, burstLoad));
            return okResponse(whInfo);
        }, clock::get);

        // Verify interval updates dynamically from Config with 100ms floor.
        Config.warehouse_cngroup_load_sync_interval_ms = 250L;
        daemon.runAfterCatalogReady();
        assertThat(daemon.getInterval()).isEqualTo(250L);

        Config.warehouse_cngroup_load_sync_interval_ms = 10L;
        daemon.runAfterCatalogReady();
        assertThat(daemon.getInterval()).isEqualTo(100L);

        assertThat(capturedRequests).hasSize(2);
        for (TGetWarehousesRequest req : capturedRequests) {
            assertThat(req.isSetCngroup_loads_only()).isTrue();
            assertThat(req.isCngroup_loads_only()).isTrue();
        }

        CNGroupLoadSnapshot snapshot = daemon.getLatestSnapshot();
        assertThat(snapshot.getFetchedAtMs()).isEqualTo(100_000L);
        assertThat(snapshot.isStale(100_000L, Config.warehouse_cngroup_load_stale_ms)).isFalse();
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);

        TCNGroupLoadInfo observedBase = snapshot.getLoad(WH_BI_ID, WG_BASE_ID);
        assertThat(observedBase).isNotNull();
        assertThat(observedBase.getRunning_queries()).isEqualTo(12);
        assertThat(observedBase.getPending_queries()).isEqualTo(3);
        assertThat(observedBase.isMemory_gate_blocked()).isTrue();

        TCNGroupLoadInfo observedBurst = snapshot.getLoad(WH_BI_ID, WG_BURST_ID);
        assertThat(observedBurst).isNotNull();
        assertThat(observedBurst.getRunning_queries()).isEqualTo(0);
        assertThat(observedBurst.getMax_slots()).isEqualTo(32);
    }

    @Test
    public void testDaemonRetainsSnapshotAndAgesIntoStalenessOnRpcFailureAndNonOkStatus() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicLong clock = new AtomicLong(200_000L);
        AtomicReference<CNGroupLoadSyncDaemon.LeaderWarehouseFetcher> delegate = new AtomicReference<>();
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> delegate.get().fetch(req), clock::get);

        // Initial successful sync at t = 200_000.
        delegate.set(req -> okResponse(new TWarehouseInfo()
                .setId(WH_BI_ID)
                .setWarehouse("wh_bi")
                .setCngroup_loads(Collections.singletonList(
                        buildLoadInfo(10L, WG_BASE_ID, 5, 1, 10, 0.50, 400, false, 2, 8, 16)))));
        daemon.runAfterCatalogReady();

        CNGroupLoadSnapshot initial = daemon.getLatestSnapshot();
        assertThat(initial.getFetchedAtMs()).isEqualTo(200_000L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);
        assertThat(initial.isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isFalse();

        // Leader RPC throws timeout exception at t = 202_000 -> keep previous snapshot, age advances.
        clock.set(202_000L);
        delegate.set(req -> {
            throw new TException("connection timed out");
        });
        daemon.runAfterCatalogReady();

        assertThat(daemon.getLatestSnapshot()).isSameAs(initial);
        long age1 = daemon.getSyncAgeMs();
        assertThat(age1).isEqualTo(2_000L);
        assertThat(daemon.getLatestSnapshot().isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isFalse();

        // Leader returns non-OK status at t = 205_500 -> still keeps previous snapshot, now stale (> 5000ms).
        clock.set(205_500L);
        delegate.set(req -> new TGetWarehousesResponse().setStatus(new TStatus(TStatusCode.INTERNAL_ERROR)));
        daemon.runAfterCatalogReady();

        assertThat(daemon.getLatestSnapshot()).isSameAs(initial);
        long age2 = daemon.getSyncAgeMs();
        assertThat(age2).isGreaterThan(age1).isEqualTo(5_500L);
        assertThat(daemon.getLatestSnapshot().isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isTrue();

        // Leader returns null response at t = 208_000 -> age keeps rising monotonically.
        clock.set(208_000L);
        delegate.set(req -> null);
        daemon.runAfterCatalogReady();

        assertThat(daemon.getLatestSnapshot()).isSameAs(initial);
        long age3 = daemon.getSyncAgeMs();
        assertThat(age3).isGreaterThan(age2).isEqualTo(8_000L);

        // Leader recovers at t = 210_000 -> new snapshot published, age resets to 0, fresh again.
        clock.set(210_000L);
        delegate.set(req -> okResponse(new TWarehouseInfo()
                .setId(WH_BI_ID)
                .setWarehouse("wh_bi")
                .setCngroup_loads(Collections.singletonList(
                        buildLoadInfo(10L, WG_BASE_ID, 2, 0, 10, 0.20, 150, false, 2, 4, 16)))));
        daemon.runAfterCatalogReady();

        CNGroupLoadSnapshot recovered = daemon.getLatestSnapshot();
        assertThat(recovered).isNotSameAs(initial);
        assertThat(recovered.getFetchedAtMs()).isEqualTo(210_000L);
        assertThat(recovered.getLoad(WH_BI_ID, WG_BASE_ID).getRunning_queries()).isEqualTo(2);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);
        assertThat(recovered.isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isFalse();
    }

    @Test
    public void testObserverNeverFetchedSyncAgeIsCleanlyBoundedAndMonotonic() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicLong clock = new AtomicLong(500_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            throw new TException("leader unreachable");
        }, clock::get);

        assertThat(daemon.getLatestSnapshot().isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isTrue();
        long initialAge = daemon.getSyncAgeMs();
        assertThat(initialAge).isGreaterThanOrEqualTo(0L).isLessThan(Long.MAX_VALUE);

        clock.set(503_000L);
        daemon.runAfterCatalogReady();
        long ageAfter3s = daemon.getSyncAgeMs();
        assertThat(ageAfter3s).isEqualTo(3_000L);

        clock.set(507_000L);
        daemon.runAfterCatalogReady();
        long ageAfter7s = daemon.getSyncAgeMs();
        assertThat(ageAfter7s).isGreaterThan(ageAfter3s).isEqualTo(7_000L);
        assertThat(daemon.getLatestSnapshot().isStale(clock.get(), Config.warehouse_cngroup_load_stale_ms)).isTrue();
    }

    @Test
    public void testMixedVersionLeaderWithoutCNGroupLoadsAndTransitionBackToSingleCNGroup() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicInteger rpcCount = new AtomicInteger();
        AtomicLong clock = new AtomicLong(600_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            rpcCount.incrementAndGet();
            // Simulate an older Leader that responds OK but omits optional cngroup_loads.
            return okResponse(new TWarehouseInfo().setId(WH_BI_ID).setWarehouse("wh_bi"));
        }, clock::get);

        daemon.runAfterCatalogReady();
        assertThat(rpcCount.get()).isEqualTo(1);
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(600_000L);
        assertThat(daemon.getLatestSnapshot().isEmpty()).isTrue();
        assertThat(daemon.getLatestSnapshot().getLoad(WH_BI_ID, WG_BASE_ID)).isNull();

        // Transition warehouse back to single CNGroup -> daemon stops polling and clears cached snapshot.
        ManagedWarehouse single = createSingleCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(single));
        clock.set(610_000L);
        daemon.runAfterCatalogReady();

        assertThat(rpcCount.get()).isEqualTo(1);
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(0L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);
    }

    @Test
    public void testDefaultProductionFetcherUsesFrontendPoolAndHandlesMissingLeaderAddr() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        NodeMgr mockNodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(mockGsm.getNodeMgr()).thenReturn(mockNodeMgr);

        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon();

        // Missing leader address should be caught cleanly without throwing.
        Mockito.when(mockNodeMgr.getLeaderIpAndRpcPort()).thenReturn(new Pair<>("", 0));
        daemon.runAfterCatalogReady();
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(0L);

        // Valid leader address should invoke ThriftRPCRequestExecutor.call with frontendPool.
        Mockito.when(mockNodeMgr.getLeaderIpAndRpcPort()).thenReturn(new Pair<>("10.0.0.10", 9020));
        TGetWarehousesResponse response = okResponse(new TWarehouseInfo()
                .setId(WH_BI_ID)
                .setWarehouse("wh_bi")
                .setCngroup_loads(Collections.singletonList(
                        buildLoadInfo(10L, WG_BASE_ID, 4, 0, 16, 0.40, 300, false, 2, 8, 16))));

        try (MockedStatic<ThriftRPCRequestExecutor> rpcStatic = Mockito.mockStatic(ThriftRPCRequestExecutor.class)) {
            ArgumentCaptor<TNetworkAddress> addrCaptor = ArgumentCaptor.forClass(TNetworkAddress.class);
            rpcStatic.when(() -> ThriftRPCRequestExecutor.call(
                            Mockito.eq(ThriftConnectionPool.frontendPool),
                            addrCaptor.capture(),
                            Mockito.any()))
                    .thenReturn(response);

            daemon.runAfterCatalogReady();

            assertThat(addrCaptor.getValue()).isEqualTo(new TNetworkAddress("10.0.0.10", 9020));
            assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isGreaterThan(0L);
            TCNGroupLoadInfo load = daemon.getLatestSnapshot().getLoad(WH_BI_ID, WG_BASE_ID);
            assertThat(load).isNotNull();
            assertThat(load.getRunning_queries()).isEqualTo(4);
        }
    }

    @Test
    public void testSlowLeaderRpcTimestampsSnapshotAtFetchStart() {
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicLong clock = new AtomicLong(700_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> {
            // Simulate a 3-second RPC latency while the Leader prepares/sends the response.
            clock.addAndGet(3_000L);
            return okResponse(new TWarehouseInfo()
                    .setId(WH_BI_ID)
                    .setWarehouse("wh_bi")
                    .setCngroup_loads(Collections.singletonList(
                            buildLoadInfo(10L, WG_BASE_ID, 6, 1, 10, 0.60, 500, false, 2, 8, 16))));
        }, clock::get);

        daemon.runAfterCatalogReady();

        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(700_000L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(3_000L);
    }

    @Test
    public void testLeaderStepDownToFollowerResetsUnfetchedAgeAndClearsStaleSnapshot() {
        ManagedWarehouse multi = createMultiCNGroupWarehouse(WH_BI_ID, "wh_bi", WG_BASE_ID, WG_BURST_ID);
        Mockito.when(mockWarehouseMgr.getAllWarehouses()).thenReturn(Collections.singletonList(multi));

        AtomicLong clock = new AtomicLong(800_000L);
        CNGroupLoadSyncDaemon daemon = new CNGroupLoadSyncDaemon(req -> okResponse(new TWarehouseInfo()
                .setId(WH_BI_ID)
                .setWarehouse("wh_bi")
                .setCngroup_loads(Collections.singletonList(
                        buildLoadInfo(10L, WG_BASE_ID, 3, 0, 10, 0.30, 200, false, 2, 4, 16)))), clock::get);

        // Start as Follower and fetch a snapshot at t = 800_000.
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        daemon.runAfterCatalogReady();
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(800_000L);

        // Promote to Leader and run as Leader for 60s.
        Mockito.when(mockGsm.isLeader()).thenReturn(true);
        clock.set(860_000L);
        daemon.runAfterCatalogReady();
        assertThat(daemon.getLatestSnapshot().getFetchedAtMs()).isEqualTo(0L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);

        // Step down to Follower: sync age should start cleanly at 0ms rather than 60_000ms.
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(0L);
        clock.set(860_200L);
        assertThat(daemon.getSyncAgeMs()).isEqualTo(200L);
    }
}
