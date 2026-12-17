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

package com.starrocks.qe.scheduler.slot;

import com.google.common.collect.ImmutableList;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.QueryQueueManager;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TQueryOptions;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CNGroupSlotSeamsTest {
    private static final long GB = 1024L * 1024 * 1024;
    private static final long WH_ID = 1001L;
    private static final long WG_BASE = 2001L;
    private static final long WG_BURST = 2002L;
    private static final long WG_EMPTY = 2003L;

    private double prevMemUsedPctLimit;
    private boolean prevEnableQueryQueueV2;
    private int prevQueryQueueV2ConcurrencyLevel;
    private String prevQueryQueueV2ScheduleStrategy;
    private int prevQueryQueueConcurrencyLimit;

    @BeforeAll
    public static void beforeClass() {
        MetricRepo.init();
    }

    @BeforeEach
    public void before() {
        prevMemUsedPctLimit = GlobalVariable.getQueryQueueMemUsedPctLimit();
        prevEnableQueryQueueV2 = Config.enable_query_queue_v2;
        prevQueryQueueV2ConcurrencyLevel = Config.query_queue_v2_concurrency_level;
        prevQueryQueueV2ScheduleStrategy = Config.query_queue_v2_schedule_strategy;
        prevQueryQueueConcurrencyLimit = GlobalVariable.getQueryQueueConcurrencyLimit();
    }

    @AfterEach
    public void after() {
        GlobalVariable.setQueryQueueMemUsedPctLimit(prevMemUsedPctLimit);
        Config.enable_query_queue_v2 = prevEnableQueryQueueV2;
        Config.query_queue_v2_concurrency_level = prevQueryQueueV2ConcurrencyLevel;
        Config.query_queue_v2_schedule_strategy = prevQueryQueueV2ScheduleStrategy;
        GlobalVariable.setQueryQueueConcurrencyLimit(prevQueryQueueConcurrencyLimit);
        BackendResourceStat.getInstance().reset();
    }

    private static ComputeNode reportedNode(long id, int cores, long memUsedBytes, long memLimitBytes) {
        ComputeNode node = new ComputeNode(id, "127.0.0.1", 9050 + (int) id);
        node.setAlive(true);
        node.setCpuCores(cores);
        node.setMemLimitBytes(memLimitBytes);
        node.updateResourceUsage(0, memUsedBytes, 0);
        return node;
    }

    private static ComputeResource stubComputeResource(long warehouseId, long workerGroupId) {
        return stubComputeResource(warehouseId, workerGroupId, false);
    }

    private static ComputeResource stubComputeResource(long warehouseId, long workerGroupId, boolean statementScoped) {
        return new ComputeResource() {
            @Override
            public long getWarehouseId() {
                return warehouseId;
            }

            @Override
            public long getWorkerGroupId() {
                return workerGroupId;
            }

            @Override
            public boolean isStatementScoped() {
                return statementScoped;
            }
        };
    }

    private static LogicalSlot generateSlot(long warehouseId, long workerGroupId, int numSlots) {
        LogicalSlot slot = new LogicalSlot(UUIDUtil.genTUniqueId(), "fe1", warehouseId,
                LogicalSlot.ABSENT_GROUP_ID, numSlots, 0, 0, 0, 0, 0);
        slot.setWorkerGroupId(workerGroupId);
        return slot;
    }

    @Test
    public void testMemoryAdmissionGateIsolatesCNGroupsInSameWarehouse() {
        ComputeNode baseNode = reportedNode(11L, 16, 95 * GB, 100 * GB);
        ComputeNode burstNode = reportedNode(12L, 16, 10 * GB, 100 * GB);

        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, WG_BASE)).thenReturn(stubComputeResource(WH_ID, WG_BASE));
        when(provider.ofComputeResource(WH_ID, WG_BURST)).thenReturn(stubComputeResource(WH_ID, WG_BURST));

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedNothingMode() {
                return false;
            }

            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                if (computeResource.getWarehouseId() == WH_ID && computeResource.getWorkerGroupId() == WG_BASE) {
                    return List.of(11L);
                }
                if (computeResource.getWarehouseId() == WH_ID && computeResource.getWorkerGroupId() == WG_BURST) {
                    return List.of(12L);
                }
                return List.of();
            }
        };
        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                if (nodeId == 11L) {
                    return baseNode;
                }
                if (nodeId == 12L) {
                    return burstNode;
                }
                return null;
            }
        };

        GlobalVariable.setQueryQueueMemUsedPctLimit(0.8);
        SlotManager slotManager = new SlotManager(new ResourceUsageMonitor());

        MemoryAdmissionGate.Status baseStatus = MemoryAdmissionGate.evaluate(WH_ID, WG_BASE, slotManager);
        MemoryAdmissionGate.Status burstStatus = MemoryAdmissionGate.evaluate(WH_ID, WG_BURST, slotManager);

        assertThat(baseStatus.isBlocked()).isTrue();
        assertThat(baseStatus.getHottestNodeId()).isEqualTo(11L);
        assertThat(baseStatus.getMaxMemUsedPct()).isEqualTo(0.95);

        assertThat(burstStatus.isBlocked()).isFalse();
        assertThat(burstStatus.getState()).isEqualTo(MemoryAdmissionGate.State.ALLOW);
        assertThat(burstStatus.getHottestNodeId()).isEqualTo(12L);
        assertThat(burstStatus.getMaxMemUsedPct()).isEqualTo(0.10);

        assertThat(MemoryAdmissionGate.getMaxNodeMemUsedPct(WH_ID, WG_BASE)).isEqualTo(0.95);
        assertThat(MemoryAdmissionGate.getMaxNodeMemUsedPct(WH_ID, WG_BURST)).isEqualTo(0.10);

        // Verify per-CNGroup memory limit override via BaseSlotManager.getQueryQueueMemUsedPctLimit(wh, wg).
        SlotManager perGroupLimitManager = new SlotManager(new ResourceUsageMonitor()) {
            @Override
            public double getQueryQueueMemUsedPctLimit(long warehouseId, long workerGroupId) {
                if (workerGroupId == WG_BASE) {
                    return 0.98;
                }
                if (workerGroupId == WG_BURST) {
                    return 0.05;
                }
                return super.getQueryQueueMemUsedPctLimit(warehouseId, workerGroupId);
            }
        };
        assertThat(MemoryAdmissionGate.evaluate(WH_ID, WG_BASE, perGroupLimitManager).isBlocked()).isFalse();
        assertThat(MemoryAdmissionGate.evaluate(WH_ID, WG_BURST, perGroupLimitManager).isBlocked()).isTrue();
    }

    @Test
    public void testBaseSlotManagerMemoryGateHoldIsolation() {
        ComputeNode baseNode = reportedNode(21L, 16, 95 * GB, 100 * GB);
        ComputeNode burstNode = reportedNode(22L, 16, 95 * GB, 100 * GB);

        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, WG_BASE)).thenReturn(stubComputeResource(WH_ID, WG_BASE));
        when(provider.ofComputeResource(WH_ID, WG_BURST)).thenReturn(stubComputeResource(WH_ID, WG_BURST));

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedNothingMode() {
                return false;
            }

            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                if (computeResource.getWarehouseId() == WH_ID && computeResource.getWorkerGroupId() == WG_BASE) {
                    return List.of(21L);
                }
                if (computeResource.getWarehouseId() == WH_ID && computeResource.getWorkerGroupId() == WG_BURST) {
                    return List.of(22L);
                }
                return List.of();
            }
        };
        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                if (nodeId == 21L) {
                    return baseNode;
                }
                if (nodeId == 22L) {
                    return burstNode;
                }
                return null;
            }
        };

        GlobalVariable.setQueryQueueMemUsedPctLimit(0.8);
        SlotManager slotManager = new SlotManager(new ResourceUsageMonitor());
        assertThat(slotManager.getCNGroupLoadInfos(WH_ID)).isEmpty();

        // Both wgBase and wgBurst are held at 95%.
        slotManager.onQueryHeldByMemoryGate(WH_ID, WG_BASE);
        slotManager.onQueryHeldByMemoryGate(WH_ID, WG_BURST);

        // Both still at 95%: onResourceUsageUpdated does not wake admission.
        int reqBefore = slotManager.requests.size();
        slotManager.onResourceUsageUpdated();
        assertThat(slotManager.requests).hasSize(reqBefore);

        // wgBurst drops to 20% while wgBase stays at 95%: wakes admission and removes wgBurst only.
        burstNode.updateResourceUsage(0, 20 * GB, 0);
        slotManager.onResourceUsageUpdated();
        assertThat(slotManager.requests).hasSize(reqBefore + 1);

        // Another report while wgBase is still 95% does NOT wake admission (wgBurst was removed).
        slotManager.onResourceUsageUpdated();
        assertThat(slotManager.requests).hasSize(reqBefore + 1);

        // Re-hold wgBurst and clear wgBurst explicitly: must NOT clear wgBase's hold.
        slotManager.onQueryHeldByMemoryGate(WH_ID, WG_BURST);
        slotManager.clearHeldByMemoryGate(WH_ID, WG_BURST);

        // Now wgBase drops to 20%: wakes admission, proving wgBase remained held.
        baseNode.updateResourceUsage(0, 20 * GB, 0);
        slotManager.onResourceUsageUpdated();
        assertThat(slotManager.requests).hasSize(reqBefore + 2);

        // Verify clearHeldByMemoryGateForWarehouse clears all worker groups of WH_ID only.
        baseNode.updateResourceUsage(0, 95 * GB, 0);
        burstNode.updateResourceUsage(0, 95 * GB, 0);
        slotManager.onQueryHeldByMemoryGate(WH_ID, WG_BASE);
        slotManager.onQueryHeldByMemoryGate(WH_ID, WG_BURST);
        slotManager.clearHeldByMemoryGateForWarehouse(WH_ID);
        baseNode.updateResourceUsage(0, 10 * GB, 0);
        burstNode.updateResourceUsage(0, 10 * GB, 0);
        slotManager.onResourceUsageUpdated();
        assertThat(slotManager.requests).hasSize(reqBefore + 2);
    }

    @Test
    public void testSlotSelectionStrategyV2DualLimitDelegateAndCategoryGaugeGuard() {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();
        GlobalVariable.setQueryQueueConcurrencyLimit(-1);
        GlobalVariable.setQueryQueueMemUsedPctLimit(0);
        BackendResourceStat.getInstance().setNumCoresOfBe(WarehouseManager.DEFAULT_WAREHOUSE_ID, 1, 16);

        AtomicInteger dynamicCap = new AtomicInteger(1);
        List<String> calls = new ArrayList<>();
        SlotManager customSlotManager = new SlotManager(new ResourceUsageMonitor()) {
            @Override
            public boolean isQueryConcurrencyLimitAvailable(long warehouseId, long workerGroupId,
                                                            BaseSlotTracker slotTracker,
                                                            int numSelectedQueriesInBatch) {
                calls.add(warehouseId + ":" + workerGroupId + ":" + slotTracker.getCurrentCurrency()
                        + ":" + numSelectedQueriesInBatch);
                return slotTracker.getCurrentCurrency() + numSelectedQueriesInBatch < dynamicCap.get();
            }
        };

        // Set sentinel values on the singleton category gauges before creating strategy with wg >= 0
        // on DEFAULT_WAREHOUSE_ID.
        MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_WEIGHT.getMetric("0").setValue(99999);
        MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_SLOT_MIN_SLOTS.getMetric("0").setValue(88888);
        long stateBefore = MetricRepo.COUNTER_QUERY_QUEUE_CATEGORY_SLOT_STATE.getMetric("0").getValue();

        SlotSelectionStrategyV2 strategy =
                new SlotSelectionStrategyV2(customSlotManager, WarehouseManager.DEFAULT_WAREHOUSE_ID, WG_BURST);
        SlotTracker tracker = new SlotTracker(customSlotManager, ImmutableList.of(strategy));

        LogicalSlot s1 = generateSlot(WarehouseManager.DEFAULT_WAREHOUSE_ID, WG_BURST, 2);
        LogicalSlot s2 = generateSlot(WarehouseManager.DEFAULT_WAREHOUSE_ID, WG_BURST, 2);
        LogicalSlot s3 = generateSlot(WarehouseManager.DEFAULT_WAREHOUSE_ID, WG_BURST, 2);
        tracker.requireSlot(s1);
        tracker.requireSlot(s2);
        tracker.requireSlot(s3);

        // Category gauges must remain untouched when workerGroupId >= 0 even on DEFAULT_WAREHOUSE_ID.
        assertThat(MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_WEIGHT.getMetric("0").getValue()).isEqualTo(99999);
        assertThat(MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_SLOT_MIN_SLOTS.getMetric("0").getValue()).isEqualTo(88888);

        // With dynamicCap == 1, only s1 is picked; s2 and s3 remain queued (not polled/lost).
        List<LogicalSlot> round1 = strategy.peakSlotsToAllocate(tracker);
        assertThat(round1).containsExactly(s1);
        assertThat(calls).containsExactly(
                WarehouseManager.DEFAULT_WAREHOUSE_ID + ":" + WG_BURST + ":0:0",
                WarehouseManager.DEFAULT_WAREHOUSE_ID + ":" + WG_BURST + ":0:1");
        tracker.allocateSlot(s1);

        // State counter stays untouched when workerGroupId >= 0.
        assertThat(MetricRepo.COUNTER_QUERY_QUEUE_CATEGORY_SLOT_STATE.getMetric("0").getValue())
                .isEqualTo(stateBefore);

        // Raise cap to 3: the two previously rejected slots must still be queued and now admitted.
        dynamicCap.set(3);
        List<LogicalSlot> round2 = strategy.peakSlotsToAllocate(tracker);
        assertThat(round2).containsExactlyInAnyOrder(s2, s3);
    }

    @Test
    public void testSlotSelectionStrategyV2MemoryGateUsesWorkerGroupScope() {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();
        GlobalVariable.setQueryQueueConcurrencyLimit(-1);
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.8);
        BackendResourceStat.getInstance().setNumCoresOfBe(WH_ID, 1, 16);

        ComputeNode burstNode = reportedNode(31L, 16, 95 * GB, 100 * GB);
        ComputeResource burstCr = stubComputeResource(WH_ID, WG_BURST);
        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, WG_BURST)).thenReturn(burstCr);
        when(provider.getAliveComputeNodes(burstCr)).thenReturn(List.of(burstNode));

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedNothingMode() {
                return false;
            }

            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                return computeResource.getWorkerGroupId() == WG_BURST ? List.of(31L) : List.of();
            }
        };
        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return nodeId == 31L ? burstNode : null;
            }
        };

        List<String> heldCalls = new ArrayList<>();
        List<String> clearedCalls = new ArrayList<>();
        SlotManager trackingManager = new SlotManager(new ResourceUsageMonitor()) {
            @Override
            public void onQueryHeldByMemoryGate(long warehouseId, long workerGroupId) {
                heldCalls.add(warehouseId + ":" + workerGroupId);
                super.onQueryHeldByMemoryGate(warehouseId, workerGroupId);
            }

            @Override
            public void clearHeldByMemoryGate(long warehouseId, long workerGroupId) {
                clearedCalls.add(warehouseId + ":" + workerGroupId);
                super.clearHeldByMemoryGate(warehouseId, workerGroupId);
            }
        };

        SlotSelectionStrategyV2 strategy = new SlotSelectionStrategyV2(trackingManager, WH_ID, WG_BURST);
        SlotTracker tracker = new SlotTracker(trackingManager, ImmutableList.of(strategy));

        // First slot admitted while idle; second slot blocked by 95% memory gate -> records (WH_ID, WG_BURST).
        LogicalSlot running = generateSlot(WH_ID, WG_BURST, 2);
        LogicalSlot waiting = generateSlot(WH_ID, WG_BURST, 2);
        tracker.requireSlot(running);
        List<LogicalSlot> admitted = strategy.peakSlotsToAllocate(tracker);
        assertThat(admitted).containsExactly(running);
        tracker.allocateSlot(running);

        tracker.requireSlot(waiting);
        assertThat(strategy.peakSlotsToAllocate(tracker)).isEmpty();
        assertThat(heldCalls).contains(WH_ID + ":" + WG_BURST);

        // Cancelling the waiting slot drains the queue -> clears (WH_ID, WG_BURST).
        clearedCalls.clear();
        tracker.releaseSlot(waiting.getSlotId());
        assertThat(clearedCalls).contains(WH_ID + ":" + WG_BURST);
    }

    @Test
    public void testQueryQueueOptionsSizesAgainstTargetCNGroupWorkers() {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();

        // Whole warehouse has K * N = 3 * 2 = 6 workers in BackendResourceStat.
        for (long nodeId = 1; nodeId <= 6; nodeId++) {
            BackendResourceStat.getInstance().setNumCoresOfBe(WH_ID, nodeId, 16);
            BackendResourceStat.getInstance().setMemLimitBytesOfBe(WH_ID, nodeId, 64 * GB);
        }

        // Target CNGroup wgBurst has N = 2 alive workers of 16 cores, 64 GB each.
        List<ComputeNode> burstNodes = List.of(
                reportedNode(101L, 16, 10 * GB, 64 * GB),
                reportedNode(102L, 16, 10 * GB, 64 * GB));

        ComputeResource burstCr = stubComputeResource(WH_ID, WG_BURST);
        ComputeResource emptyCr = stubComputeResource(WH_ID, WG_EMPTY);
        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, WG_BURST)).thenReturn(burstCr);
        when(provider.ofComputeResource(WH_ID, WG_EMPTY)).thenReturn(emptyCr);
        when(provider.getAliveComputeNodes(burstCr)).thenReturn(burstNodes);
        when(provider.getAliveComputeNodes(emptyCr)).thenReturn(Collections.emptyList());

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public boolean hasMultipleCNGroups(long warehouseId) {
                return warehouseId == WH_ID;
            }
        };

        // Per-CNGroup sizing: 2 workers, 32 total slots (not 6 workers / 96 slots).
        QueryQueueOptions cnGroupOpts = QueryQueueOptions.createFromEnv(WH_ID, WG_BURST);
        assertThat(cnGroupOpts.isEnableQueryQueueV2()).isTrue();
        assertThat(cnGroupOpts.v2().getNumWorkers()).isEqualTo(2);
        assertThat(cnGroupOpts.v2().getTotalSlots()).isEqualTo(32);

        // Warehouse-level (absent workerGroupId) falls back to BackendResourceStat: 6 workers, 96 total slots.
        QueryQueueOptions whOpts = QueryQueueOptions.createFromEnv(WH_ID);
        assertThat(whOpts.v2().getNumWorkers()).isEqualTo(6);
        assertThat(whOpts.v2().getTotalSlots()).isEqualTo(96);

        // Empty CNGroup falls back to BackendResourceStat so SlotSelectionStrategyV2 invariants hold.
        QueryQueueOptions emptyOpts = QueryQueueOptions.createFromEnv(WH_ID, WG_EMPTY);
        assertThat(emptyOpts.v2().getNumWorkers()).isEqualTo(6);
        assertThat(emptyOpts.v2().getTotalSlots()).isEqualTo(96);

        // createFromEnvAndQuery(coord) forwards coord.getJobSpec().getComputeResource().getWorkerGroupId().
        DefaultCoordinator coord = mock(DefaultCoordinator.class);
        JobSpec jobSpec = mock(JobSpec.class);
        when(coord.getJobSpec()).thenReturn(jobSpec);
        when(coord.getCurrentWarehouseId()).thenReturn(WH_ID);
        when(jobSpec.isEnableQueue()).thenReturn(true);
        when(jobSpec.isNeedQueued()).thenReturn(true);
        when(jobSpec.getComputeResource()).thenReturn(burstCr);

        QueryQueueOptions queryOpts = QueryQueueOptions.createFromEnvAndQuery(coord);
        assertThat(queryOpts.isEnableQueryQueueV2()).isTrue();
        assertThat(queryOpts.v2().getNumWorkers()).isEqualTo(2);
        assertThat(queryOpts.v2().getTotalSlots()).isEqualTo(32);

        // Null ComputeResource falls back to ABSENT_WORKER_GROUP_ID (whole-warehouse BackendResourceStat).
        when(jobSpec.getComputeResource()).thenReturn(null);
        QueryQueueOptions fallbackOpts = QueryQueueOptions.createFromEnvAndQuery(coord);
        assertThat(fallbackOpts.v2().getNumWorkers()).isEqualTo(6);
        assertThat(fallbackOpts.v2().getTotalSlots()).isEqualTo(96);
    }

    @Test
    public void testQueryQueueManagerSetsWorkerGroupIdAndReleasesInFlight() throws Exception {
        Config.enable_query_queue_v2 = false;
        GlobalVariable.setQueryQueuePendingTimeoutSecond(60);

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        Warehouse testWarehouse = new DefaultWarehouse(WH_ID, "wh_test");
        Map<ConnectContext, AtomicInteger> releaseCounts = new HashMap<>();
        new MockUp<WarehouseManager>() {
            @Mock
            public Warehouse getWarehouse(long warehouseId) {
                return warehouseId == WH_ID ? testWarehouse : new DefaultWarehouse(warehouseId, "wh_" + warehouseId);
            }

            @Mock
            public Warehouse getWarehouse(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : new DefaultWarehouse(0L, warehouseName);
            }

            @Mock
            public Warehouse getWarehouseAllowNull(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : null;
            }

            @Mock
            public boolean hasMultipleCNGroups(long warehouseId) {
                return warehouseId == WH_ID;
            }

            @Mock
            public void releaseInFlightComputeResource(ConnectContext ctx) {
                releaseCounts.computeIfAbsent(ctx, k -> new AtomicInteger()).incrementAndGet();
            }
        };
        Frontend fe = new Frontend(0, com.starrocks.ha.FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010);
        new MockUp<NodeMgr>() {
            @Mock
            public Pair<String, Integer> getSelfIpAndRpcPort() {
                return Pair.create("127.0.0.1", 9020);
            }

            @Mock
            public Frontend getFeByHost(String host) {
                return fe;
            }
        };

        // Case 1: LocalSlotProvider fast path
        {
            ConnectContext ctx = new ConnectContext();
            ctx.setStartTime();
            ctx.setCurrentWarehouseId(WH_ID);

            LocalSlotProvider localProvider = mock(LocalSlotProvider.class);
            DefaultCoordinator coord = mockCoordinator(localProvider, stubComputeResource(WH_ID, WG_BURST));

            QueryQueueManager.getInstance().maybeWait(ctx, coord);

            ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
            verify(coord).setSlot(slotCaptor.capture());
            assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(WG_BURST);
            verify(localProvider).requireSlot(slotCaptor.getValue());
            assertThat(releaseCounts.getOrDefault(ctx, new AtomicInteger()).get()).isEqualTo(1);
        }

        // Case 2: GlobalSlotProvider admission path
        {
            ConnectContext ctx = new ConnectContext();
            ctx.setStartTime();
            ctx.setCurrentWarehouseId(WH_ID);

            SlotProvider globalProvider = mock(SlotProvider.class);
            when(globalProvider.requireSlot(any(LogicalSlot.class)))
                    .thenAnswer(inv -> CompletableFuture.completedFuture(inv.getArgument(0)));
            DefaultCoordinator coord = mockCoordinator(globalProvider, stubComputeResource(WH_ID, WG_BASE));

            QueryQueueManager.getInstance().maybeWait(ctx, coord);

            ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
            verify(coord).setSlot(slotCaptor.capture());
            assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(WG_BASE);
            verify(coord, times(1)).markSlotAdmitted();
            assertThat(releaseCounts.getOrDefault(ctx, new AtomicInteger()).get()).isEqualTo(1);
        }

        // Case 3: borrowParentSlot early return at top of maybeWait
        {
            ConnectContext parentCtx = new ConnectContext();
            parentCtx.setStartTime();
            StmtExecutor parentExec = mock(StmtExecutor.class);
            DefaultCoordinator parentCoord = mock(DefaultCoordinator.class);
            when(parentExec.getCoordinator()).thenReturn(parentCoord);
            when(parentExec.getExecTimeout()).thenReturn(300);
            parentCtx.setExecutor(parentExec);

            ConnectContext childCtx = new ConnectContext();
            childCtx.setParentConnectContext(parentCtx);
            childCtx.setMetadataContext(true);
            childCtx.setStartTime();

            DefaultCoordinator childCoord = mock(DefaultCoordinator.class);
            when(childCoord.getQueryId()).thenReturn(UUIDUtil.genTUniqueId());
            when(childCoord.borrowQueueSlot(parentCoord)).thenReturn(true);

            QueryQueueManager.getInstance().maybeWait(childCtx, childCoord);
            assertThat(releaseCounts.getOrDefault(childCtx, new AtomicInteger()).get()).isEqualTo(1);
        }

        // Case 4: borrowParentSlot early return inside awaitSlot
        {
            ConnectContext parentCtx = new ConnectContext();
            parentCtx.setStartTime();
            StmtExecutor parentExec = mock(StmtExecutor.class);
            DefaultCoordinator parentCoord = mock(DefaultCoordinator.class);
            when(parentExec.getCoordinator()).thenReturn(parentCoord);
            when(parentExec.getExecTimeout()).thenReturn(300);
            parentCtx.setExecutor(parentExec);

            ConnectContext childCtx = new ConnectContext();
            childCtx.setParentConnectContext(parentCtx);
            childCtx.setMetadataContext(true);
            childCtx.setStartTime();
            childCtx.setCurrentWarehouseId(WH_ID);

            SlotProvider pendingProvider = mock(SlotProvider.class);
            Future<LogicalSlot> incompleteFuture = new CompletableFuture<>();
            when(pendingProvider.requireSlot(any(LogicalSlot.class))).thenReturn(incompleteFuture);

            DefaultCoordinator childCoord = mockCoordinator(pendingProvider, stubComputeResource(WH_ID, WG_BURST));
            // First borrowQueueSlot (at top of maybeWait) returns false; second (inside awaitSlot) returns true.
            when(childCoord.borrowQueueSlot(parentCoord)).thenReturn(false, true);

            QueryQueueManager.getInstance().maybeWait(childCtx, childCoord);
            assertThat(releaseCounts.getOrDefault(childCtx, new AtomicInteger()).get()).isEqualTo(1);
        }

        // Case 5: Null ComputeResource leaves slot.workerGroupId as ABSENT_WORKER_GROUP_ID
        {
            ConnectContext ctx = new ConnectContext();
            ctx.setStartTime();
            ctx.setCurrentWarehouseId(WH_ID);

            LocalSlotProvider localProvider = mock(LocalSlotProvider.class);
            DefaultCoordinator coord = mockCoordinator(localProvider, null);

            QueryQueueManager.getInstance().maybeWait(ctx, coord);

            ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
            verify(coord).setSlot(slotCaptor.capture());
            assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(LogicalSlot.ABSENT_WORKER_GROUP_ID);
            assertThat(slotCaptor.getValue().toThrift().isSetWorker_group_id()).isFalse();
            assertThat(releaseCounts.getOrDefault(ctx, new AtomicInteger()).get()).isEqualTo(1);
        }
    }

    @Test
    public void testSharedNothingModeNeutralityLeavesWorkerGroupAbsent() throws Exception {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();
        GlobalVariable.setQueryQueuePendingTimeoutSecond(60);

        for (long nodeId = 1; nodeId <= 4; nodeId++) {
            BackendResourceStat.getInstance().setNumCoresOfBe(WH_ID, nodeId, 8);
            BackendResourceStat.getInstance().setMemLimitBytesOfBe(WH_ID, nodeId, 32 * GB);
        }

        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedDataMode() {
                return false;
            }

            @Mock
            public static boolean isSharedNothingMode() {
                return true;
            }
        };
        Warehouse testWarehouse = new DefaultWarehouse(WH_ID, "wh_test");
        new MockUp<WarehouseManager>() {
            @Mock
            public Warehouse getWarehouse(long warehouseId) {
                return warehouseId == WH_ID ? testWarehouse : new DefaultWarehouse(warehouseId, "wh_" + warehouseId);
            }

            @Mock
            public Warehouse getWarehouse(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : new DefaultWarehouse(0L, warehouseName);
            }

            @Mock
            public Warehouse getWarehouseAllowNull(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : null;
            }

            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public boolean hasMultipleCNGroups(long warehouseId) {
                return true;
            }
        };
        Frontend fe = new Frontend(0, com.starrocks.ha.FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010);
        new MockUp<NodeMgr>() {
            @Mock
            public Pair<String, Integer> getSelfIpAndRpcPort() {
                return Pair.create("127.0.0.1", 9020);
            }

            @Mock
            public Frontend getFeByHost(String host) {
                return fe;
            }
        };

        // Stock WarehouseComputeResource (workerGroupId == 0L) in shared-nothing mode must NOT set workerGroupId.
        ConnectContext ctx = new ConnectContext();
        ctx.setStartTime();
        ctx.setCurrentWarehouseId(WH_ID);

        LocalSlotProvider localProvider = mock(LocalSlotProvider.class);
        DefaultCoordinator coord = mockCoordinator(localProvider, WarehouseComputeResource.of(WH_ID));

        QueryQueueManager.getInstance().maybeWait(ctx, coord);

        ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
        verify(coord).setSlot(slotCaptor.capture());
        assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(LogicalSlot.ABSENT_WORKER_GROUP_ID);
        assertThat(slotCaptor.getValue().toThrift().isSetWorker_group_id()).isFalse();

        // Also verify uninitialized LazyComputeResource is never materialized in shared-nothing mode.
        AtomicInteger supplierCalls = new AtomicInteger(0);
        LazyComputeResource uninitLazy = LazyComputeResource.of(WH_ID, () -> {
            supplierCalls.incrementAndGet();
            return WarehouseComputeResource.of(WH_ID);
        });
        DefaultCoordinator lazyCoord = mockCoordinator(localProvider, uninitLazy);

        QueryQueueOptions opts = QueryQueueOptions.createFromEnvAndQuery(lazyCoord);
        assertThat(opts.isEnableQueryQueueV2()).isTrue();
        assertThat(opts.v2().getNumWorkers()).isEqualTo(4);
        assertThat(opts.v2().getTotalSlots()).isEqualTo(32);

        QueryQueueManager.getInstance().maybeWait(ctx, lazyCoord);
        ArgumentCaptor<LogicalSlot> lazySlotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
        verify(lazyCoord).setSlot(lazySlotCaptor.capture());
        assertThat(lazySlotCaptor.getValue().getWorkerGroupId()).isEqualTo(LogicalSlot.ABSENT_WORKER_GROUP_ID);
        assertThat(lazySlotCaptor.getValue().toThrift().isSetWorker_group_id()).isFalse();
        assertThat(uninitLazy.isInitialized()).isFalse();
        assertThat(supplierCalls.get()).isZero();
        verify(provider, never()).getAliveComputeNodes(any());
    }

    @Test
    public void testSharedDataSingleCNGroupNeutralityAndNoEagerMaterialization() throws Exception {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();
        GlobalVariable.setQueryQueuePendingTimeoutSecond(60);

        // BackendResourceStat reports 6 workers of 16 cores (96 total slots).
        for (long nodeId = 1; nodeId <= 6; nodeId++) {
            BackendResourceStat.getInstance().setNumCoresOfBe(WH_ID, nodeId, 16);
            BackendResourceStat.getInstance().setMemLimitBytesOfBe(WH_ID, nodeId, 64 * GB);
        }

        // Provider would return a different count (1 worker) if mistakenly queried for workerGroupId 0.
        List<ComputeNode> singleProviderNode = List.of(reportedNode(201L, 4, 1 * GB, 16 * GB));
        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, 0L)).thenReturn(WarehouseComputeResource.of(WH_ID));
        when(provider.getAliveComputeNodes(any())).thenReturn(singleProviderNode);

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        Warehouse testWarehouse = new DefaultWarehouse(WH_ID, "wh_test");
        new MockUp<WarehouseManager>() {
            @Mock
            public Warehouse getWarehouse(long warehouseId) {
                return warehouseId == WH_ID ? testWarehouse : new DefaultWarehouse(warehouseId, "wh_" + warehouseId);
            }

            @Mock
            public Warehouse getWarehouse(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : new DefaultWarehouse(0L, warehouseName);
            }

            @Mock
            public Warehouse getWarehouseAllowNull(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : null;
            }

            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public boolean hasMultipleCNGroups(long warehouseId) {
                return false;
            }
        };
        Frontend fe = new Frontend(0, com.starrocks.ha.FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010);
        new MockUp<NodeMgr>() {
            @Mock
            public Pair<String, Integer> getSelfIpAndRpcPort() {
                return Pair.create("127.0.0.1", 9020);
            }

            @Mock
            public Frontend getFeByHost(String host) {
                return fe;
            }
        };

        // Uninitialized non-statement-scoped LazyComputeResource on single-CNGroup warehouse:
        // must never materialize, must use BackendResourceStat, and must leave workerGroupId absent.
        AtomicInteger supplierCalls = new AtomicInteger(0);
        LazyComputeResource uninitLazy = LazyComputeResource.of(WH_ID, () -> {
            supplierCalls.incrementAndGet();
            return WarehouseComputeResource.of(WH_ID);
        });

        ConnectContext ctx = new ConnectContext();
        ctx.setStartTime();
        ctx.setCurrentWarehouseId(WH_ID);

        LocalSlotProvider localProvider = mock(LocalSlotProvider.class);
        DefaultCoordinator coord = mockCoordinator(localProvider, uninitLazy);

        QueryQueueOptions opts = QueryQueueOptions.createFromEnvAndQuery(coord);
        assertThat(opts.isEnableQueryQueueV2()).isTrue();
        assertThat(opts.v2().getNumWorkers()).isEqualTo(6);
        assertThat(opts.v2().getTotalSlots()).isEqualTo(96);

        QueryQueueManager.getInstance().maybeWait(ctx, coord);

        ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
        verify(coord).setSlot(slotCaptor.capture());
        assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(LogicalSlot.ABSENT_WORKER_GROUP_ID);
        assertThat(slotCaptor.getValue().toThrift().isSetWorker_group_id()).isFalse();
        assertThat(uninitLazy.isInitialized()).isFalse();
        assertThat(supplierCalls.get()).isZero();
        verify(provider, never()).getAliveComputeNodes(any());
    }

    @Test
    public void testStatementScopedResourcePreservesWorkerGroupWhenHasMultipleCNGroupsIsFalse() throws Exception {
        Config.enable_query_queue_v2 = true;
        Config.query_queue_v2_concurrency_level = 4;
        Config.query_queue_v2_schedule_strategy = QueryQueueOptions.SchedulePolicy.SWRR.name();
        GlobalVariable.setQueryQueuePendingTimeoutSecond(60);

        // BackendResourceStat reports 6 workers of 16 cores (96 slots).
        for (long nodeId = 1; nodeId <= 6; nodeId++) {
            BackendResourceStat.getInstance().setNumCoresOfBe(WH_ID, nodeId, 16);
            BackendResourceStat.getInstance().setMemLimitBytesOfBe(WH_ID, nodeId, 64 * GB);
        }

        // Target burst CNGroup has 2 workers of 16 cores (32 slots).
        List<ComputeNode> burstNodes = List.of(
                reportedNode(301L, 16, 10 * GB, 64 * GB),
                reportedNode(302L, 16, 10 * GB, 64 * GB));
        ComputeResource burstResolved = stubComputeResource(WH_ID, WG_BURST, true);
        ComputeResourceProvider provider = mock(ComputeResourceProvider.class);
        when(provider.ofComputeResource(WH_ID, WG_BURST)).thenReturn(burstResolved);
        when(provider.getAliveComputeNodes(burstResolved)).thenReturn(burstNodes);

        new MockUp<RunMode>() {
            @Mock
            public static boolean isSharedDataMode() {
                return true;
            }
        };
        Warehouse testWarehouse = new DefaultWarehouse(WH_ID, "wh_test");
        new MockUp<WarehouseManager>() {
            @Mock
            public Warehouse getWarehouse(long warehouseId) {
                return warehouseId == WH_ID ? testWarehouse : new DefaultWarehouse(warehouseId, "wh_" + warehouseId);
            }

            @Mock
            public Warehouse getWarehouse(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : new DefaultWarehouse(0L, warehouseName);
            }

            @Mock
            public Warehouse getWarehouseAllowNull(String warehouseName) {
                return "wh_test".equals(warehouseName) ? testWarehouse : null;
            }

            @Mock
            public ComputeResourceProvider getComputeResourceProvider() {
                return provider;
            }

            @Mock
            public boolean hasMultipleCNGroups(long warehouseId) {
                // Simulates DROP CNGROUP FORCE race: warehouse transitioned back to single CNGroup
                // while an in-flight statement still holds its statement-scoped ComputeResource.
                return false;
            }
        };
        Frontend fe = new Frontend(0, com.starrocks.ha.FrontendNodeType.LEADER, "fe1", "127.0.0.1", 9010);
        new MockUp<NodeMgr>() {
            @Mock
            public Pair<String, Integer> getSelfIpAndRpcPort() {
                return Pair.create("127.0.0.1", 9020);
            }

            @Mock
            public Frontend getFeByHost(String host) {
                return fe;
            }
        };

        // Initialized statement-scoped LazyComputeResource must still preserve WG_BURST.
        LazyComputeResource initializedScoped = LazyComputeResource.of(WH_ID, () -> burstResolved);
        assertThat(initializedScoped.getWorkerGroupId()).isEqualTo(WG_BURST);
        assertThat(initializedScoped.isStatementScoped()).isTrue();

        ConnectContext ctx = new ConnectContext();
        ctx.setStartTime();
        ctx.setCurrentWarehouseId(WH_ID);

        LocalSlotProvider localProvider = mock(LocalSlotProvider.class);
        DefaultCoordinator coord = mockCoordinator(localProvider, initializedScoped);

        QueryQueueOptions opts = QueryQueueOptions.createFromEnvAndQuery(coord);
        assertThat(opts.isEnableQueryQueueV2()).isTrue();
        assertThat(opts.v2().getNumWorkers()).isEqualTo(2);
        assertThat(opts.v2().getTotalSlots()).isEqualTo(32);

        QueryQueueManager.getInstance().maybeWait(ctx, coord);

        ArgumentCaptor<LogicalSlot> slotCaptor = ArgumentCaptor.forClass(LogicalSlot.class);
        verify(coord).setSlot(slotCaptor.capture());
        assertThat(slotCaptor.getValue().getWorkerGroupId()).isEqualTo(WG_BURST);
        assertThat(slotCaptor.getValue().toThrift().isSetWorker_group_id()).isTrue();
        assertThat(slotCaptor.getValue().toThrift().getWorker_group_id()).isEqualTo(WG_BURST);
    }

    private static DefaultCoordinator mockCoordinator(SlotProvider slotProvider, ComputeResource computeResource) {
        DefaultCoordinator coord = mock(DefaultCoordinator.class);
        JobSpec jobSpec = mock(JobSpec.class);
        TQueryOptions queryOptions = new TQueryOptions();
        queryOptions.setQuery_timeout(300);
        queryOptions.setPipeline_dop(0);

        when(coord.getQueryId()).thenReturn(UUIDUtil.genTUniqueId());
        when(coord.getJobSpec()).thenReturn(jobSpec);
        when(coord.getFragments()).thenReturn(Collections.emptyList());
        when(coord.isLoadType()).thenReturn(false);
        when(coord.getCurrentWarehouseId()).thenReturn(computeResource != null ? computeResource.getWarehouseId() : WH_ID);

        when(jobSpec.getSlotProvider()).thenReturn(slotProvider);
        when(jobSpec.isQueryType()).thenReturn(true);
        when(jobSpec.getResourceGroup()).thenReturn(null);
        when(jobSpec.getQueryOptions()).thenReturn(queryOptions);
        when(jobSpec.isStatisticsJob()).thenReturn(false);
        when(jobSpec.isEnableQueue()).thenReturn(true);
        when(jobSpec.isNeedQueued()).thenReturn(true);
        when(jobSpec.getComputeResource()).thenReturn(computeResource);
        return coord;
    }
}
