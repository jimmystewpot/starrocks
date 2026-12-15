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

import com.starrocks.catalog.ResourceGroup;
import com.starrocks.catalog.ResourceGroupMgr;
import com.starrocks.common.Config;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.metric.JsonMetricVisitor;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.PrometheusMetricVisitor;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.MemoryAdmissionGate;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseEventListener;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TFinishSlotRequirementRequest;
import com.starrocks.thrift.TFinishSlotRequirementResponse;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import mockit.Mock;
import mockit.MockUp;
import org.apache.commons.pool2.impl.GenericKeyedObjectPoolConfig;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

public class MultiWarehouseSlotManagerTest {
    private static final String FE_NAME = "fe_test_1";
    private static final long FE_START_MS = 1_700_000_000_000L;
    private static final long GB = 1024L * 1024L * 1024L;

    private boolean prevEnableQueryQueueV2;
    private boolean prevEnableGroupLevelQueryQueue;
    private boolean prevEnableCollectWarehouseMetrics;
    private int prevConcurrencyLimit;
    private int prevMaxQueuedQueries;
    private int prevPendingTimeoutSecond;
    private double prevMemUsedPctLimit;
    private int prevCpuUsedPermilleLimit;
    private int prevV2ConcurrencyLevel;
    private ThriftConnectionPool<FrontendService.Client> prevFrontendPool;

    private final List<MultiWarehouseSlotManager> createdManagers = new ArrayList<>();

    @BeforeAll
    public static void beforeAll() {
        MetricRepo.init();
    }

    @BeforeEach
    public void setUp() {
        prevEnableQueryQueueV2 = Config.enable_query_queue_v2;
        prevEnableGroupLevelQueryQueue = GlobalVariable.isEnableGroupLevelQueryQueue();
        prevEnableCollectWarehouseMetrics = Config.enable_collect_warehouse_metrics;
        prevConcurrencyLimit = GlobalVariable.getQueryQueueConcurrencyLimit();
        prevMaxQueuedQueries = GlobalVariable.getQueryQueueMaxQueuedQueries();
        prevPendingTimeoutSecond = GlobalVariable.getQueryQueuePendingTimeoutSecond();
        prevMemUsedPctLimit = GlobalVariable.getQueryQueueMemUsedPctLimit();
        prevCpuUsedPermilleLimit = GlobalVariable.getQueryQueueCpuUsedPermilleLimit();
        prevV2ConcurrencyLevel = Config.query_queue_v2_concurrency_level;
        prevFrontendPool = ThriftConnectionPool.frontendPool;

        Config.enable_collect_warehouse_metrics = true;
        Config.query_queue_v2_concurrency_level = 4;
        GlobalVariable.setQueryQueueConcurrencyLimit(0);
        GlobalVariable.setQueryQueueMaxQueuedQueries(1024);
        GlobalVariable.setQueryQueuePendingTimeoutSecond(300);
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.0);
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(0);
        GlobalVariable.setEnableGroupLevelQueryQueue(false);
    }

    @AfterEach
    public void tearDown() {
        for (MultiWarehouseSlotManager manager : createdManagers) {
            manager.stopWorkerForTesting();
        }
        createdManagers.clear();

        Config.enable_query_queue_v2 = prevEnableQueryQueueV2;
        Config.enable_collect_warehouse_metrics = prevEnableCollectWarehouseMetrics;
        Config.query_queue_v2_concurrency_level = prevV2ConcurrencyLevel;
        GlobalVariable.setEnableGroupLevelQueryQueue(prevEnableGroupLevelQueryQueue);
        GlobalVariable.setQueryQueueConcurrencyLimit(prevConcurrencyLimit);
        GlobalVariable.setQueryQueueMaxQueuedQueries(prevMaxQueuedQueries);
        GlobalVariable.setQueryQueuePendingTimeoutSecond(prevPendingTimeoutSecond);
        GlobalVariable.setQueryQueueMemUsedPctLimit(prevMemUsedPctLimit);
        GlobalVariable.setQueryQueueCpuUsedPermilleLimit(prevCpuUsedPermilleLimit);
        ThriftConnectionPool.frontendPool = prevFrontendPool;
        BackendResourceStat.getInstance().reset();
    }

    private MultiWarehouseSlotManager track(MultiWarehouseSlotManager manager) {
        createdManagers.add(manager);
        return manager;
    }

    @Test
    public void testConstructorIsPureAndCheckpointSafe() {
        AtomicInteger gsmCalls = new AtomicInteger(0);
        AtomicBoolean checkpointThread = new AtomicBoolean(false);
        WarehouseManager mockWarehouseMgr = new WarehouseManager();
        mockWarehouseMgr.initDefaultWarehouse();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                gsmCalls.incrementAndGet();
                throw new AssertionError("Constructor must not touch GlobalStateMgr.getCurrentState()");
            }

            @Mock
            public boolean isCheckpointThread() {
                return checkpointThread.get();
            }
        };

        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        assertThat(gsmCalls.get()).isZero();
        assertThat(manager.getWarehouseIdToSlotTracker()).isEmpty();

        // Now allow GlobalStateMgr.getCurrentState() and verify checkpoint thread skips listener registration.
        GlobalStateMgr mockGsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(mockGsm.getWarehouseMgr()).thenReturn(mockWarehouseMgr);
        Mockito.when(mockGsm.getSlotManager()).thenReturn(manager);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return mockGsm;
            }

            @Mock
            public boolean isCheckpointThread() {
                return checkpointThread.get();
            }
        };

        checkpointThread.set(true);
        MultiWarehouseSlotManager checkpointMgr = track(new MultiWarehouseSlotManager(monitor));
        checkpointMgr.doStart();
        assertThat(mockWarehouseMgr.getWarehouseListeners()).isEmpty();
        assertThat(checkpointMgr.getWarehouseIdToSlotTracker()).isEmpty();

        // Non-checkpoint thread registers listener and populates existing warehouses.
        checkpointThread.set(false);
        manager.doStart();
        assertThat(mockWarehouseMgr.getWarehouseListeners()).containsExactly((WarehouseEventListener) manager);
        assertThat(manager.getWarehouseIdToSlotTracker())
                .containsKey(WarehouseManager.DEFAULT_WAREHOUSE_ID);
    }

    @Test
    public void testDroppedWarehousePoisonSlotDoesNotWedgeOtherWarehouses() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());
        BackendResourceStat.getInstance().setNumCoresOfBe(202L, 21L, 8);

        TestEnv env = setupTestEnv(List.of(whB), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Unknown / dropped warehouse 9999L must never return null from getSlotTracker.
        BaseSlotTracker unknownTracker = manager.getSlotTracker(9999L);
        assertThat(unknownTracker).isInstanceOf(RejectingSlotTracker.class);
        assertThat(unknownTracker.peakSlotsToAllocate()).isEmpty();
        assertThat(unknownTracker.peakExpiredSlots()).isEmpty();
        assertThat(unknownTracker.getMaxSlots()).isEmpty();
        assertThat(unknownTracker.getCurrentCurrency()).isZero();
        assertThat(unknownTracker.getQueuePendingLength()).isZero();
        assertThat(unknownTracker.getSlots()).isEmpty();

        LogicalSlot directRejectSlot = createSlot(9999L, 1, 300_000L);
        assertThat(unknownTracker.requireSlot(directRejectSlot)).isFalse();

        // Submit poison slot for dropped warehouse 9999L, a throwing task, and a valid slot for wh_b.
        LogicalSlot droppedSlot = createSlot(9999L, 1, 300_000L);
        LogicalSlot validSlotB = createSlot(202L, 1, 300_000L);

        manager.requireSlotAsync(droppedSlot);
        manager.enqueuePoisonTaskForTesting(() -> {
            throw new IllegalStateException("simulated poison task");
        });
        manager.requireSlotAsync(validSlotB);

        awaitUntil(() -> env.rpcRequests.containsKey(droppedSlot.getSlotId())
                && env.rpcRequests.containsKey(validSlotB.getSlotId()));

        assertThat(droppedSlot.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(droppedSlot.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.INTERNAL_ERROR);

        assertThat(validSlotB.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(env.rpcRequests.get(validSlotB.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
    }

    @Test
    public void testPerTrackerExceptionIsolationInSchedule() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of());
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(202L, 21L, 8);

        TestEnv env = setupTestEnv(List.of(whA, whB), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);

        WarehouseSlotTracker throwingTracker = new WarehouseSlotTracker(manager, monitor, whA) {
            @Override
            public long getMinExpiredTimeMs() {
                throw new RuntimeException("boom in getMinExpiredTimeMs");
            }

            @Override
            public List<LogicalSlot> peakExpiredSlots() {
                throw new RuntimeException("boom in peakExpiredSlots");
            }

            @Override
            public java.util.Collection<LogicalSlot> peakSlotsToAllocate() {
                throw new RuntimeException("boom in peakSlotsToAllocate");
            }
        };
        manager.putSlotTrackerForTesting(whA.getId(), throwingTracker);
        manager.doStart();

        long now = System.currentTimeMillis();
        LogicalSlot expiredSlotB = new LogicalSlot(UUIDUtil.genTUniqueId(), FE_NAME, 202L,
                LogicalSlot.ABSENT_GROUP_ID, 1, now + 250L, now + 250L, FE_START_MS, 1, 1);
        LogicalSlot pendingSlotB = createSlot(202L, 1, 300_000L);

        manager.requireSlotAsync(expiredSlotB);
        awaitUntil(() -> env.rpcRequests.containsKey(expiredSlotB.getSlotId()),
                () -> "expiredSlotB was not allocated; state=" + expiredSlotB.getState());
        awaitUntil(() -> expiredSlotB.getState() == LogicalSlot.State.RELEASED,
                () -> "expiredSlotB did not expire; state=" + expiredSlotB.getState());

        manager.requireSlotAsync(pendingSlotB);
        awaitUntil(() -> env.rpcRequests.containsKey(pendingSlotB.getSlotId()),
                () -> "pendingSlotB was not allocated; state=" + pendingSlotB.getState());
        assertThat(pendingSlotB.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(env.rpcRequests.get(pendingSlotB.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
    }

    @Test
    public void testV1AndV2OverloadIsolationBetweenWarehouses() throws Exception {
        // Part A: V1 isolation and resourceUsageUpdate wakeup while another warehouse stays overloaded.
        Config.enable_query_queue_v2 = false;
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.8);

        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1",
                WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "1",
                WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "17",
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.55"));
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());
        ManagedWarehouse whC = createRunningWarehouse(303L, "wh_c", 3003L, Map.of());

        ComputeNode cnA = healthyNode(11L, 101L, 90 * GB, 100 * GB); // overloaded (0.9 >= 0.8)
        ComputeNode cnB = healthyNode(21L, 202L, 20 * GB, 100 * GB); // healthy
        ComputeNode cnBDead = healthyNode(22L, 202L, 95 * GB, 100 * GB);
        cnBDead.setAlive(false); // dead CN must not block wh_b
        ComputeNode cnC = healthyNode(31L, 303L, 92 * GB, 100 * GB); // overloaded

        TestEnv envV1 = setupTestEnv(List.of(whA, whB, whC), List.of(cnA, cnB, cnBDead, cnC), Map.of());
        ResourceUsageMonitor monitorV1 = new ResourceUsageMonitor();
        MultiWarehouseSlotManager managerV1 = track(new MultiWarehouseSlotManager(monitorV1));
        envV1.setSlotManager(managerV1);
        managerV1.doStart();

        // Under V1, per-warehouse overrides are ignored and fall back to GlobalVariable defaults.
        assertThat(managerV1.getQueryQueueConcurrencyLimit(101L))
                .isEqualTo(GlobalVariable.getQueryQueueConcurrencyLimit());
        assertThat(managerV1.getQueryQueueMaxQueuedQueries(101L))
                .isEqualTo(GlobalVariable.getQueryQueueMaxQueuedQueries());
        assertThat(managerV1.getQueryQueuePendingTimeoutSecond(101L))
                .isEqualTo(GlobalVariable.getQueryQueuePendingTimeoutSecond());
        assertThat(managerV1.getQueryQueueMemUsedPctLimit(101L))
                .isEqualTo(GlobalVariable.getQueryQueueMemUsedPctLimit());

        monitorV1.notifyResourceUsageUpdate();

        LogicalSlot slotA = createSlot(101L, 1, 300_000L);
        LogicalSlot slotB = createSlot(202L, 1, 300_000L);
        LogicalSlot slotC = createSlot(303L, 1, 300_000L);

        managerV1.requireSlotAsync(slotA);
        managerV1.requireSlotAsync(slotB);
        managerV1.requireSlotAsync(slotC);

        awaitUntil(() -> envV1.rpcRequests.containsKey(slotB.getSlotId())
                && managerV1.getSlotTracker(101L).getQueuePendingLength() == 1
                && managerV1.getSlotTracker(303L).getQueuePendingLength() == 1);

        assertThat(slotB.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(slotA.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(slotC.getState()).isEqualTo(LogicalSlot.State.REQUIRING);

        // Recover wh_a while wh_c stays overloaded; global overload stays true, yet wh_a must wake and allocate.
        cnA.updateResourceUsage(0, 30 * GB, 0);
        monitorV1.notifyResourceUsageUpdate();

        awaitUntil(() -> envV1.rpcRequests.containsKey(slotA.getSlotId()));
        assertThat(slotA.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(slotC.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(monitorV1.isGlobalResourceOverloaded()).isTrue();
        managerV1.stopWorkerForTesting();

        // Part B: V2 per-warehouse overrides vs global defaults.
        Config.enable_query_queue_v2 = true;
        GlobalVariable.setQueryQueueConcurrencyLimit(5);
        GlobalVariable.setQueryQueueMaxQueuedQueries(10);
        GlobalVariable.setQueryQueuePendingTimeoutSecond(300);
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.90);

        ManagedWarehouse whA2 = createRunningWarehouse(1101L, "wh_a2", 11001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1",
                WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "1",
                WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "17",
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.55"));
        ManagedWarehouse whB2 = createRunningWarehouse(1202L, "wh_b2", 12002L, Map.of());

        BackendResourceStat.getInstance().setNumCoresOfBe(1101L, 111L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(1202L, 121L, 8);
        ComputeNode cnA2 = healthyNode(111L, 1101L, 20 * GB, 100 * GB);
        ComputeNode cnB2 = healthyNode(121L, 1202L, 20 * GB, 100 * GB);

        TestEnv envV2 = setupTestEnv(List.of(whA2, whB2), List.of(cnA2, cnB2), Map.of());
        ResourceUsageMonitor monitorV2 = new ResourceUsageMonitor();
        MultiWarehouseSlotManager managerV2 = track(new MultiWarehouseSlotManager(monitorV2));
        envV2.setSlotManager(managerV2);
        managerV2.doStart();

        assertThat(managerV2.getQueryQueueConcurrencyLimit(1101L)).isEqualTo(1);
        assertThat(managerV2.getQueryQueueMaxQueuedQueries(1101L)).isEqualTo(1);
        assertThat(managerV2.getQueryQueuePendingTimeoutSecond(1101L)).isEqualTo(17);
        assertThat(managerV2.getQueryQueueMemUsedPctLimit(1101L)).isEqualTo(0.55);

        assertThat(managerV2.getQueryQueueConcurrencyLimit(1202L)).isEqualTo(5);
        assertThat(managerV2.getQueryQueueMaxQueuedQueries(1202L)).isEqualTo(10);
        assertThat(managerV2.getQueryQueuePendingTimeoutSecond(1202L)).isEqualTo(300);
        assertThat(managerV2.getQueryQueueMemUsedPctLimit(1202L)).isEqualTo(0.90);

        // wh_a2 concurrency=1, max_queued=1: 1st allocates, 2nd queues, 3rd is rejected.
        LogicalSlot a2Slot1 = createSlot(1101L, 1, 300_000L);
        LogicalSlot a2Slot2 = createSlot(1101L, 1, 300_000L);
        LogicalSlot a2Slot3 = createSlot(1101L, 1, 300_000L);
        managerV2.requireSlotAsync(a2Slot1);
        awaitUntil(() -> envV2.rpcRequests.containsKey(a2Slot1.getSlotId()));

        managerV2.requireSlotAsync(a2Slot2);
        awaitUntil(() -> managerV2.getSlotTracker(1101L).getQueuePendingLength() == 1);

        managerV2.requireSlotAsync(a2Slot3);

        // wh_b2 uses global concurrency=5: both slots allocate immediately.
        LogicalSlot b2Slot1 = createSlot(1202L, 1, 300_000L);
        LogicalSlot b2Slot2 = createSlot(1202L, 1, 300_000L);
        managerV2.requireSlotAsync(b2Slot1);
        managerV2.requireSlotAsync(b2Slot2);

        awaitUntil(() -> envV2.rpcRequests.containsKey(a2Slot3.getSlotId())
                && envV2.rpcRequests.containsKey(b2Slot1.getSlotId())
                && envV2.rpcRequests.containsKey(b2Slot2.getSlotId())
                && managerV2.getSlotTracker(1101L).getQueuePendingLength() == 1);

        assertThat(a2Slot1.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(a2Slot2.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(a2Slot3.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(b2Slot1.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(b2Slot2.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);

        // Verify per-warehouse mem_used_pct_limit (0.55 on wh_a2 vs 0.90 on wh_b2).
        cnA2.updateResourceUsage(0, 60 * GB, 0);
        cnB2.updateResourceUsage(0, 60 * GB, 0);
        assertThat(MemoryAdmissionGate.evaluate(1101L, managerV2).isBlocked()).isTrue();
        assertThat(MemoryAdmissionGate.evaluate(1202L, managerV2).isBlocked()).isFalse();
    }

    @Test
    public void testResourceGroupConcurrencyIsPerWarehouseUnderV1() throws Exception {
        Config.enable_query_queue_v2 = false;
        GlobalVariable.setEnableGroupLevelQueryQueue(true);

        long groupId = 77L;
        ResourceGroup rg = new ResourceGroup();
        rg.setId(groupId);
        rg.setName("rg_shared");
        rg.setConcurrencyLimit(1);

        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of());
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());

        TestEnv env = setupTestEnv(List.of(whA, whB), List.of(), Map.of(groupId, rg));
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot a1 = createSlot(101L, groupId, 1, 300_000L);
        LogicalSlot a2 = createSlot(101L, groupId, 1, 300_000L);
        LogicalSlot b1 = createSlot(202L, groupId, 1, 300_000L);

        manager.requireSlotAsync(a1);
        manager.requireSlotAsync(a2);
        manager.requireSlotAsync(b1);

        awaitUntil(() -> env.rpcRequests.containsKey(a1.getSlotId())
                && env.rpcRequests.containsKey(b1.getSlotId())
                && manager.getSlotTracker(101L).getQueuePendingLength() == 1);

        assertThat(a1.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(a2.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(b1.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
    }

    @Test
    public void testSuspendCancelsQueuedSlotsAndStopsAdmissionWhileRunningFinishes() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);

        TestEnv env = setupTestEnv(List.of(whA), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot running = createSlot(101L, 1, 300_000L);
        LogicalSlot pending1 = createSlot(101L, 1, 300_000L);
        LogicalSlot pending2 = createSlot(101L, 1, 300_000L);

        manager.requireSlotAsync(running);
        manager.requireSlotAsync(pending1);
        manager.requireSlotAsync(pending2);

        awaitUntil(() -> env.rpcRequests.containsKey(running.getSlotId())
                && manager.getSlotTracker(101L).getQueuePendingLength() == 2);
        assertThat(running.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);

        ManagedWarehouse suspendedWhA = whA.withState(WarehouseState.SUSPENDED, System.currentTimeMillis());
        env.warehouses.put(101L, suspendedWhA);
        manager.onSuspendWarehouse(suspendedWhA);

        awaitUntil(() -> env.rpcRequests.containsKey(pending1.getSlotId())
                && env.rpcRequests.containsKey(pending2.getSlotId())
                && manager.getSlotTracker(101L).getQueuePendingLength() == 0);

        assertThat(pending1.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(pending2.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        TStatus status1 = env.rpcRequests.get(pending1.getSlotId()).getStatus();
        TStatus status2 = env.rpcRequests.get(pending2.getSlotId()).getStatus();
        assertThat(status1.getStatus_code()).isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(status2.getStatus_code()).isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(status1.getError_msgs()).anySatisfy(msg -> assertThat(msg).contains("has been suspended"));
        assertThat(status2.getError_msgs()).anySatisfy(msg -> assertThat(msg).contains("has been suspended"));

        // Running slot remains untouched.
        assertThat(running.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(manager.getSlotTracker(101L).getCurrentCurrency()).isEqualTo(1);
        // pending1/pending2 were removed from BaseSlotManager.requestFeNameToSlots too (no leak if FE later dies).
        assertThat(getRequestFeSlotsFromBase(manager, FE_NAME)).containsExactly(running);

        // Release running slot while still suspended and submit a new slot: must fail fast while suspended.
        manager.releaseSlotAsync(101L, running.getSlotId());
        LogicalSlot duringSuspend = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(duringSuspend);

        awaitUntil(() -> running.getState() == LogicalSlot.State.RELEASED
                && manager.getSlotTracker(101L).getCurrentCurrency() == 0
                && env.rpcRequests.containsKey(duringSuspend.getSlotId()));
        assertThat(duringSuspend.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(duringSuspend.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(env.rpcRequests.get(duringSuspend.getSlotId()).getStatus().getError_msgs())
                .anySatisfy(msg -> assertThat(msg).contains("has been suspended"));
        assertThat(manager.getSlotTracker(101L).getQueuePendingLength()).isZero();

        // Resume re-enables admission for subsequent queries.
        ManagedWarehouse resumedWhA = suspendedWhA.withState(WarehouseState.RUNNING, System.currentTimeMillis());
        env.warehouses.put(101L, resumedWhA);
        manager.onResumeWarehouse(resumedWhA);

        LogicalSlot afterResume = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(afterResume);
        awaitUntil(() -> env.rpcRequests.containsKey(afterResume.getSlotId()));
        assertThat(afterResume.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(env.rpcRequests.get(afterResume.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
    }

    @Test
    public void testDropWarehouseCancelsPendingSlotsAndRemovesTracker() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);

        TestEnv env = setupTestEnv(List.of(whA), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = Mockito.spy(track(new MultiWarehouseSlotManager(monitor)));
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot running = createSlot(101L, 1, 300_000L);
        LogicalSlot pending = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(running);
        manager.requireSlotAsync(pending);

        awaitUntil(() -> env.rpcRequests.containsKey(running.getSlotId())
                && manager.getSlotTracker(101L).getQueuePendingLength() == 1);

        manager.onQueryHeldByMemoryGate(101L);
        env.warehouses.remove(101L);
        manager.onDropWarehouse(whA);

        awaitUntil(() -> env.rpcRequests.containsKey(pending.getSlotId())
                && !manager.getWarehouseIdToSlotTracker().containsKey(101L));

        assertThat(pending.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(pending.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.INTERNAL_ERROR);
        Mockito.verify(manager, Mockito.atLeastOnce()).clearHeldByMemoryGate(101L);
        assertThat(manager.getWarehouseIdToSlotTracker()).doesNotContainKey(101L);
        assertThat(manager.getSlotTracker(101L)).isInstanceOf(RejectingSlotTracker.class);
        assertThat(getRequestFeSlotsFromBase(manager, FE_NAME))
                .doesNotContain(pending)
                .doesNotContain(running)
                .isEmpty();

        // A late releaseSlotAsync after drop must remain a safe no-op.
        manager.releaseSlotAsync(running.getWarehouseId(), running.getSlotId());
        awaitUntil(() -> manager.getSlots().isEmpty());
        assertThat(getRequestFeSlotsFromBase(manager, FE_NAME)).isEmpty();
    }

    @Test
    public void testCollectWarehouseMetricsExportsPerWarehouseGauges() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(202L, 21L, 16);

        TestEnv env = setupTestEnv(List.of(whA, whB), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot runningA = createSlot(101L, 2, 300_000L);
        LogicalSlot pendingA = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(runningA);
        awaitUntil(() -> env.rpcRequests.containsKey(runningA.getSlotId()),
                () -> "runningA was not allocated; state=" + runningA.getState());
        manager.requireSlotAsync(pendingA);

        awaitUntil(() -> env.rpcRequests.containsKey(runningA.getSlotId())
                        && manager.getSlotTracker(101L).getQueuePendingLength() == 1
                        && manager.getSlotTracker(202L).getMaxSlots().isPresent(),
                () -> "rpcKeys=" + env.rpcRequests.keySet()
                        + ", runningA=" + runningA.getState()
                        + ", pendingA=" + pendingA.getState()
                        + ", pending101=" + manager.getSlotTracker(101L).getQueuePendingLength()
                        + ", max202=" + manager.getSlotTracker(202L).getMaxSlots());

        Thread.sleep(25L);
        PrometheusMetricVisitor visitor = new PrometheusMetricVisitor("starrocks_fe");
        manager.collectWarehouseMetrics(visitor);
        String out = visitor.build();

        assertThat(out).contains("starrocks_fe_warehouse_query_queue_pending{warehouse_id=\"101\", warehouse_name=\"wh_a\"} 1");
        assertThat(out).contains("starrocks_fe_warehouse_query_queue_pending{warehouse_id=\"202\", warehouse_name=\"wh_b\"} 0");

        assertThat(out).contains("starrocks_fe_warehouse_query_queue_running{warehouse_id=\"101\", warehouse_name=\"wh_a\"} 1");
        assertThat(out).contains("starrocks_fe_warehouse_query_queue_running{warehouse_id=\"202\", warehouse_name=\"wh_b\"} 0");

        assertThat(out).contains("starrocks_fe_warehouse_query_queue_max_slots"
                + "{warehouse_id=\"101\", warehouse_name=\"wh_a\"} 8");
        assertThat(out).contains("starrocks_fe_warehouse_query_queue_max_slots"
                + "{warehouse_id=\"202\", warehouse_name=\"wh_b\"} 16");

        assertThat(out).contains("starrocks_fe_warehouse_query_queue_remain_slots"
                + "{warehouse_id=\"101\", warehouse_name=\"wh_a\"} 6");
        assertThat(out).contains("starrocks_fe_warehouse_query_queue_remain_slots"
                + "{warehouse_id=\"202\", warehouse_name=\"wh_b\"} 16");

        assertThat(out).contains("starrocks_fe_warehouse_query_queue_oldest_pending_wait_sec"
                + "{warehouse_id=\"101\", warehouse_name=\"wh_a\"} ");
        assertThat(out).contains("starrocks_fe_warehouse_query_queue_oldest_pending_wait_sec"
                + "{warehouse_id=\"202\", warehouse_name=\"wh_b\"} 0.0");

        // Oldest pending wait sec on wh_a must be strictly positive.
        String waitLinePrefix = "starrocks_fe_warehouse_query_queue_oldest_pending_wait_sec"
                + "{warehouse_id=\"101\", warehouse_name=\"wh_a\"} ";
        double waitSec = out.lines()
                .filter(l -> l.startsWith(waitLinePrefix))
                .mapToDouble(l -> Double.parseDouble(l.substring(waitLinePrefix.length()).trim()))
                .findFirst()
                .orElse(0.0);
        assertThat(waitSec).isGreaterThan(0.0);

        JsonMetricVisitor jsonVisitor = new JsonMetricVisitor("starrocks_fe");
        manager.collectWarehouseMetrics(jsonVisitor);
        String jsonOut = jsonVisitor.build();
        assertThat(jsonOut).contains("\"metric\":\"warehouse_query_queue_pending\"");
        assertThat(jsonOut).contains("\"warehouse_name\":\"wh_a\"");
        assertThat(jsonOut).contains("\"warehouse_name\":\"wh_b\"");
    }

    @Test
    public void testCrossThreadSnapshotSafetyWhileRequestWorkerMutates() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "2"));
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);

        TestEnv env = setupTestEnv(List.of(whA), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        AtomicBoolean stop = new AtomicBoolean(false);
        AtomicReference<Throwable> readerError = new AtomicReference<>();
        CountDownLatch readerStarted = new CountDownLatch(1);
        Thread readerThread = new Thread(() -> {
            readerStarted.countDown();
            while (!stop.get()) {
                try {
                    BaseSlotTracker tracker = manager.getSlotTracker(101L);
                    tracker.getCurrentCurrency();
                    tracker.getQueuePendingLength();
                    tracker.getNumAllocatedSlots();
                    tracker.getMaxRequiredSlots();
                    tracker.getSumRequiredSlots();
                    tracker.getMaxSlots();
                    tracker.getRemainSlots();
                    tracker.getEarliestQueryWaitTimeSecond();
                    tracker.getSlots();
                    manager.getSlots();
                    manager.collectWarehouseMetrics(new PrometheusMetricVisitor("starrocks_fe"));
                    whA.getWarehouseInfo();
                    whA.fetchResult();
                } catch (Throwable t) {
                    readerError.compareAndSet(null, t);
                    return;
                }
            }
        }, "snapshot-reader-test");
        readerThread.start();
        assertThat(readerStarted.await(2, TimeUnit.SECONDS)).isTrue();

        List<LogicalSlot> submitted = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            LogicalSlot slot = createSlot(101L, 1, 300_000L);
            submitted.add(slot);
            manager.requireSlotAsync(slot);
            if (i >= 2) {
                manager.releaseSlotAsync(101L, submitted.get(i - 2).getSlotId());
            }
        }
        for (LogicalSlot slot : submitted) {
            manager.releaseSlotAsync(101L, slot.getSlotId());
        }
        awaitUntil(() -> manager.getSlotTracker(101L).getCurrentCurrency() == 0
                && manager.getSlotTracker(101L).getQueuePendingLength() == 0);

        stop.set(true);
        readerThread.join(2000L);
        assertThat(readerError.get()).isNull();
    }

    @Test
    public void testIncrementalPendingAggregatesRemainExactAcrossMutationsAndBulkDrain() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1",
                WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "2000"));
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);

        TestEnv env = setupTestEnv(List.of(whA), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Occupy the sole running slot so subsequent slots remain pending.
        LogicalSlot running = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(running);
        awaitUntil(() -> env.rpcRequests.containsKey(running.getSlotId()));

        LogicalSlot p1 = createSlot(101L, 2, 300_000L);
        LogicalSlot p2 = createSlot(101L, 5, 300_000L);
        LogicalSlot p3 = createSlot(101L, 5, 300_000L);
        LogicalSlot p4 = createSlot(101L, 3, 300_000L);
        manager.requireSlotAsync(p1);
        manager.requireSlotAsync(p2);
        manager.requireSlotAsync(p3);
        manager.requireSlotAsync(p4);
        // Duplicate requireSlotAsync for an already-pending slot must not double-count aggregates.
        manager.requireSlotAsync(p2);

        BaseSlotTracker tracker = manager.getSlotTracker(101L);
        awaitUntil(() -> tracker.getQueuePendingLength() == 4);
        assertThat(tracker.getMaxRequiredSlots()).contains(5);
        assertThat(tracker.getSumRequiredSlots()).contains(15);
        assertThat(tracker.getEarliestQueryWaitTimeSecond()).isGreaterThanOrEqualTo(0.0);

        // Removing one of two max-size (5) slots keeps max at 5 and updates sum to 10.
        manager.releaseSlotAsync(101L, p2.getSlotId());
        awaitUntil(() -> tracker.getQueuePendingLength() == 3);
        assertThat(tracker.getMaxRequiredSlots()).contains(5);
        assertThat(tracker.getSumRequiredSlots()).contains(10);

        // Removing the second max-size (5) slot lowers max to 3 and updates sum to 5.
        manager.releaseSlotAsync(101L, p3.getSlotId());
        awaitUntil(() -> tracker.getQueuePendingLength() == 2);
        assertThat(tracker.getMaxRequiredSlots()).contains(3);
        assertThat(tracker.getSumRequiredSlots()).contains(5);

        // Enqueue a bulk backlog and drain via SUSPEND without quadratic RequestWorker stalls.
        for (int i = 0; i < 500; i++) {
            manager.requireSlotAsync(createSlot(101L, (i % 4) + 1, 300_000L));
        }
        awaitUntil(() -> tracker.getQueuePendingLength() == 502);
        assertThat(tracker.getMaxRequiredSlots()).contains(4);
        assertThat(tracker.getSumRequiredSlots()).contains(5 + 500 * 5 / 2);

        manager.onSuspendWarehouse(whA);
        awaitUntil(() -> tracker.getQueuePendingLength() == 0);
        assertThat(tracker.getMaxRequiredSlots()).isEmpty();
        assertThat(tracker.getSumRequiredSlots()).isEmpty();
        assertThat(tracker.getEarliestQueryWaitTimeSecond()).isEqualTo(0.0);
    }

    @Test
    public void testV2CategoryMetricsIsolatedAcrossWarehouses() throws Exception {
        Config.enable_query_queue_v2 = true;
        DefaultWarehouse defaultWh = new DefaultWarehouse(
                WarehouseManager.DEFAULT_WAREHOUSE_ID, WarehouseManager.DEFAULT_WAREHOUSE_NAME);
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));

        BackendResourceStat.getInstance().setNumCoresOfBe(WarehouseManager.DEFAULT_WAREHOUSE_ID, 1L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(202L, 21L, 64);

        TestEnv env = setupTestEnv(List.of(defaultWh, whA, whB), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Warm default_warehouse so baseline category min_slots gauge is initialized.
        LogicalSlot defaultSlot = createSlot(WarehouseManager.DEFAULT_WAREHOUSE_ID, 2, 300_000L);
        manager.requireSlotAsync(defaultSlot);
        awaitUntil(() -> env.rpcRequests.containsKey(defaultSlot.getSlotId()));
        manager.releaseSlotAsync(WarehouseManager.DEFAULT_WAREHOUSE_ID, defaultSlot.getSlotId());
        awaitUntil(() -> manager.getSlotTracker(WarehouseManager.DEFAULT_WAREHOUSE_ID).getCurrentCurrency() == 0);

        int defaultCategory7MinSlots = MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_SLOT_MIN_SLOTS.getMetric("7").getValue();
        long[] pendingBaseline = new long[8];
        for (int i = 0; i < 8; i++) {
            pendingBaseline[i] = MetricRepo.COUNTER_QUERY_QUEUE_CATEGORY_SLOT_PENDING
                    .getMetric(String.valueOf(i)).getValue();
        }

        // Queue a pending 4-slot query in whA.
        LogicalSlot runA = createSlot(101L, 2, 300_000L);
        LogicalSlot pendingA = createSlot(101L, 4, 300_000L);
        manager.requireSlotAsync(runA);
        awaitUntil(() -> env.rpcRequests.containsKey(runA.getSlotId()));
        manager.requireSlotAsync(pendingA);
        awaitUntil(() -> manager.getSlotTracker(101L).getQueuePendingLength() == 1);

        long pendingDeltaBeforeB = totalCategoryPending(pendingBaseline);
        assertThat(pendingDeltaBeforeB).isEqualTo(4L);

        // First query in whB initializes whB's WeightedRoundRobinQueue (64 cores).
        // It must NOT reset whA's pending counter or overwrite default_warehouse's min_slots gauge.
        LogicalSlot runB = createSlot(202L, 2, 300_000L);
        manager.requireSlotAsync(runB);
        awaitUntil(() -> env.rpcRequests.containsKey(runB.getSlotId()));

        assertThat(totalCategoryPending(pendingBaseline)).isEqualTo(4L);
        assertThat(MetricRepo.GAUGE_QUERY_QUEUE_CATEGORY_SLOT_MIN_SLOTS.getMetric("7").getValue())
                .isEqualTo(defaultCategory7MinSlots);

        // Cancelling whA's pending query must restore category pending counts cleanly (never negative).
        manager.onSuspendWarehouse(whA);
        awaitUntil(() -> manager.getSlotTracker(101L).getQueuePendingLength() == 0);
        for (int i = 0; i < 8; i++) {
            long val = MetricRepo.COUNTER_QUERY_QUEUE_CATEGORY_SLOT_PENDING
                    .getMetric(String.valueOf(i)).getValue();
            assertThat(val).isEqualTo(pendingBaseline[i]);
            assertThat(val).isGreaterThanOrEqualTo(0L);
        }
    }

    private static long totalCategoryPending(long[] baseline) {
        long delta = 0L;
        for (int i = 0; i < 8; i++) {
            delta += MetricRepo.COUNTER_QUERY_QUEUE_CATEGORY_SLOT_PENDING
                    .getMetric(String.valueOf(i)).getValue() - baseline[i];
        }
        return delta;
    }

    @Test
    public void testRequireSlotAfterSuspendFailsFastWithoutWaitingForTimeout() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of());
        ManagedWarehouse whB = createRunningWarehouse(202L, "wh_b", 2002L, Map.of());
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 8);
        BackendResourceStat.getInstance().setNumCoresOfBe(202L, 21L, 8);

        TestEnv env = setupTestEnv(List.of(whA, whB), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Suspend whA first, then submit an in-flight slot that raced past acquireComputeResource().
        ManagedWarehouse suspendedA = whA.withState(WarehouseState.SUSPENDED, FE_START_MS + 1000L);
        env.warehouses.put(101L, suspendedA);
        manager.onSuspendWarehouse(suspendedA);
        awaitUntil(() -> ((WarehouseSlotTracker) manager.getSlotTracker(101L)).isSuspended());

        LogicalSlot lateSlot = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(lateSlot);

        awaitUntil(() -> env.rpcRequests.containsKey(lateSlot.getSlotId()));
        assertThat(lateSlot.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(lateSlot.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(env.rpcRequests.get(lateSlot.getSlotId()).getStatus().getError_msgs())
                .anyMatch(msg -> msg.contains("has been suspended"));
        assertThat(manager.getSlotTracker(101L).getQueuePendingLength()).isZero();
        assertThat(getRequestFeSlotsFromBase(manager, FE_NAME)).doesNotContain(lateSlot);

        // whB continues allocating normally.
        LogicalSlot slotB = createSlot(202L, 1, 300_000L);
        manager.requireSlotAsync(slotB);
        awaitUntil(() -> env.rpcRequests.containsKey(slotB.getSlotId()));
        assertThat(env.rpcRequests.get(slotB.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
    }

    @Test
    public void testAlterWarehouseQueueLimitWakesQueuedSlotsImmediately() throws Exception {
        Config.enable_query_queue_v2 = true;
        ManagedWarehouse whA = createRunningWarehouse(101L, "wh_a", 1001L, Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        BackendResourceStat.getInstance().setNumCoresOfBe(101L, 11L, 16);

        TestEnv env = setupTestEnv(List.of(whA), List.of(), Map.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot running = createSlot(101L, 1, 300_000L);
        LogicalSlot queued = createSlot(101L, 1, 300_000L);
        manager.requireSlotAsync(running);
        awaitUntil(() -> env.rpcRequests.containsKey(running.getSlotId()));
        manager.requireSlotAsync(queued);
        awaitUntil(() -> manager.getSlotTracker(101L).getQueuePendingLength() == 1);

        // Alter concurrency limit from 1 to 2 and notify via onAlterWarehouse -> queued slot must wake immediately.
        ManagedWarehouse altered = whA.withProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "2"), null, FE_START_MS + 2000L);
        env.warehouses.put(101L, altered);
        manager.onAlterWarehouse(altered);

        awaitUntil(() -> env.rpcRequests.containsKey(queued.getSlotId()));
        assertThat(env.rpcRequests.get(queued.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
        assertThat(manager.getSlotTracker(101L).getCurrentCurrency()).isEqualTo(2);
        assertThat(manager.getSlotTracker(101L).getQueuePendingLength()).isZero();
    }

    @SuppressWarnings("unchecked")
    private static List<LogicalSlot> getRequestFeSlotsFromBase(BaseSlotManager manager, String feName)
            throws Exception {
        Field field = BaseSlotManager.class.getDeclaredField("requestFeNameToSlots");
        field.setAccessible(true);
        Map<String, Set<LogicalSlot>> map = (Map<String, Set<LogicalSlot>>) field.get(manager);
        Set<LogicalSlot> slots = map.get(feName);
        return slots == null ? List.of() : new ArrayList<>(slots);
    }

    private static ManagedWarehouse createRunningWarehouse(long id, String name, long wgId, Map<String, String> props) {
        return ManagedWarehouse.create(id, name, "", id * 10L, wgId, props, FE_START_MS);
    }

    private static ComputeNode healthyNode(long id, long warehouseId, long memUsedBytes, long memLimitBytes) {
        ComputeNode node = new ComputeNode(id, "127.0.0.1", 9050 + (int) id);
        node.setWarehouseId(warehouseId);
        node.setAlive(true);
        node.setMemLimitBytes(memLimitBytes);
        node.updateResourceUsage(0, memUsedBytes, 0);
        return node;
    }

    private static LogicalSlot createSlot(long warehouseId, int numPhysicalSlots, long pendingTimeoutMs) {
        return createSlot(warehouseId, LogicalSlot.ABSENT_GROUP_ID, numPhysicalSlots, pendingTimeoutMs);
    }

    private static LogicalSlot createSlot(long warehouseId, long groupId, int numPhysicalSlots, long pendingTimeoutMs) {
        long now = System.currentTimeMillis();
        return new LogicalSlot(UUIDUtil.genTUniqueId(), FE_NAME, warehouseId, groupId,
                numPhysicalSlots, now + pendingTimeoutMs, now + pendingTimeoutMs + 600_000L,
                FE_START_MS, 1, 1);
    }

    private static void awaitUntil(BooleanSupplier condition) throws InterruptedException {
        awaitUntil(condition, () -> "condition did not become true within timeout");
    }

    private static void awaitUntil(BooleanSupplier condition, Supplier<String> messageSupplier)
            throws InterruptedException {
        long deadlineMs = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadlineMs) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10L);
        }
        assertThat(condition.getAsBoolean()).withFailMessage(messageSupplier.get()).isTrue();
    }

    private TestEnv setupTestEnv(List<Warehouse> initialWarehouses,
                                 List<ComputeNode> computeNodes,
                                 Map<Long, ResourceGroup> resourceGroups) {
        TestEnv env = new TestEnv();
        for (Warehouse wh : initialWarehouses) {
            env.warehouses.put(wh.getId(), wh);
        }
        env.nodes.addAll(computeNodes);
        env.resourceGroups.putAll(resourceGroups);

        Frontend fe = new Frontend(com.starrocks.ha.FrontendNodeType.LEADER, FE_NAME, "127.0.0.1", 9010);
        fe.setRpcPort(9020);
        fe.setAlive(true);
        // Set startTime via Frontend replay/update so getStartTime() <= FE_START_MS (default is 0).

        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        Mockito.when(systemInfo.backendAndComputeNodeStream()).thenAnswer(inv -> env.nodes.stream());
        Mockito.when(systemInfo.getBackendOrComputeNode(Mockito.anyLong())).thenAnswer(inv -> {
            long nodeId = inv.getArgument(0);
            return env.nodes.stream().filter(n -> n.getId() == nodeId).findFirst().orElse(null);
        });

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getFeByName(FE_NAME)).thenReturn(fe);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfo);

        WarehouseManager warehouseMgr = new WarehouseManager() {
            @Override
            public List<Warehouse> getAllWarehouses() {
                return new ArrayList<>(env.warehouses.values());
            }

            @Override
            public Warehouse getWarehouseAllowNull(long warehouseId) {
                return env.warehouses.get(warehouseId);
            }

            @Override
            public Warehouse getWarehouse(long warehouseId) {
                return env.warehouses.get(warehouseId);
            }

            @Override
            public boolean warehouseExists(long warehouseId) {
                return env.warehouses.containsKey(warehouseId);
            }

            @Override
            public List<Long> getAllComputeNodeIds(long warehouseId) {
                List<Long> ids = new ArrayList<>();
                for (ComputeNode node : env.nodes) {
                    if (node.getWarehouseId() == warehouseId) {
                        ids.add(node.getId());
                    }
                }
                return ids;
            }
        };

        ResourceGroupMgr resourceGroupMgr = Mockito.mock(ResourceGroupMgr.class);
        Mockito.when(resourceGroupMgr.getResourceGroup(Mockito.anyLong())).thenAnswer(inv -> {
            long id = inv.getArgument(0);
            return env.resourceGroups.get(id);
        });

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(warehouseMgr);
        Mockito.when(gsm.getResourceGroupMgr()).thenReturn(resourceGroupMgr);
        Mockito.when(gsm.getSlotManager()).thenAnswer(inv -> env.slotManager);

        new MockUp<RunMode>() {
            @Mock
            public RunMode getCurrentRunMode() {
                return RunMode.SHARED_DATA;
            }

            @Mock
            public boolean isSharedDataMode() {
                return true;
            }

            @Mock
            public boolean isSharedNothingMode() {
                return false;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return gsm;
            }

            @Mock
            public boolean isCheckpointThread() {
                return false;
            }
        };

        ThriftConnectionPool.frontendPool = new ThriftConnectionPool<FrontendService.Client>(
                "FrontendService", new GenericKeyedObjectPoolConfig(), 5000, 0) {
            @Override
            public FrontendService.Client borrowObject(TNetworkAddress address, int timeoutMs) {
                return new FrontendService.Client(null) {
                    @Override
                    public TFinishSlotRequirementResponse finishSlotRequirement(TFinishSlotRequirementRequest req)
                            throws TException {
                        env.rpcRequests.put(req.getSlot_id(), req);
                        TFinishSlotRequirementResponse resp = new TFinishSlotRequirementResponse();
                        resp.setStatus(new TStatus(TStatusCode.OK));
                        return resp;
                    }
                };
            }

            @Override
            public void returnObject(TNetworkAddress address, FrontendService.Client object) {
            }

            @Override
            public void invalidateObject(TNetworkAddress address, FrontendService.Client object) {
            }
        };

        return env;
    }

    private static final class TestEnv {
        private final Map<Long, Warehouse> warehouses = new ConcurrentHashMap<>();
        private final List<ComputeNode> nodes = new CopyOnWriteArrayList<>();
        private final Map<Long, ResourceGroup> resourceGroups = new ConcurrentHashMap<>();
        private final Map<TUniqueId, TFinishSlotRequirementRequest> rpcRequests = new ConcurrentHashMap<>();
        private volatile BaseSlotManager slotManager;

        private void setSlotManager(BaseSlotManager slotManager) {
            this.slotManager = slotManager;
        }
    }
}
