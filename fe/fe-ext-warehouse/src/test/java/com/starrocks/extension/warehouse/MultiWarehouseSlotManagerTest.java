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
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.dag.JobSpec;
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
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TFinishSlotRequirementRequest;
import com.starrocks.thrift.TFinishSlotRequirementResponse;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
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
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    private boolean prevEnableQueryQueueSelect;
    private boolean prevEnableQueryQueueLoad;
    private boolean prevEnableQueryQueueStatistic;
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
        prevEnableQueryQueueSelect = GlobalVariable.isEnableQueryQueueSelect();
        prevEnableQueryQueueLoad = GlobalVariable.isEnableQueryQueueLoad();
        prevEnableQueryQueueStatistic = GlobalVariable.isEnableQueryQueueStatistic();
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

        GlobalVariable.setEnableQueryQueueSelect(prevEnableQueryQueueSelect);
        GlobalVariable.setEnableQueryQueueLoad(prevEnableQueryQueueLoad);
        GlobalVariable.setEnableQueryQueueStatistic(prevEnableQueryQueueStatistic);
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

    @Test
    public void testDualConcurrencyLimitsAndRotatingCursorFairness() throws Exception {
        Config.enable_query_queue_v2 = true;
        long whId = 501L;
        long wgBase = 5001L;
        long wgBurst = 5002L;

        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_dual",
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "30"),
                new CNGroupMeta(5101L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                        Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20")),
                new CNGroupMeta(5102L, "cg_burst_1", wgBurst, true, FE_START_MS + 1,
                        Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20")));

        List<ComputeNode> nodes = List.of(
                healthyCNGroupNode(101L, whId, wgBase, 32, 10 * GB, 100 * GB, 100),
                healthyCNGroupNode(102L, whId, wgBase, 32, 10 * GB, 100 * GB, 100),
                healthyCNGroupNode(201L, whId, wgBurst, 32, 10 * GB, 100 * GB, 100),
                healthyCNGroupNode(202L, whId, wgBurst, 32, 10 * GB, 100 * GB, 100));

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), nodes);
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Part A: 15 running on cg_base, 12 running on cg_burst_1 (total 27).
        // Submitting 5 more on each group must admit EXACTLY 3 (never exceeding whCap=30 or cgCap=20).
        List<LogicalSlot> baseRunning = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            LogicalSlot s = createSlotForWG(whId, wgBase, 1, 300_000L);
            baseRunning.add(s);
            manager.requireSlotAsync(s);
        }
        List<LogicalSlot> burstRunning = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            LogicalSlot s = createSlotForWG(whId, wgBurst, 1, 300_000L);
            burstRunning.add(s);
            manager.requireSlotAsync(s);
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 27
                && baseRunning.stream().allMatch(s -> env.rpcRequests.containsKey(s.getSlotId()))
                && burstRunning.stream().allMatch(s -> env.rpcRequests.containsKey(s.getSlotId())));

        List<LogicalSlot> extraBase = new ArrayList<>();
        List<LogicalSlot> extraBurst = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            LogicalSlot sb = createSlotForWG(whId, wgBase, 1, 300_000L);
            LogicalSlot su = createSlotForWG(whId, wgBurst, 1, 300_000L);
            extraBase.add(sb);
            extraBurst.add(su);
            manager.requireSlotAsync(sb);
            manager.requireSlotAsync(su);
        }

        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 30
                && manager.getSlotTracker(whId).getQueuePendingLength() == 7);

        TCNGroupLoadInfo baseLoadA = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase);
        TCNGroupLoadInfo burstLoadA = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst);
        assertThat(baseLoadA.getRunning_queries() + burstLoadA.getRunning_queries()).isEqualTo(30);
        assertThat(baseLoadA.getRunning_queries()).isLessThanOrEqualTo(20);
        assertThat(burstLoadA.getRunning_queries()).isLessThanOrEqualTo(20);

        // Rotating cursor fairness: releasing 2 running slots one-by-one gives each group an admission turn.
        int burstBeforeTurn = burstLoadA.getRunning_queries();
        manager.releaseSlotAsync(whId, baseRunning.remove(0).getSlotId());
        awaitUntil(() -> manager.getSlotTracker(whId).getQueuePendingLength() == 6
                && manager.getSlotTracker(whId).getCurrentCurrency() == 30);
        int baseAfterTurn1 = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase).getRunning_queries();
        int burstAfterTurn1 = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getRunning_queries();
        // Released from base (-1), so if burst got the slot burst incremented by +1; otherwise base stayed same.
        boolean burstAdmittedOnTurn1 = (burstAfterTurn1 == burstBeforeTurn + 1);

        manager.releaseSlotAsync(whId, burstRunning.remove(0).getSlotId());
        awaitUntil(() -> manager.getSlotTracker(whId).getQueuePendingLength() == 5
                && manager.getSlotTracker(whId).getCurrentCurrency() == 30);
        int baseAfterTurn2 = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase).getRunning_queries();
        int burstAfterTurn2 = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getRunning_queries();
        if (burstAdmittedOnTurn1) {
            // Next turn must rotate back to base.
            assertThat(baseAfterTurn2).isEqualTo(baseAfterTurn1 + 1);
            assertThat(burstAfterTurn2).isEqualTo(burstAfterTurn1 - 1);
        } else {
            // Next turn must rotate to burst.
            assertThat(burstAfterTurn2).isEqualTo(burstAfterTurn1);
            assertThat(baseAfterTurn2).isEqualTo(baseAfterTurn1);
        }

        // Release all slots to reset for Part B.
        for (LogicalSlot s : manager.getSlotTracker(whId).getSlots()) {
            manager.releaseSlotAsync(whId, s.getSlotId());
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 0
                && manager.getSlotTracker(whId).getQueuePendingLength() == 0);

        // Part B: 19 running on cg_base, 0 on cg_burst_1.
        // Submitting 5 on cg_base admits EXACTLY 1 (hits cgCap=20, 4 pending), then submitting 15 on cg_burst_1
        // admits EXACTLY 10 (hits whCap=30, 5 pending).
        for (int i = 0; i < 19; i++) {
            manager.requireSlotAsync(createSlotForWG(whId, wgBase, 1, 300_000L));
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 19);

        for (int i = 0; i < 5; i++) {
            manager.requireSlotAsync(createSlotForWG(whId, wgBase, 1, 300_000L));
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 20
                && manager.getSlotTracker(whId).getQueuePendingLength() == 4);

        for (int i = 0; i < 15; i++) {
            manager.requireSlotAsync(createSlotForWG(whId, wgBurst, 1, 300_000L));
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 30
                && manager.getSlotTracker(whId).getQueuePendingLength() == 9);

        TCNGroupLoadInfo baseLoadB = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase);
        TCNGroupLoadInfo burstLoadB = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst);
        assertThat(baseLoadB.getRunning_queries()).isEqualTo(20);
        assertThat(baseLoadB.getPending_queries()).isEqualTo(4);
        assertThat(burstLoadB.getRunning_queries()).isEqualTo(10);
        assertThat(burstLoadB.getPending_queries()).isEqualTo(5);
    }

    @Test
    public void testGlobalConcurrencyLimitAppliesPerCNGroupAndWarehouseWideMaxQueued() throws Exception {
        Config.enable_query_queue_v2 = true;
        GlobalVariable.setQueryQueueConcurrencyLimit(2);

        long whId = 502L;
        long wgBase = 5011L;
        long wgBurst = 5012L;

        // Neither CNGroup nor warehouse sets query_queue_concurrency_limit -> global=2 applies per group (2 + 2 = 4).
        // Warehouse-wide query_queue_max_queued_queries = 3.
        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_global_limit",
                Map.of(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "3"),
                new CNGroupMeta(5111L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS, Map.of()),
                new CNGroupMeta(5112L, "cg_burst_1", wgBurst, true, FE_START_MS + 1, Map.of()));

        List<ComputeNode> nodes = List.of(
                healthyCNGroupNode(111L, whId, wgBase, 16, 10 * GB, 100 * GB, 100),
                healthyCNGroupNode(211L, whId, wgBurst, 16, 10 * GB, 100 * GB, 100));

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), nodes);
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        // Fill 2 running slots on base and 2 running slots on burst (4 running total: N -> 2N scaling).
        for (int i = 0; i < 2; i++) {
            LogicalSlot sb = createSlotForWG(whId, wgBase, 1, 300_000L);
            manager.requireSlotAsync(sb);
            awaitUntil(() -> env.rpcRequests.containsKey(sb.getSlotId()));
            LogicalSlot su = createSlotForWG(whId, wgBurst, 1, 300_000L);
            manager.requireSlotAsync(su);
            awaitUntil(() -> env.rpcRequests.containsKey(su.getSlotId()));
        }
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 4);

        // Queue 1 pending on base and 1 pending on burst (total 2 pending).
        manager.requireSlotAsync(createSlotForWG(whId, wgBase, 1, 300_000L));
        manager.requireSlotAsync(createSlotForWG(whId, wgBurst, 1, 300_000L));
        awaitUntil(() -> manager.getSlotTracker(whId).getQueuePendingLength() == 2);

        TCNGroupLoadInfo baseLoad = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase);
        TCNGroupLoadInfo burstLoad = findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst);
        assertThat(baseLoad.getRunning_queries()).isEqualTo(2);
        assertThat(baseLoad.getPending_queries()).isEqualTo(1);
        assertThat(burstLoad.getRunning_queries()).isEqualTo(2);
        assertThat(burstLoad.getPending_queries()).isEqualTo(1);

        // 3rd pending slot (on base) succeeds, hitting warehouse-wide max_queued_queries=3.
        LogicalSlot thirdPending = createSlotForWG(whId, wgBase, 1, 300_000L);
        manager.requireSlotAsync(thirdPending);
        awaitUntil(() -> manager.getSlotTracker(whId).getQueuePendingLength() == 3);

        // 4th pending slot (on burst) must be rejected because warehouse-wide pending == 3.
        LogicalSlot rejectedOverMaxQueued = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(rejectedOverMaxQueued);
        awaitUntil(() -> env.rpcRequests.containsKey(rejectedOverMaxQueued.getSlotId()));
        assertThat(rejectedOverMaxQueued.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(rejectedOverMaxQueued.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(manager.getSlotTracker(whId).getQueuePendingLength()).isEqualTo(3);

        // Warehouse-only concurrency limit (CNGroup unset, whCap=3, global=10) caps whole warehouse at 3.
        GlobalVariable.setQueryQueueConcurrencyLimit(10);
        long whOnlyCapId = 503L;
        long wgBase2 = 5021L;
        long wgBurst2 = 5022L;
        ManagedWarehouse whOnlyCap = createMultiCNGroupWarehouse(whOnlyCapId, "wh_only_cap",
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "3"),
                new CNGroupMeta(5121L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase2, true, FE_START_MS, Map.of()),
                new CNGroupMeta(5122L, "cg_burst_1", wgBurst2, true, FE_START_MS + 1, Map.of()));
        env.warehouses.put(whOnlyCapId, whOnlyCap);
        env.nodes.add(healthyCNGroupNode(121L, whOnlyCapId, wgBase2, 16, 10 * GB, 100 * GB, 100));
        env.nodes.add(healthyCNGroupNode(221L, whOnlyCapId, wgBurst2, 16, 10 * GB, 100 * GB, 100));
        manager.onCreateWarehouse(whOnlyCap);

        for (int i = 0; i < 4; i++) {
            manager.requireSlotAsync(createSlotForWG(whOnlyCapId, wgBase2, 1, 300_000L));
            manager.requireSlotAsync(createSlotForWG(whOnlyCapId, wgBurst2, 1, 300_000L));
        }
        awaitUntil(() -> manager.getSlotTracker(whOnlyCapId).getCurrentCurrency() == 3
                && manager.getSlotTracker(whOnlyCapId).getQueuePendingLength() == 5);
    }

    @Test
    public void testIsEnableQueryQueueAutoAdmissionAndSessionOptOut() {
        Config.enable_query_queue_v2 = true;
        GlobalVariable.setEnableQueryQueueSelect(false);
        GlobalVariable.setEnableQueryQueueLoad(false);
        GlobalVariable.setEnableQueryQueueStatistic(false);

        long singleWhId = 504L;
        long multiWhId = 505L;
        ManagedWarehouse singleWh = createRunningWarehouse(singleWhId, "wh_single", 5041L, Map.of());
        ManagedWarehouse multiWh = createMultiCNGroupWarehouse(multiWhId, "wh_multi_auto", Map.of(),
                new CNGroupMeta(5151L, CNGroupMeta.DEFAULT_CNGROUP_NAME, 5051L, true, FE_START_MS, Map.of()),
                new CNGroupMeta(5152L, "cg_burst_1", 5052L, true, FE_START_MS + 1, Map.of()));

        TestEnv env = setupMultiCNGroupTestEnv(List.of(singleWh, multiWh), List.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);

        JobSpec selectJob = Mockito.mock(JobSpec.class);
        Mockito.when(selectJob.isStatisticsJob()).thenReturn(false);
        Mockito.when(selectJob.isLoadType()).thenReturn(false);
        Mockito.when(selectJob.getComputeResource()).thenReturn(WarehouseManager.DEFAULT_RESOURCE);

        JobSpec loadJob = Mockito.mock(JobSpec.class);
        Mockito.when(loadJob.isStatisticsJob()).thenReturn(false);
        Mockito.when(loadJob.isLoadType()).thenReturn(true);
        Mockito.when(loadJob.getComputeResource()).thenReturn(WarehouseManager.DEFAULT_RESOURCE);

        JobSpec statsJob = Mockito.mock(JobSpec.class);
        Mockito.when(statsJob.isStatisticsJob()).thenReturn(true);
        Mockito.when(statsJob.isLoadType()).thenReturn(false);
        Mockito.when(statsJob.getComputeResource()).thenReturn(WarehouseManager.DEFAULT_RESOURCE);

        ConnectContext multiCtx = new ConnectContext();
        multiCtx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        multiCtx.getSessionVariable().setWarehouseName("wh_multi_auto");
        multiCtx.getSessionVariable().setEnableQueryQueue(true);

        // SELECT on multi-CNGroup warehouse auto-enables query queue even when global select flag is false.
        assertThat(manager.isEnableQueryQueue(multiCtx, selectJob)).isTrue();
        // Load & statistics still follow global flags.
        assertThat(manager.isEnableQueryQueue(multiCtx, loadJob)).isFalse();
        assertThat(manager.isEnableQueryQueue(multiCtx, statsJob)).isFalse();

        // Session opt-out (SET enable_query_queue = false) must still disable queue on multi-CNGroup warehouse.
        multiCtx.getSessionVariable().setEnableQueryQueue(false);
        assertThat(manager.isEnableQueryQueue(multiCtx, selectJob)).isFalse();

        // Single-CNGroup warehouse obeys global enable_query_queue_select.
        ConnectContext singleCtx = new ConnectContext();
        singleCtx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        singleCtx.getSessionVariable().setWarehouseName("wh_single");
        singleCtx.getSessionVariable().setEnableQueryQueue(true);
        assertThat(manager.isEnableQueryQueue(singleCtx, selectJob)).isFalse();

        GlobalVariable.setEnableQueryQueueSelect(true);
        assertThat(manager.isEnableQueryQueue(singleCtx, selectJob)).isTrue();
    }

    @Test
    public void testDisableCNGroupDrainsAndDropCNGroupClearsMemoryGateHoldAndRejectsUnknown() throws Exception {
        Config.enable_query_queue_v2 = true;
        long whId = 506L;
        long wgBase = 5061L;
        long wgBurst = 5062L;

        CNGroupMeta baseMeta = new CNGroupMeta(5161L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "2"));
        CNGroupMeta burstMeta = new CNGroupMeta(5162L, "cg_burst_1", wgBurst, true, FE_START_MS + 1,
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_drain",
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.80"),
                baseMeta, burstMeta);

        ComputeNode cnBase = healthyCNGroupNode(161L, whId, wgBase, 16, 20 * GB, 100 * GB, 100);
        ComputeNode cnBurst = healthyCNGroupNode(261L, whId, wgBurst, 16, 20 * GB, 100 * GB, 100);

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), List.of(cnBase, cnBurst));
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = Mockito.spy(track(new MultiWarehouseSlotManager(monitor)));
        env.setSlotManager(manager);
        manager.doStart();

        // Submit 1 running + 1 pending on cg_burst_1 (cgCap=1).
        LogicalSlot burstRunning = createSlotForWG(whId, wgBurst, 1, 300_000L);
        LogicalSlot burstPending = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(burstRunning);
        awaitUntil(() -> env.rpcRequests.containsKey(burstRunning.getSlotId()));
        manager.requireSlotAsync(burstPending);
        awaitUntil(() -> findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getPending_queries() == 1);

        // DISABLE cg_burst_1 -> must NOT cancel running or pending slots.
        ManagedWarehouse disabledWh = wh.withCNGroupEnabled("cg_burst_1", false, FE_START_MS + 1000L);
        env.warehouses.put(whId, disabledWh);
        manager.onDisableCNGroup(disabledWh, disabledWh.getCNGroupByName("cg_burst_1"));

        // An already-routed slot arriving right after DISABLE must still be accepted (drain).
        LogicalSlot lateRouted = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(lateRouted);
        awaitUntil(() -> findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getPending_queries() == 2);
        assertThat(burstRunning.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(burstPending.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(lateRouted.getState()).isEqualTo(LogicalSlot.State.REQUIRING);

        // Drain burstRunning -> burstPending admits -> release burstPending -> lateRouted admits!
        manager.releaseSlotAsync(whId, burstRunning.getSlotId());
        awaitUntil(() -> env.rpcRequests.containsKey(burstPending.getSlotId()));
        assertThat(env.rpcRequests.get(burstPending.getSlotId()).getStatus().getStatus_code()).isEqualTo(TStatusCode.OK);

        manager.releaseSlotAsync(whId, burstPending.getSlotId());
        awaitUntil(() -> env.rpcRequests.containsKey(lateRouted.getSlotId()));
        assertThat(env.rpcRequests.get(lateRouted.getSlotId()).getStatus().getStatus_code()).isEqualTo(TStatusCode.OK);
        manager.releaseSlotAsync(whId, lateRouted.getSlotId());
        awaitUntil(() -> findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getRunning_queries() == 0);

        // Re-enable cg_burst_1 with cgCap=2 and test asymmetric memory pressure isolation.
        ManagedWarehouse reenabledWh = disabledWh
                .withCNGroupEnabled("cg_burst_1", true, FE_START_MS + 2000L)
                .withAlteredCNGroup("cg_burst_1",
                        Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "2"), null, FE_START_MS + 2001L);
        env.warehouses.put(whId, reenabledWh);
        manager.onEnableCNGroup(reenabledWh, reenabledWh.getCNGroupByName("cg_burst_1"));

        // Occupy 1 slot on each group so memory gate blocks 2nd slot (non-idle).
        LogicalSlot baseRun1 = createSlotForWG(whId, wgBase, 1, 300_000L);
        LogicalSlot burstRun1 = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(baseRun1);
        manager.requireSlotAsync(burstRun1);
        awaitUntil(() -> env.rpcRequests.containsKey(baseRun1.getSlotId())
                && env.rpcRequests.containsKey(burstRun1.getSlotId()));

        // Push both groups to 95% memory (> 0.80 limit) and submit 1 pending slot to each.
        cnBase.updateResourceUsage(1, 95 * GB, 500);
        cnBurst.updateResourceUsage(1, 95 * GB, 500);
        LogicalSlot baseMemHeld = createSlotForWG(whId, wgBase, 1, 300_000L);
        LogicalSlot burstMemHeld = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(baseMemHeld);
        manager.requireSlotAsync(burstMemHeld);
        awaitUntil(() -> findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase).getPending_queries() == 1
                && findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBurst).getPending_queries() == 1);
        assertThat(baseMemHeld.getState()).isEqualTo(LogicalSlot.State.REQUIRING);
        assertThat(burstMemHeld.getState()).isEqualTo(LogicalSlot.State.REQUIRING);

        // Drop ONLY cg_burst_1 memory to 20% and notify resource usage update -> cg_burst_1 wakes while cg_base stays held.
        cnBurst.updateResourceUsage(1, 20 * GB, 100);
        monitor.notifyResourceUsageUpdate();
        awaitUntil(() -> env.rpcRequests.containsKey(burstMemHeld.getSlotId()));
        assertThat(burstMemHeld.getState()).isEqualTo(LogicalSlot.State.ALLOCATED);
        assertThat(baseMemHeld.getState()).isEqualTo(LogicalSlot.State.REQUIRING);

        // Hold burst again and drop cg_burst_1 -> clearHeldByMemoryGate(whId, wgBurst) called, unknown group fails fast.
        manager.onQueryHeldByMemoryGate(whId, wgBurst);
        ManagedWarehouse afterDropWh = reenabledWh.withDroppedCNGroup("cg_burst_1", FE_START_MS + 3000L);
        env.warehouses.put(whId, afterDropWh);
        manager.onDropCNGroup(afterDropWh, burstMeta);
        awaitUntil(() -> findLoadInfoAllowNull(manager.getCNGroupLoadInfos(whId), wgBurst) == null);
        Mockito.verify(manager, Mockito.timeout(5000).atLeastOnce()).clearHeldByMemoryGate(whId, wgBurst);

        // While warehouse still has baseMemHeld active (or with a 2nd surviving group), targeting dropped wgBurst fails fast.
        ManagedWarehouse withAnotherBurst = afterDropWh.withAddedCNGroup(
                new CNGroupMeta(5163L, "cg_burst_2", 5063L, true, FE_START_MS + 3500L, Map.of()),
                FE_START_MS + 3500L);
        env.warehouses.put(whId, withAnotherBurst);
        manager.onCreateCNGroup(withAnotherBurst, withAnotherBurst.getCNGroupByName("cg_burst_2"));

        LogicalSlot unknownGroupSlot = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(unknownGroupSlot);
        awaitUntil(() -> env.rpcRequests.containsKey(unknownGroupSlot.getSlotId()));
        assertThat(unknownGroupSlot.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        TStatus unknownStatus = env.rpcRequests.get(unknownGroupSlot.getSlotId()).getStatus();
        assertThat(unknownStatus.getStatus_code()).isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(unknownStatus.getError_msgs()).anySatisfy(msg -> assertThat(msg).contains(String.valueOf(wgBurst)));
    }

    @Test
    public void testZeroNodeAndDisabledCNGroupsReportZeroEffectiveSlotsAndNinePrometheusGauges() throws Exception {
        Config.enable_query_queue_v2 = true;
        long whId = 507L;
        long wgBase = 5071L;
        long wgZero = 5072L;
        long wgDisabled = 5073L;

        CNGroupMeta baseMeta = new CNGroupMeta(5171L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "1"));
        CNGroupMeta zeroMeta = new CNGroupMeta(5172L, "cg_burst_zero", wgZero, true, FE_START_MS + 1, Map.of());
        CNGroupMeta disabledMeta = new CNGroupMeta(5173L, "cg_burst_disabled", wgDisabled, false, FE_START_MS + 2,
                FE_START_MS + 2, FE_START_MS + 2, "", Map.of());

        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_metrics", Map.of(),
                baseMeta, zeroMeta, disabledMeta);

        // BackendResourceStat fallback exists for whId, so V2 internal queue stays valid for 0-node burst group,
        // while external metrics/loadInfos MUST report 0 max_slots and 0 remain_slots!
        BackendResourceStat.getInstance().setNumCoresOfBe(whId, 171L, 8);
        List<ComputeNode> nodes = List.of(
                healthyCNGroupNode(171L, whId, wgBase, 8, 40 * GB, 100 * GB, 450),
                healthyCNGroupNode(172L, whId, wgBase, 8, 25 * GB, 100 * GB, 300),
                // wgZero has 0 alive nodes
                healthyCNGroupNode(371L, whId, wgDisabled, 8, 15 * GB, 100 * GB, 120),
                healthyCNGroupNode(372L, whId, wgDisabled, 8, 10 * GB, 100 * GB, 80));

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), nodes);
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        manager.setLoadSyncAgeMsSupplier(() -> 1234L);
        env.setSlotManager(manager);
        manager.doStart();

        LogicalSlot runningBase = createSlotForWG(whId, wgBase, 2, 300_000L);
        LogicalSlot pendingBase = createSlotForWG(whId, wgBase, 1, 300_000L);
        manager.requireSlotAsync(runningBase);
        awaitUntil(() -> env.rpcRequests.containsKey(runningBase.getSlotId()));
        manager.requireSlotAsync(pendingBase);
        awaitUntil(() -> findLoadInfo(manager.getCNGroupLoadInfos(whId), wgBase).getPending_queries() == 1);

        Thread.sleep(25L);

        // Verify TCNGroupLoadInfo values.
        List<TCNGroupLoadInfo> loadInfos = manager.getCNGroupLoadInfos(whId);
        assertThat(loadInfos).hasSize(3);

        TCNGroupLoadInfo baseInfo = findLoadInfo(loadInfos, wgBase);
        assertThat(baseInfo.getCngroup_id()).isEqualTo(5171L);
        assertThat(baseInfo.getAlive_nodes()).isEqualTo(2);
        assertThat(baseInfo.getMax_slots()).isEqualTo(16);
        assertThat(baseInfo.getAllocated_slots()).isEqualTo(2);
        assertThat(baseInfo.getRunning_queries()).isEqualTo(1);
        assertThat(baseInfo.getPending_queries()).isEqualTo(1);
        assertThat(baseInfo.getMax_cpu_used_permille()).isEqualTo(450);
        assertThat(baseInfo.getMax_mem_used_pct()).isEqualTo(0.4);

        TCNGroupLoadInfo zeroInfo = findLoadInfo(loadInfos, wgZero);
        assertThat(zeroInfo.getCngroup_id()).isEqualTo(5172L);
        assertThat(zeroInfo.getAlive_nodes()).isEqualTo(0);
        assertThat(zeroInfo.getMax_slots()).isEqualTo(0);
        assertThat(zeroInfo.getAllocated_slots()).isEqualTo(0);

        TCNGroupLoadInfo disabledInfo = findLoadInfo(loadInfos, wgDisabled);
        assertThat(disabledInfo.getCngroup_id()).isEqualTo(5173L);
        assertThat(disabledInfo.getAlive_nodes()).isEqualTo(2);
        assertThat(disabledInfo.getMax_slots()).isEqualTo(0);

        // Warehouse-level aggregates must NOT be inflated by 0-node or disabled groups.
        BaseSlotTracker whTracker = manager.getSlotTracker(whId);
        assertThat(whTracker.getMaxSlots()).contains(16);
        assertThat(whTracker.getRemainSlots()).contains(14);

        // Verify all 9 cngroup_* Prometheus gauges with exact 5 labels.
        PrometheusMetricVisitor visitor = new PrometheusMetricVisitor("starrocks_fe");
        manager.collectWarehouseMetrics(visitor);
        String out = visitor.build();

        String baseLabels = "{warehouse_id=\"507\", warehouse_name=\"wh_metrics\", "
                + "cngroup_id=\"5171\", cngroup_name=\"default_cngroup\", worker_group_id=\"5071\"}";
        String zeroLabels = "{warehouse_id=\"507\", warehouse_name=\"wh_metrics\", "
                + "cngroup_id=\"5172\", cngroup_name=\"cg_burst_zero\", worker_group_id=\"5072\"}";
        String disabledLabels = "{warehouse_id=\"507\", warehouse_name=\"wh_metrics\", "
                + "cngroup_id=\"5173\", cngroup_name=\"cg_burst_disabled\", worker_group_id=\"5073\"}";

        assertThat(out).contains("starrocks_fe_cngroup_query_queue_pending" + baseLabels + " 1");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_running" + baseLabels + " 1");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_max_slots" + baseLabels + " 16");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_remain_slots" + baseLabels + " 14");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_oldest_pending_wait_sec" + baseLabels + " ");
        assertThat(out).contains("starrocks_fe_cngroup_alive_nodes" + baseLabels + " 2");
        assertThat(out).contains("starrocks_fe_cngroup_max_cpu_used_permille" + baseLabels + " 450");
        assertThat(out).contains("starrocks_fe_cngroup_max_mem_used_pct" + baseLabels + " 0.4");
        assertThat(out).contains("starrocks_fe_cngroup_load_sync_age_ms" + baseLabels + " 1234");

        assertThat(out).contains("starrocks_fe_cngroup_query_queue_max_slots" + zeroLabels + " 0");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_remain_slots" + zeroLabels + " 0");
        assertThat(out).contains("starrocks_fe_cngroup_alive_nodes" + zeroLabels + " 0");
        assertThat(out).contains("starrocks_fe_cngroup_load_sync_age_ms" + zeroLabels + " 1234");

        assertThat(out).contains("starrocks_fe_cngroup_query_queue_max_slots" + disabledLabels + " 0");
        assertThat(out).contains("starrocks_fe_cngroup_query_queue_remain_slots" + disabledLabels + " 0");
        assertThat(out).contains("starrocks_fe_cngroup_alive_nodes" + disabledLabels + " 2");
        assertThat(out).contains("starrocks_fe_cngroup_max_cpu_used_permille" + disabledLabels + " 120");
        assertThat(out).contains("starrocks_fe_cngroup_max_mem_used_pct" + disabledLabels + " 0.15");
        assertThat(out).contains("starrocks_fe_cngroup_load_sync_age_ms" + disabledLabels + " 1234");
    }

    @Test
    public void testPerCNGroupLimitPrecedence() {
        Config.enable_query_queue_v2 = true;
        GlobalVariable.setQueryQueueMemUsedPctLimit(0.90);
        GlobalVariable.setQueryQueueConcurrencyLimit(50);

        long whId = 508L;
        long wgBase = 5081L;
        long wgBurst = 5082L;
        long whNoOverrideId = 509L;
        long wgPlain = 5091L;

        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_prec",
                Map.of(
                        WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.75",
                        WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "30"),
                new CNGroupMeta(5181L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                        Map.of(
                                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.55",
                                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "12")),
                new CNGroupMeta(5182L, "cg_burst_1", wgBurst, true, FE_START_MS + 1, Map.of()));
        ManagedWarehouse whPlain = createRunningWarehouse(whNoOverrideId, "wh_plain", wgPlain, Map.of());

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh, whPlain), List.of());
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);

        // CNGroup -> Warehouse -> Global
        assertThat(manager.getQueryQueueMemUsedPctLimit(whId, wgBase)).isEqualTo(0.55);
        assertThat(manager.getQueryQueueMemUsedPctLimit(whId, wgBurst)).isEqualTo(0.75);
        assertThat(manager.getQueryQueueMemUsedPctLimit(whNoOverrideId, wgPlain)).isEqualTo(0.90);

        assertThat(manager.getQueryQueueConcurrencyLimit(whId, wgBase)).isEqualTo(12);
        assertThat(manager.getQueryQueueConcurrencyLimit(whId, wgBurst)).isEqualTo(30);
        assertThat(manager.getQueryQueueConcurrencyLimit(whNoOverrideId, wgPlain)).isEqualTo(50);

        // Under V1, all overrides fall back to global.
        Config.enable_query_queue_v2 = false;
        assertThat(manager.getQueryQueueMemUsedPctLimit(whId, wgBase)).isEqualTo(0.90);
        assertThat(manager.getQueryQueueConcurrencyLimit(whId, wgBase)).isEqualTo(50);
    }

    @Test
    public void testSingleRoundDualGroupCapAndMultiGroupSuspendAndFrontendDeadFanOut() throws Exception {
        Config.enable_query_queue_v2 = true;
        long whId = 510L;
        long wgBase = 5101L;
        long wgBurst = 5102L;

        // whCap = 25, cgCap = 20 on both groups.
        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_round_fanout",
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "25"),
                new CNGroupMeta(5201L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                        Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20")),
                new CNGroupMeta(5202L, "cg_burst_1", wgBurst, true, FE_START_MS + 1,
                        Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20")));

        List<ComputeNode> nodes = List.of(
                healthyCNGroupNode(181L, whId, wgBase, 32, 10 * GB, 100 * GB, 100),
                healthyCNGroupNode(281L, whId, wgBurst, 32, 10 * GB, 100 * GB, 100));

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), nodes);
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = Mockito.spy(track(new MultiWarehouseSlotManager(monitor)));
        env.setSlotManager(manager);

        // Exercise single-round WarehouseSlotTracker.peakSlotsToAllocate() directly on both groups:
        // 18 running on base + 0 on burst, then 5 pending on base and 10 pending on burst in ONE round.
        WarehouseSlotTracker directTracker = new WarehouseSlotTracker(manager, monitor, wh);
        manager.putSlotTrackerForTesting(whId, directTracker);
        for (int i = 0; i < 18; i++) {
            LogicalSlot s = createSlotForWG(whId, wgBase, 1, 300_000L);
            assertThat(directTracker.requireSlot(s)).isTrue();
            directTracker.allocateSlot(s);
        }
        for (int i = 0; i < 5; i++) {
            assertThat(directTracker.requireSlot(createSlotForWG(whId, wgBase, 1, 300_000L))).isTrue();
        }
        for (int i = 0; i < 10; i++) {
            assertThat(directTracker.requireSlot(createSlotForWG(whId, wgBurst, 1, 300_000L))).isTrue();
        }
        // In ONE single round: base picks 2 (18+2=20 == cgCap), burst sees warehouseAllocatedInRound=2
        // and picks 5 (20+5=25 == whCap) -> total picked == 7, never exceeding 20 per group or 25 total!
        Collection<LogicalSlot> singleRoundPicked = directTracker.peakSlotsToAllocate();
        assertThat(singleRoundPicked).hasSize(7);
        long pickedBase = singleRoundPicked.stream().filter(s -> s.getWorkerGroupId() == wgBase).count();
        long pickedBurst = singleRoundPicked.stream().filter(s -> s.getWorkerGroupId() == wgBurst).count();
        assertThat(pickedBase).isEqualTo(2L);
        assertThat(pickedBurst).isEqualTo(5L);

        // Now start worker on a fresh tracker and verify FE-dead cleanup & multi-CNGroup SUSPEND cancellation.
        manager.putSlotTrackerForTesting(whId, new WarehouseSlotTracker(manager, monitor, wh));
        manager.doStart();

        LogicalSlot baseSlot = createSlotForWG(whId, wgBase, 1, 300_000L);
        LogicalSlot burstSlot = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(baseSlot);
        manager.requireSlotAsync(burstSlot);
        awaitUntil(() -> env.rpcRequests.containsKey(baseSlot.getSlotId())
                && env.rpcRequests.containsKey(burstSlot.getSlotId()));
        assertThat(manager.getSlotTracker(whId).getCurrentCurrency()).isEqualTo(2);

        // FE dead releases slots across BOTH CNGroups.
        manager.notifyFrontendDeadAsync(FE_NAME);
        awaitUntil(() -> manager.getSlotTracker(whId).getCurrentCurrency() == 0);
        assertThat(baseSlot.getState()).isEqualTo(LogicalSlot.State.RELEASED);
        assertThat(burstSlot.getState()).isEqualTo(LogicalSlot.State.RELEASED);

        // Multi-CNGroup suspend clears all memory-gate holds for warehouse and fails fast with ERR_WAREHOUSE_SUSPENDED.
        manager.onQueryHeldByMemoryGate(whId, wgBase);
        manager.onQueryHeldByMemoryGate(whId, wgBurst);
        ManagedWarehouse suspended = wh.withState(WarehouseState.SUSPENDED, FE_START_MS + 5000L);
        env.warehouses.put(whId, suspended);
        manager.onSuspendWarehouse(suspended);
        awaitUntil(() -> ((WarehouseSlotTracker) manager.getSlotTracker(whId)).isSuspended());
        Mockito.verify(manager, Mockito.timeout(5000).atLeastOnce()).clearHeldByMemoryGateForWarehouse(whId);

        LogicalSlot slotWhileSuspended = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(slotWhileSuspended);
        awaitUntil(() -> env.rpcRequests.containsKey(slotWhileSuspended.getSlotId()));
        assertThat(slotWhileSuspended.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        assertThat(env.rpcRequests.get(slotWhileSuspended.getSlotId()).getStatus().getError_msgs())
                .anySatisfy(msg -> assertThat(msg).contains("has been suspended"));
    }

    @Test
    public void testDropCNGroupForceRevertsToSingleGroupAndFailsFastOnDroppedWorkerGroup() throws Exception {
        Config.enable_query_queue_v2 = true;
        long whId = 511L;
        long wgBase = 5111L;
        long wgBurst = 5112L;

        CNGroupMeta baseMeta = new CNGroupMeta(5211L, CNGroupMeta.DEFAULT_CNGROUP_NAME, wgBase, true, FE_START_MS,
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "4"));
        CNGroupMeta burstMeta = new CNGroupMeta(5212L, "cg_burst_1", wgBurst, true, FE_START_MS + 1,
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "4"));
        ManagedWarehouse wh = createMultiCNGroupWarehouse(whId, "wh_revert_single", Map.of(), baseMeta, burstMeta);

        ComputeNode cnBase = healthyCNGroupNode(191L, whId, wgBase, 16, 10 * GB, 100 * GB, 100);
        ComputeNode cnBurst = healthyCNGroupNode(291L, whId, wgBurst, 16, 10 * GB, 100 * GB, 100);

        TestEnv env = setupMultiCNGroupTestEnv(List.of(wh), List.of(cnBase, cnBurst));
        ResourceUsageMonitor monitor = new ResourceUsageMonitor();
        MultiWarehouseSlotManager manager = track(new MultiWarehouseSlotManager(monitor));
        env.setSlotManager(manager);
        manager.doStart();

        WarehouseSlotTracker tracker = (WarehouseSlotTracker) manager.getSlotTracker(whId);
        assertThat(tracker.isMultiCNGroupMode()).isTrue();

        // DROP CNGROUP FORCE on cg_burst_1 while 0 active slots on default_cngroup reverts multiGroupMode -> false.
        ManagedWarehouse afterDropWh = wh.withDroppedCNGroup("cg_burst_1", FE_START_MS + 1000L);
        env.warehouses.put(whId, afterDropWh);
        manager.onDropCNGroup(afterDropWh, burstMeta);
        awaitUntil(() -> !tracker.isMultiCNGroupMode());

        // An in-flight slot carrying the dropped burst workerGroupId must fail fast instead of entering single-group queue.
        LogicalSlot staleBurstSlot = createSlotForWG(whId, wgBurst, 1, 300_000L);
        manager.requireSlotAsync(staleBurstSlot);
        awaitUntil(() -> env.rpcRequests.containsKey(staleBurstSlot.getSlotId()));
        assertThat(staleBurstSlot.getState()).isEqualTo(LogicalSlot.State.CANCELLED);
        TStatus staleStatus = env.rpcRequests.get(staleBurstSlot.getSlotId()).getStatus();
        assertThat(staleStatus.getStatus_code()).isEqualTo(TStatusCode.INTERNAL_ERROR);
        assertThat(staleStatus.getError_msgs()).anySatisfy(msg -> assertThat(msg).contains(String.valueOf(wgBurst)));
        assertThat(tracker.getCurrentCurrency()).isZero();
        assertThat(tracker.getQueuePendingLength()).isZero();

        // Meanwhile, a slot targeting the primary workerGroupId (or ABSENT_WORKER_GROUP_ID) still allocates normally.
        LogicalSlot primarySlot = createSlotForWG(whId, wgBase, 1, 300_000L);
        manager.requireSlotAsync(primarySlot);
        awaitUntil(() -> env.rpcRequests.containsKey(primarySlot.getSlotId()));
        assertThat(env.rpcRequests.get(primarySlot.getSlotId()).getStatus().getStatus_code())
                .isEqualTo(TStatusCode.OK);
        assertThat(tracker.getCurrentCurrency()).isEqualTo(1);
    }

    private static ManagedWarehouse createMultiCNGroupWarehouse(long id, String name, Map<String, String> whProps,
                                                                CNGroupMeta... groups) {
        Map<Long, CNGroupMeta> map = new LinkedHashMap<>();
        for (CNGroupMeta g : groups) {
            map.put(g.getId(), g);
        }
        return new ManagedWarehouse(id, name, "", WarehouseState.RUNNING,
                FE_START_MS, FE_START_MS, FE_START_MS, map, whProps);
    }

    private static ComputeNode healthyCNGroupNode(long id, long warehouseId, long workerGroupId, int cpuCores,
                                                  long memUsedBytes, long memLimitBytes, int cpuUsedPermille) {
        ComputeNode node = new ComputeNode(id, "127.0.0.1", 9050 + (int) id);
        node.setWarehouseId(warehouseId);
        node.setWorkerGroupId(workerGroupId);
        node.setAlive(true);
        node.setCpuCores(cpuCores);
        node.setMemLimitBytes(memLimitBytes);
        node.updateResourceUsage(0, memUsedBytes, cpuUsedPermille);
        return node;
    }

    private static LogicalSlot createSlotForWG(long warehouseId, long workerGroupId,
                                               int numPhysicalSlots, long pendingTimeoutMs) {
        LogicalSlot slot = createSlot(warehouseId, numPhysicalSlots, pendingTimeoutMs);
        slot.setWorkerGroupId(workerGroupId);
        return slot;
    }

    private static TCNGroupLoadInfo findLoadInfo(List<TCNGroupLoadInfo> infos, long workerGroupId) {
        TCNGroupLoadInfo found = findLoadInfoAllowNull(infos, workerGroupId);
        assertThat(found).withFailMessage("Missing TCNGroupLoadInfo for workerGroupId=" + workerGroupId).isNotNull();
        return found;
    }

    private static TCNGroupLoadInfo findLoadInfoAllowNull(List<TCNGroupLoadInfo> infos, long workerGroupId) {
        for (TCNGroupLoadInfo info : infos) {
            if (info.isSetWorker_group_id() && info.getWorker_group_id() == workerGroupId) {
                return info;
            }
        }
        return null;
    }

    private TestEnv setupMultiCNGroupTestEnv(List<Warehouse> initialWarehouses, List<ComputeNode> computeNodes) {
        TestEnv env = setupTestEnv(initialWarehouses, computeNodes, Map.of());
        ComputeResourceProvider cnGroupAwareProvider = new ComputeResourceProvider() {
            @Override
            public ComputeResource ofComputeResource(long warehouseId, long workerGroupId) {
                Warehouse wh = env.warehouses.get(warehouseId);
                if (wh instanceof ManagedWarehouse mw) {
                    CNGroupMeta cg = mw.getCNGroupByWorkerGroupId(workerGroupId);
                    if (cg != null && !cg.isPrimary()) {
                        return CNGroupComputeResource.of(warehouseId, cg);
                    }
                }
                return WarehouseComputeResource.of(warehouseId);
            }

            @Override
            public List<ComputeResource> getComputeResources(Warehouse warehouse) {
                return List.of(WarehouseComputeResource.of(warehouse.getId()));
            }

            @Override
            public Optional<ComputeResource> acquireComputeResource(Warehouse warehouse, CRAcquireContext acquireContext) {
                return Optional.of(WarehouseComputeResource.of(warehouse.getId()));
            }

            @Override
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return !getAliveComputeNodes(computeResource).isEmpty();
            }

            @Override
            public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
                List<Long> ids = new ArrayList<>();
                for (ComputeNode node : env.nodes) {
                    if (node.getWarehouseId() == computeResource.getWarehouseId()
                            && node.getWorkerGroupId() == computeResource.getWorkerGroupId()) {
                        ids.add(node.getId());
                    }
                }
                return ids;
            }

            @Override
            public List<ComputeNode> getAliveComputeNodes(ComputeResource computeResource) {
                List<ComputeNode> alive = new ArrayList<>();
                for (ComputeNode node : env.nodes) {
                    if (node.getWarehouseId() == computeResource.getWarehouseId()
                            && node.getWorkerGroupId() == computeResource.getWorkerGroupId()
                            && node.isAlive()) {
                        alive.add(node);
                    }
                }
                return alive;
            }
        };

        WarehouseManager warehouseMgr = new WarehouseManager(cnGroupAwareProvider, new ArrayList<>()) {
            @Override
            public List<Warehouse> getAllWarehouses() {
                return new ArrayList<>(env.warehouses.values());
            }

            @Override
            public Warehouse getWarehouseAllowNull(long warehouseId) {
                return env.warehouses.get(warehouseId);
            }

            @Override
            public Warehouse getWarehouseAllowNull(String warehouseName) {
                for (Warehouse wh : env.warehouses.values()) {
                    if (wh.getName().equals(warehouseName)) {
                        return wh;
                    }
                }
                return null;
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
            public boolean hasMultipleCNGroups(long warehouseId) {
                Warehouse wh = env.warehouses.get(warehouseId);
                return wh instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups();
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
        Mockito.when(GlobalStateMgr.getCurrentState().getWarehouseMgr()).thenReturn(warehouseMgr);
        Mockito.when(GlobalStateMgr.getCurrentState().getVariableMgr()).thenReturn(new VariableMgr());
        return env;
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
