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

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.extension.Inject;
import com.starrocks.metric.GaugeMetricImpl;
import com.starrocks.metric.Metric;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricVisitor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.QueryQueueOptions;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseEventListener;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.Warehouse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.ToDoubleFunction;
import java.util.function.ToLongFunction;

/**
 * Per-warehouse and per-CNGroup {@link BaseSlotManager} replacing the stock single-tracker
 * {@code SlotManager} when {@link Config#enable_multi_warehouse} is enabled.
 *
 * <p>Each warehouse gets an isolated {@link WarehouseSlotTracker} (which delegates to per-CNGroup
 * {@link CNGroupSlotTracker} instances for multi-CNGroup warehouses), unknown/dropped warehouses
 * resolve to a non-null {@link RejectingSlotTracker}, and all tracker mutations run on the
 * single {@link RequestWorker} thread with per-task and per-tracker exception isolation.
 */
public class MultiWarehouseSlotManager extends BaseSlotManager implements ExtendedWarehouseEventListener {
    private static final Logger LOG = LogManager.getLogger(MultiWarehouseSlotManager.class);

    private static final String METRIC_PENDING = "warehouse_query_queue_pending";
    private static final String METRIC_RUNNING = "warehouse_query_queue_running";
    private static final String METRIC_MAX_SLOTS = "warehouse_query_queue_max_slots";
    private static final String METRIC_REMAIN_SLOTS = "warehouse_query_queue_remain_slots";
    private static final String METRIC_OLDEST_PENDING_WAIT_SEC = "warehouse_query_queue_oldest_pending_wait_sec";

    private static final String METRIC_CNGROUP_PENDING = "cngroup_query_queue_pending";
    private static final String METRIC_CNGROUP_RUNNING = "cngroup_query_queue_running";
    private static final String METRIC_CNGROUP_MAX_SLOTS = "cngroup_query_queue_max_slots";
    private static final String METRIC_CNGROUP_REMAIN_SLOTS = "cngroup_query_queue_remain_slots";
    private static final String METRIC_CNGROUP_OLDEST_PENDING_WAIT_SEC = "cngroup_query_queue_oldest_pending_wait_sec";
    private static final String METRIC_CNGROUP_ALIVE_NODES = "cngroup_alive_nodes";
    private static final String METRIC_CNGROUP_MAX_CPU_USED_PERMILLE = "cngroup_max_cpu_used_permille";
    private static final String METRIC_CNGROUP_MAX_MEM_USED_PCT = "cngroup_max_mem_used_pct";
    private static final String METRIC_CNGROUP_LOAD_SYNC_AGE_MS = "cngroup_load_sync_age_ms";

    private static final String LABEL_WAREHOUSE_ID = "warehouse_id";
    private static final String LABEL_WAREHOUSE_NAME = "warehouse_name";
    private static final String LABEL_CNGROUP_ID = "cngroup_id";
    private static final String LABEL_CNGROUP_NAME = "cngroup_name";
    private static final String LABEL_WORKER_GROUP_ID = "worker_group_id";

    private final ConcurrentHashMap<Long, WarehouseSlotTracker> trackers = new ConcurrentHashMap<>();
    private final Set<Long> droppedWarehouseIds = ConcurrentHashMap.newKeySet();
    private final RequestWorker requestWorker = new RequestWorker();
    private final AtomicBoolean workerStarted = new AtomicBoolean(false);
    // Accessed strictly on RequestWorker.
    private final List<PendingRejection> pendingRejectionsOnWorker = new ArrayList<>();

    private volatile LongSupplier loadSyncAgeMsSupplier = () -> 0L;

    @Inject
    public MultiWarehouseSlotManager(ResourceUsageMonitor resourceUsageMonitor) {
        super(resourceUsageMonitor);
        if (!Config.enable_query_queue_v2) {
            resourceUsageMonitor.registerResourceUsageUpdateListener(this::notifyResourceUsageAvailable);
        }
    }

    /**
     * Injects a supplier for {@code cngroup_load_sync_age_ms} (wired to {@code CNGroupLoadSyncDaemon}
     * on Follower/Observer FEs; defaults to {@code 0L} on the Leader FE).
     */
    public void setLoadSyncAgeMsSupplier(LongSupplier loadSyncAgeMsSupplier) {
        this.loadSyncAgeMsSupplier = loadSyncAgeMsSupplier != null ? loadSyncAgeMsSupplier : () -> 0L;
    }

    public long getLoadSyncAgeMs() {
        LongSupplier supplier = this.loadSyncAgeMsSupplier;
        return supplier == null ? 0L : Math.max(0L, supplier.getAsLong());
    }

    boolean isOnRequestWorker() {
        return Thread.currentThread() == requestWorker;
    }

    void recordPendingRejectionOnWorker(LogicalSlot slot, String errorMessage) {
        pendingRejectionsOnWorker.add(new PendingRejection(slot, errorMessage));
    }

    @Override
    public List<LogicalSlot> getSlots() {
        List<LogicalSlot> allSlots = new ArrayList<>();
        for (WarehouseSlotTracker tracker : trackers.values()) {
            allSlots.addAll(tracker.getSlots());
        }
        return allSlots;
    }

    @Override
    public BaseSlotTracker getSlotTracker(long warehouseId) {
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            return tracker;
        }
        if (droppedWarehouseIds.contains(warehouseId)) {
            return new RejectingSlotTracker(resourceUsageMonitor, warehouseId);
        }
        Warehouse warehouse = lookupWarehouseAllowNull(warehouseId);
        if (warehouse != null) {
            WarehouseSlotTracker created = trackers.computeIfAbsent(warehouseId,
                    id -> droppedWarehouseIds.contains(id) ? null : createTracker(warehouse));
            if (created != null) {
                return created;
            }
        }
        return new RejectingSlotTracker(resourceUsageMonitor, warehouseId);
    }

    @Override
    public Map<Long, BaseSlotTracker> getWarehouseIdToSlotTracker() {
        return new HashMap<>(trackers);
    }

    @Override
    public List<TCNGroupLoadInfo> getCNGroupLoadInfos(long warehouseId) {
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker == null) {
            BaseSlotTracker resolved = getSlotTracker(warehouseId);
            if (resolved instanceof WarehouseSlotTracker warehouseTracker) {
                tracker = warehouseTracker;
            }
        }
        return tracker == null ? Collections.emptyList() : tracker.buildCNGroupLoadInfos();
    }

    @Override
    public void doStart() {
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }
        WarehouseManager warehouseMgr = getWarehouseManagerAllowNull();
        if (warehouseMgr != null) {
            List<WarehouseEventListener> listeners = warehouseMgr.getWarehouseListeners();
            if (listeners != null && !listeners.contains(this)) {
                listeners.add(this);
            }
            for (Warehouse warehouse : warehouseMgr.getAllWarehouses()) {
                if (warehouse != null) {
                    droppedWarehouseIds.remove(warehouse.getId());
                    trackers.computeIfAbsent(warehouse.getId(), id -> createTracker(warehouse));
                }
            }
        }
        if (workerStarted.compareAndSet(false, true)) {
            requestWorker.start();
            notifyResourceUsageAvailable();
        }
    }

    @Override
    public void collectWarehouseMetrics(MetricVisitor visitor) {
        if (visitor == null || !Config.enable_collect_warehouse_metrics) {
            return;
        }
        List<WarehouseSlotTracker> snapshotTrackers = new ArrayList<>(trackers.values());
        if (snapshotTrackers.isEmpty()) {
            return;
        }
        snapshotTrackers.sort(Comparator.comparingLong(BaseSlotTracker::getWarehouseId));

        visitWarehouseLongGauge(visitor, snapshotTrackers, METRIC_PENDING,
                "current number of pending queries in warehouse query queue",
                BaseSlotTracker::getQueuePendingLength);
        visitWarehouseLongGauge(visitor, snapshotTrackers, METRIC_RUNNING,
                "current number of running queries in warehouse query queue",
                tracker -> (long) tracker.getCurrentCurrency());
        visitWarehouseLongGauge(visitor, snapshotTrackers, METRIC_MAX_SLOTS,
                "max slots of warehouse query queue",
                tracker -> (long) QueryQueueOptions.correctSlotNum(tracker.getMaxSlots().orElse(0)));
        visitWarehouseLongGauge(visitor, snapshotTrackers, METRIC_REMAIN_SLOTS,
                "remaining slots of warehouse query queue",
                tracker -> (long) QueryQueueOptions.correctSlotNum(tracker.getRemainSlots().orElse(0)));
        visitWarehouseDoubleGauge(visitor, snapshotTrackers, METRIC_OLDEST_PENDING_WAIT_SEC,
                "wait time in seconds of the oldest pending query in warehouse query queue",
                BaseSlotTracker::getEarliestQueryWaitTimeSecond);

        List<WarehouseSlotTracker.CNGroupMetricSample> cnGroupSamples = new ArrayList<>();
        for (WarehouseSlotTracker tracker : snapshotTrackers) {
            cnGroupSamples.addAll(tracker.collectCNGroupMetricSamples());
        }
        if (cnGroupSamples.isEmpty()) {
            return;
        }
        long loadSyncAgeMs = getLoadSyncAgeMs();
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_PENDING, Metric.MetricUnit.NOUNIT,
                "current number of pending queries in cngroup query queue",
                WarehouseSlotTracker.CNGroupMetricSample::pendingQueries);
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_RUNNING, Metric.MetricUnit.NOUNIT,
                "current number of running queries in cngroup query queue",
                WarehouseSlotTracker.CNGroupMetricSample::runningQueries);
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_MAX_SLOTS, Metric.MetricUnit.NOUNIT,
                "effective max slots of cngroup query queue",
                sample -> (long) sample.effectiveMaxSlots());
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_REMAIN_SLOTS, Metric.MetricUnit.NOUNIT,
                "effective remaining slots of cngroup query queue",
                sample -> (long) sample.effectiveRemainSlots());
        visitCNGroupDoubleGauge(visitor, cnGroupSamples, METRIC_CNGROUP_OLDEST_PENDING_WAIT_SEC,
                Metric.MetricUnit.SECONDS,
                "wait time in seconds of the oldest pending query in cngroup query queue",
                WarehouseSlotTracker.CNGroupMetricSample::oldestPendingWaitSec);
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_ALIVE_NODES, Metric.MetricUnit.NOUNIT,
                "number of registered alive compute nodes in cngroup",
                sample -> (long) sample.aliveNodes());
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_MAX_CPU_USED_PERMILLE, Metric.MetricUnit.NOUNIT,
                "maximum CPU usage in permille among alive compute nodes in cngroup",
                sample -> (long) sample.maxCpuUsedPermille());
        visitCNGroupDoubleGauge(visitor, cnGroupSamples, METRIC_CNGROUP_MAX_MEM_USED_PCT, Metric.MetricUnit.NOUNIT,
                "maximum process memory usage fraction among alive compute nodes in cngroup",
                WarehouseSlotTracker.CNGroupMetricSample::maxMemUsedPct);
        visitCNGroupLongGauge(visitor, cnGroupSamples, METRIC_CNGROUP_LOAD_SYNC_AGE_MS, Metric.MetricUnit.MILLISECONDS,
                "age in milliseconds of the latest CNGroup load snapshot synced from Leader FE",
                sample -> loadSyncAgeMs);
    }

    @Override
    public void onQueryFinished(LogicalSlot slot, ConnectContext context) {
        // No-op, matching upstream SlotManager.
    }

    @Override
    public boolean isEnableQueryQueue(ConnectContext connectContext, JobSpec instance) {
        if (connectContext != null && connectContext.getSessionVariable() != null
                && !connectContext.getSessionVariable().isEnableQueryQueue()) {
            return false;
        }

        // Preserve ETL / statistics / load rules identically to BaseSlotManager.
        if (GlobalVariable.isEnableEtlExecQueueAllWorkloads()
                && connectContext != null
                && connectContext.getSessionVariable() != null
                && connectContext.getSessionVariable().isETLExecMode()) {
            return true;
        }

        if (instance != null && instance.isStatisticsJob()) {
            return GlobalVariable.isEnableQueryQueueStatistic();
        }

        if (instance != null && instance.isLoadType()) {
            return GlobalVariable.isEnableQueryQueueLoad();
        }

        if (isMultiCNGroupWarehouseForQuery(connectContext, instance)) {
            return true;
        }

        return GlobalVariable.isEnableQueryQueueSelect();
    }

    private boolean isMultiCNGroupWarehouseForQuery(ConnectContext ctx, JobSpec jobSpec) {
        long warehouseId = -1L;
        if (jobSpec != null && jobSpec.getComputeResource() != null
                && jobSpec.getComputeResource().getWarehouseId() != WarehouseManager.DEFAULT_WAREHOUSE_ID) {
            warehouseId = jobSpec.getComputeResource().getWarehouseId();
        } else if (ctx != null) {
            try {
                Long ctxWhId = ctx.getCurrentWarehouseIdAllowNull();
                if (ctxWhId != null) {
                    warehouseId = ctxWhId;
                }
            } catch (Exception ignored) {
                Warehouse byName = lookupWarehouseByNameAllowNull(ctx.getCurrentWarehouseName());
                if (byName != null) {
                    warehouseId = byName.getId();
                }
            }
        }
        if (warehouseId < 0L && jobSpec != null && jobSpec.getComputeResource() != null) {
            warehouseId = jobSpec.getComputeResource().getWarehouseId();
        }
        if (warehouseId < 0L) {
            return false;
        }
        Warehouse wh = resolveWarehouse(warehouseId);
        return wh instanceof ManagedWarehouse managedWarehouse && managedWarehouse.hasMultipleCNGroups();
    }

    @Override
    public int getQueryQueuePendingTimeoutSecond(long warehouseId) {
        return getIntWarehouseOverride(
                warehouseId,
                WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND,
                super.getQueryQueuePendingTimeoutSecond(warehouseId),
                1);
    }

    @Override
    public int getQueryQueueMaxQueuedQueries(long warehouseId) {
        return getIntWarehouseOverride(
                warehouseId,
                WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES,
                super.getQueryQueueMaxQueuedQueries(warehouseId),
                0);
    }

    @Override
    public int getQueryQueueConcurrencyLimit(long warehouseId) {
        return getIntWarehouseOverride(
                warehouseId,
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT,
                super.getQueryQueueConcurrencyLimit(warehouseId),
                0);
    }

    @Override
    public int getQueryQueueConcurrencyLimit(long warehouseId, long workerGroupId) {
        if (!isEnableQueryQueueV2(warehouseId)) {
            return super.getQueryQueueConcurrencyLimit(warehouseId);
        }
        if (workerGroupId >= 0L) {
            OptionalInt cgLimit = getExplicitCNGroupIntOverride(
                    warehouseId, workerGroupId, WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, 0);
            if (cgLimit.isPresent()) {
                return cgLimit.getAsInt();
            }
        }
        return getQueryQueueConcurrencyLimit(warehouseId);
    }

    @Override
    public boolean isQueryConcurrencyLimitAvailable(long warehouseId, long workerGroupId,
                                                    BaseSlotTracker slotTracker, int numSelectedQueriesInBatch) {
        WarehouseSlotTracker warehouseTracker = trackers.get(warehouseId);
        Warehouse wh = resolveWarehouse(warehouseId);
        boolean isMultiGroup = workerGroupId >= 0L
                && ((warehouseTracker != null && warehouseTracker.isMultiCNGroupMode())
                || (wh instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups()));
        if (!isMultiGroup || !isEnableQueryQueueV2(warehouseId)) {
            return super.isQueryConcurrencyLimitAvailable(
                    warehouseId, workerGroupId, slotTracker, numSelectedQueriesInBatch);
        }

        OptionalInt cgLimitOpt = getExplicitCNGroupIntOverride(
                warehouseId, workerGroupId, WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, 0);
        OptionalInt whLimitOpt = getExplicitWarehouseIntOverride(
                warehouseId, WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, 0);

        // 1. Per-CNGroup cap: explicit CNGroup limit if set, OR global limit if neither CNGroup nor warehouse limit is set.
        if (cgLimitOpt.isPresent()) {
            int cgCap = cgLimitOpt.getAsInt();
            if (cgCap > 0 && slotTracker.getCurrentCurrency() + numSelectedQueriesInBatch >= cgCap) {
                return false;
            }
        } else if (whLimitOpt.isEmpty()) {
            int globalCap = GlobalVariable.getQueryQueueConcurrencyLimit();
            if (globalCap > 0 && slotTracker.getCurrentCurrency() + numSelectedQueriesInBatch >= globalCap) {
                return false;
            }
        }

        // 2. Warehouse aggregate cap: explicit warehouse limit if set (> 0).
        if (whLimitOpt.isPresent()) {
            int whCap = whLimitOpt.getAsInt();
            if (whCap > 0) {
                int currentRoundWhRunning = warehouseTracker != null
                        ? warehouseTracker.getCurrentRoundWarehouseRunning()
                        : slotTracker.getCurrentCurrency();
                if (currentRoundWhRunning + numSelectedQueriesInBatch >= whCap) {
                    return false;
                }
            }
        }
        return true;
    }

    @Override
    public double getQueryQueueMemUsedPctLimit(long warehouseId) {
        Optional<String> propValue = getWarehousePropertyIfV2(warehouseId,
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT);
        if (propValue.isEmpty()) {
            return super.getQueryQueueMemUsedPctLimit(warehouseId);
        }
        return parseMemUsedPctLimit(propValue.get(), warehouseId, LogicalSlot.ABSENT_WORKER_GROUP_ID,
                super.getQueryQueueMemUsedPctLimit(warehouseId));
    }

    @Override
    public double getQueryQueueMemUsedPctLimit(long warehouseId, long workerGroupId) {
        if (!isEnableQueryQueueV2(warehouseId)) {
            return super.getQueryQueueMemUsedPctLimit(warehouseId);
        }
        if (workerGroupId >= 0L) {
            Optional<String> cgProp = getCNGroupPropertyIfV2(
                    warehouseId, workerGroupId, WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT);
            if (cgProp.isPresent()) {
                return parseMemUsedPctLimit(cgProp.get(), warehouseId, workerGroupId,
                        getQueryQueueMemUsedPctLimit(warehouseId));
            }
        }
        return getQueryQueueMemUsedPctLimit(warehouseId);
    }

    private double parseMemUsedPctLimit(String raw, long warehouseId, long workerGroupId, double fallback) {
        try {
            double parsed = Double.parseDouble(raw);
            if (!Double.isNaN(parsed) && !Double.isInfinite(parsed) && parsed >= 0.0 && parsed <= 1.0) {
                return parsed;
            }
            LOG.warn("[Slot] Ignoring out-of-range {}='{}' for warehouse {} workerGroup {}",
                    WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, raw, warehouseId, workerGroupId);
        } catch (NumberFormatException e) {
            LOG.warn("[Slot] Ignoring invalid {}='{}' for warehouse {} workerGroup {}",
                    WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, raw, warehouseId, workerGroupId, e);
        }
        return fallback;
    }

    @Override
    public void onCreateWarehouse(Warehouse wh) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleCreateWarehouseTask(wh));
    }

    @Override
    public void onDropWarehouse(Warehouse wh) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleDropWarehouseTask(wh));
    }

    @Override
    public void onSuspendWarehouse(Warehouse wh) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleSuspendWarehouseTask(wh));
    }

    @Override
    public void onResumeWarehouse(Warehouse wh) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleResumeWarehouseTask(wh));
    }

    @Override
    public void onAlterWarehouse(Warehouse wh) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleAlterWarehouseTask(wh));
    }

    @Override
    public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleCreateCNGroupTask(wh));
    }

    @Override
    public void onCreateCNGroup(Warehouse wh, CNGroupMeta cg) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleCreateCNGroupTask(wh));
    }

    @Override
    public void onDropCNGroup(Warehouse wh, long workerGroupId) {
        if (wh == null) {
            return;
        }
        requests.add(() -> handleDropCNGroupTask(wh, workerGroupId));
    }

    @Override
    public void onDropCNGroup(Warehouse wh, CNGroupMeta cg) {
        if (wh == null || cg == null) {
            return;
        }
        requests.add(() -> handleDropCNGroupTask(wh, cg.getWorkerGroupId()));
    }

    @Override
    public void onEnableCNGroup(Warehouse wh, CNGroupMeta cg) {
        if (wh == null || cg == null) {
            return;
        }
        requests.add(() -> handleEnableCNGroupTask(wh, cg));
    }

    @Override
    public void onDisableCNGroup(Warehouse wh, CNGroupMeta cg) {
        if (wh == null || cg == null) {
            return;
        }
        requests.add(() -> handleDisableCNGroupTask(wh, cg));
    }

    private WarehouseSlotTracker createTracker(Warehouse warehouse) {
        return new WarehouseSlotTracker(this, resourceUsageMonitor, warehouse);
    }

    private void handleCreateWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        droppedWarehouseIds.remove(warehouseId);
        WarehouseSlotTracker tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            tracker.syncCNGroups(managedWarehouse);
        } else {
            tracker.updateWarehouse(wh);
        }
        tracker.setSuspended(!wh.isAvailable());
        tracker.refreshStrategyOptionsOnWorker();
    }

    private void handleSuspendWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker == null) {
            if (droppedWarehouseIds.contains(warehouseId)) {
                return;
            }
            tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        }
        tracker.updateWarehouse(wh);
        tracker.setSuspended(true);
        cancelPendingSlots(tracker, ErrorCode.ERR_WAREHOUSE_SUSPENDED.formatErrorMsg(wh.getName()));
        clearHeldByMemoryGate(warehouseId);
        clearHeldByMemoryGateForWarehouse(warehouseId);
    }

    private void handleResumeWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        droppedWarehouseIds.remove(warehouseId);
        WarehouseSlotTracker tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            tracker.syncCNGroups(managedWarehouse);
        } else {
            tracker.updateWarehouse(wh);
        }
        tracker.setSuspended(false);
        tracker.refreshStrategyOptionsOnWorker();
    }

    private void handleAlterWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        if (droppedWarehouseIds.contains(warehouseId)) {
            return;
        }
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            if (wh instanceof ManagedWarehouse managedWarehouse) {
                tracker.syncCNGroups(managedWarehouse);
            } else {
                tracker.updateWarehouse(wh);
            }
            tracker.refreshStrategyOptionsOnWorker();
        }
    }

    private void handleCreateCNGroupTask(Warehouse wh) {
        long warehouseId = wh.getId();
        if (droppedWarehouseIds.contains(warehouseId)) {
            return;
        }
        WarehouseSlotTracker tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            tracker.syncCNGroups(managedWarehouse);
        } else {
            tracker.updateWarehouse(wh);
        }
        tracker.refreshStrategyOptionsOnWorker();
    }

    private void handleDropCNGroupTask(Warehouse wh, long workerGroupId) {
        long warehouseId = wh.getId();
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            String errMsg = "CNGroup with workerGroupId " + workerGroupId
                    + " has been dropped from warehouse '" + wh.getName() + "'";
            for (LogicalSlot pending : tracker.copyPendingSlotsForCNGroupOnWorker(workerGroupId)) {
                cancelAndReleaseSlot(pending, errMsg);
            }
            for (LogicalSlot allocated : tracker.copyAllocatedSlotsForCNGroupOnWorker(workerGroupId)) {
                handleReleaseSlotTask(allocated);
            }
            tracker.dropCNGroup(workerGroupId);
            if (wh instanceof ManagedWarehouse managedWarehouse
                    && managedWarehouse.getCNGroupByWorkerGroupId(workerGroupId) == null) {
                tracker.syncCNGroups(managedWarehouse);
            }
        }
        clearHeldByMemoryGate(warehouseId, workerGroupId);
    }

    private void handleEnableCNGroupTask(Warehouse wh, CNGroupMeta cg) {
        long warehouseId = wh.getId();
        if (droppedWarehouseIds.contains(warehouseId)) {
            return;
        }
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            if (wh instanceof ManagedWarehouse managedWarehouse) {
                tracker.syncCNGroups(managedWarehouse);
            } else {
                tracker.updateWarehouse(wh);
            }
            tracker.enableCNGroup(cg.getWorkerGroupId());
            tracker.refreshStrategyOptionsOnWorker();
        }
    }

    private void handleDisableCNGroupTask(Warehouse wh, CNGroupMeta cg) {
        long warehouseId = wh.getId();
        if (droppedWarehouseIds.contains(warehouseId)) {
            return;
        }
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            if (wh instanceof ManagedWarehouse managedWarehouse) {
                tracker.syncCNGroups(managedWarehouse);
            } else {
                tracker.updateWarehouse(wh);
            }
            // Stops new routing only; pending and running slots drain without cancellation.
            tracker.disableCNGroup(cg.getWorkerGroupId());
        }
    }

    private void handleDropWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        if (tracker != null) {
            String errMsg = ErrorCode.ERR_UNKNOWN_WAREHOUSE.formatErrorMsg(
                    String.format("id: %d", warehouseId));
            cancelPendingSlots(tracker, errMsg);
            for (LogicalSlot allocated : tracker.copyAllocatedSlotsOnWorker()) {
                handleReleaseSlotTask(allocated);
            }
        }
        clearHeldByMemoryGate(warehouseId);
        clearHeldByMemoryGateForWarehouse(warehouseId);
        // Mark dropped before removing from trackers so concurrent lookups never lazily re-create a tracker,
        // while keeping tracker present above so handleReleaseSlotTask cleans up requestFeNameToSlots and metrics.
        droppedWarehouseIds.add(warehouseId);
        trackers.remove(warehouseId);
    }

    private void cancelPendingSlots(WarehouseSlotTracker tracker, String errorMessage) {
        List<LogicalSlot> pending = tracker.copyPendingSlotsOnWorker();
        for (LogicalSlot slot : pending) {
            cancelAndReleaseSlot(slot, errorMessage);
        }
    }

    private void cancelAndReleaseSlot(LogicalSlot slot, String errorMessage) {
        slot.onCancel();
        TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
        status.setError_msgs(Collections.singletonList(errorMessage));
        finishSlotRequirementToEndpoint(slot, status);
        handleReleaseSlotTask(slot);
    }

    private void drainPendingRejectionsOnWorker() {
        if (pendingRejectionsOnWorker.isEmpty()) {
            return;
        }
        List<PendingRejection> toReject = new ArrayList<>(pendingRejectionsOnWorker);
        pendingRejectionsOnWorker.clear();
        for (PendingRejection rejection : toReject) {
            cancelAndReleaseSlot(rejection.slot(), rejection.errorMessage());
        }
    }

    private Warehouse resolveWarehouse(long warehouseId) {
        Warehouse wh = lookupWarehouseAllowNull(warehouseId);
        if (wh != null) {
            return wh;
        }
        WarehouseSlotTracker tracker = trackers.get(warehouseId);
        return tracker == null ? null : tracker.getWarehouseSnapshot();
    }

    private Optional<String> getWarehousePropertyIfV2(long warehouseId, String key) {
        if (!isEnableQueryQueueV2(warehouseId)) {
            return Optional.empty();
        }
        Warehouse wh = resolveWarehouse(warehouseId);
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            return managedWarehouse.getProperty(key);
        }
        return Optional.empty();
    }

    private Optional<String> getCNGroupPropertyIfV2(long warehouseId, long workerGroupId, String key) {
        if (!isEnableQueryQueueV2(warehouseId) || workerGroupId < 0L) {
            return Optional.empty();
        }
        Warehouse wh = resolveWarehouse(warehouseId);
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            CNGroupMeta cg = managedWarehouse.getCNGroupByWorkerGroupId(workerGroupId);
            if (cg != null) {
                return cg.getProperty(key);
            }
        }
        return Optional.empty();
    }

    private OptionalInt getExplicitWarehouseIntOverride(long warehouseId, String key, int minInclusive) {
        Optional<String> propValue = getWarehousePropertyIfV2(warehouseId, key);
        if (propValue.isEmpty()) {
            return OptionalInt.empty();
        }
        return parseOptionalInt(propValue.get(), key, warehouseId, LogicalSlot.ABSENT_WORKER_GROUP_ID, minInclusive);
    }

    private OptionalInt getExplicitCNGroupIntOverride(long warehouseId, long workerGroupId, String key, int minInclusive) {
        Optional<String> propValue = getCNGroupPropertyIfV2(warehouseId, workerGroupId, key);
        if (propValue.isEmpty()) {
            return OptionalInt.empty();
        }
        return parseOptionalInt(propValue.get(), key, warehouseId, workerGroupId, minInclusive);
    }

    private OptionalInt parseOptionalInt(String raw, String key, long warehouseId, long workerGroupId, int minInclusive) {
        try {
            int parsed = Integer.parseInt(raw);
            if (parsed >= minInclusive) {
                return OptionalInt.of(parsed);
            }
            LOG.warn("[Slot] Ignoring out-of-range {}='{}' for warehouse {} workerGroup {}",
                    key, raw, warehouseId, workerGroupId);
        } catch (NumberFormatException e) {
            LOG.warn("[Slot] Ignoring invalid {}='{}' for warehouse {} workerGroup {}",
                    key, raw, warehouseId, workerGroupId, e);
        }
        return OptionalInt.empty();
    }

    private int getIntWarehouseOverride(long warehouseId, String key, int defaultValue, int minInclusive) {
        return getExplicitWarehouseIntOverride(warehouseId, key, minInclusive).orElse(defaultValue);
    }

    private static WarehouseManager getWarehouseManagerAllowNull() {
        try {
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            return gsm == null ? null : gsm.getWarehouseMgr();
        } catch (Exception e) {
            return null;
        }
    }

    private static Warehouse lookupWarehouseAllowNull(long warehouseId) {
        WarehouseManager warehouseMgr = getWarehouseManagerAllowNull();
        return warehouseMgr == null ? null : warehouseMgr.getWarehouseAllowNull(warehouseId);
    }

    private static Warehouse lookupWarehouseByNameAllowNull(String warehouseName) {
        if (warehouseName == null || warehouseName.isEmpty()) {
            return null;
        }
        WarehouseManager warehouseMgr = getWarehouseManagerAllowNull();
        return warehouseMgr == null ? null : warehouseMgr.getWarehouseAllowNull(warehouseName);
    }

    private static void visitWarehouseLongGauge(MetricVisitor visitor,
                                                List<WarehouseSlotTracker> snapshotTrackers,
                                                String metricName,
                                                String description,
                                                ToLongFunction<WarehouseSlotTracker> extractor) {
        for (WarehouseSlotTracker tracker : snapshotTrackers) {
            GaugeMetricImpl<Long> metric = new GaugeMetricImpl<>(
                    metricName, Metric.MetricUnit.NOUNIT, description, extractor.applyAsLong(tracker));
            addWarehouseLabels(metric, tracker);
            visitor.visit(metric);
        }
    }

    private static void visitWarehouseDoubleGauge(MetricVisitor visitor,
                                                  List<WarehouseSlotTracker> snapshotTrackers,
                                                  String metricName,
                                                  String description,
                                                  ToDoubleFunction<WarehouseSlotTracker> extractor) {
        for (WarehouseSlotTracker tracker : snapshotTrackers) {
            GaugeMetricImpl<Double> metric = new GaugeMetricImpl<>(
                    metricName, Metric.MetricUnit.SECONDS, description, extractor.applyAsDouble(tracker));
            addWarehouseLabels(metric, tracker);
            visitor.visit(metric);
        }
    }

    private static void addWarehouseLabels(Metric<?> metric, WarehouseSlotTracker tracker) {
        metric.addLabel(new MetricLabel(LABEL_WAREHOUSE_ID, String.valueOf(tracker.getWarehouseId())));
        metric.addLabel(new MetricLabel(LABEL_WAREHOUSE_NAME, tracker.getWarehouseName()));
    }

    private static void visitCNGroupLongGauge(MetricVisitor visitor,
                                              List<WarehouseSlotTracker.CNGroupMetricSample> samples,
                                              String metricName,
                                              Metric.MetricUnit unit,
                                              String description,
                                              ToLongFunction<WarehouseSlotTracker.CNGroupMetricSample> extractor) {
        for (WarehouseSlotTracker.CNGroupMetricSample sample : samples) {
            GaugeMetricImpl<Long> metric = new GaugeMetricImpl<>(
                    metricName, unit, description, extractor.applyAsLong(sample));
            addCNGroupLabels(metric, sample);
            visitor.visit(metric);
        }
    }

    private static void visitCNGroupDoubleGauge(MetricVisitor visitor,
                                                List<WarehouseSlotTracker.CNGroupMetricSample> samples,
                                                String metricName,
                                                Metric.MetricUnit unit,
                                                String description,
                                                ToDoubleFunction<WarehouseSlotTracker.CNGroupMetricSample> extractor) {
        for (WarehouseSlotTracker.CNGroupMetricSample sample : samples) {
            GaugeMetricImpl<Double> metric = new GaugeMetricImpl<>(
                    metricName, unit, description, extractor.applyAsDouble(sample));
            addCNGroupLabels(metric, sample);
            visitor.visit(metric);
        }
    }

    private static void addCNGroupLabels(Metric<?> metric, WarehouseSlotTracker.CNGroupMetricSample sample) {
        metric.addLabel(new MetricLabel(LABEL_WAREHOUSE_ID, String.valueOf(sample.warehouseId())));
        metric.addLabel(new MetricLabel(LABEL_WAREHOUSE_NAME, sample.warehouseName()));
        metric.addLabel(new MetricLabel(LABEL_CNGROUP_ID, String.valueOf(sample.cnGroupId())));
        metric.addLabel(new MetricLabel(LABEL_CNGROUP_NAME, sample.cnGroupName()));
        metric.addLabel(new MetricLabel(LABEL_WORKER_GROUP_ID, String.valueOf(sample.workerGroupId())));
    }

    @VisibleForTesting
    void putSlotTrackerForTesting(long warehouseId, WarehouseSlotTracker tracker) {
        droppedWarehouseIds.remove(warehouseId);
        trackers.put(warehouseId, tracker);
    }

    @VisibleForTesting
    void enqueuePoisonTaskForTesting(Runnable task) {
        requests.add(task);
    }

    @VisibleForTesting
    void stopWorkerForTesting() {
        if (workerStarted.get()) {
            requestWorker.interrupt();
            try {
                requestWorker.join(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private record PendingRejection(LogicalSlot slot, String errorMessage) {
    }

    private class RequestWorker extends Thread {
        RequestWorker() {
            super("slot-mgr-req");
            setDaemon(true);
        }

        private long computeMinExpiredTimeMs() {
            long minExpiredTimeMs = 0L;
            for (Map.Entry<Long, WarehouseSlotTracker> entry : trackers.entrySet()) {
                try {
                    long trackerMin = entry.getValue().getMinExpiredTimeMs();
                    if (trackerMin > 0L && (minExpiredTimeMs == 0L || trackerMin < minExpiredTimeMs)) {
                        minExpiredTimeMs = trackerMin;
                    }
                } catch (Throwable t) {
                    LOG.warn("[Slot] failed to read min expired time for warehouse {}", entry.getKey(), t);
                }
            }
            return minExpiredTimeMs;
        }

        private boolean schedule(AtomicBoolean hadSweepFailure) {
            boolean allocatedAny = false;
            for (Map.Entry<Long, WarehouseSlotTracker> entry : trackers.entrySet()) {
                long warehouseId = entry.getKey();
                WarehouseSlotTracker tracker = entry.getValue();
                try {
                    List<LogicalSlot> expiredSlots = tracker.peakExpiredSlots();
                    if (!expiredSlots.isEmpty()) {
                        LOG.warn("[Slot] expired slots for warehouse {} [{}]", warehouseId, expiredSlots);
                        for (LogicalSlot expiredSlot : expiredSlots) {
                            handleReleaseSlotTask(expiredSlot);
                        }
                    }
                    if (tracker.isSuspended()) {
                        if (tracker.getQueuePendingLength() > 0) {
                            cancelPendingSlots(tracker,
                                    ErrorCode.ERR_WAREHOUSE_SUSPENDED.formatErrorMsg(tracker.getWarehouseName()));
                            clearHeldByMemoryGate(warehouseId);
                            clearHeldByMemoryGateForWarehouse(warehouseId);
                        }
                        continue;
                    }
                    Collection<LogicalSlot> slotsToAllocate = tracker.peakSlotsToAllocate();
                    if (!slotsToAllocate.isEmpty()) {
                        for (LogicalSlot slot : slotsToAllocate) {
                            allocateSlot(tracker, slot);
                        }
                        allocatedAny = true;
                    }
                } catch (Throwable t) {
                    hadSweepFailure.set(true);
                    LOG.warn("[Slot] failed to schedule slots for warehouse {}", warehouseId, t);
                }
            }
            return allocatedAny;
        }

        private void allocateSlot(WarehouseSlotTracker tracker, LogicalSlot slot) {
            slot.onAllocate();
            tracker.allocateSlot(slot);
            finishSlotRequirementToEndpoint(slot, new TStatus(TStatusCode.OK));
        }

        @Override
        public void run() {
            List<Runnable> newTasks = new ArrayList<>();
            boolean prevSweepFailed = false;
            for (; ; ) {
                try {
                    Runnable newTask = null;
                    long minExpiredTimeMs = computeMinExpiredTimeMs();
                    long nowMs = System.currentTimeMillis();
                    try {
                        if (minExpiredTimeMs == 0L) {
                            newTask = requests.take();
                        } else if (nowMs < minExpiredTimeMs) {
                            newTask = requests.poll(minExpiredTimeMs - nowMs, TimeUnit.MILLISECONDS);
                        } else if (prevSweepFailed) {
                            newTask = requests.poll(10L, TimeUnit.MILLISECONDS);
                        }
                    } catch (InterruptedException e) {
                        LOG.warn("[Slot] RequestWorker is interrupted", e);
                        Thread.currentThread().interrupt();
                        return;
                    }

                    if (newTask != null) {
                        newTasks.add(newTask);
                    }
                    while ((newTask = requests.poll()) != null) {
                        newTasks.add(newTask);
                    }

                    try {
                        for (Runnable task : newTasks) {
                            try {
                                task.run();
                                drainPendingRejectionsOnWorker();
                            } catch (Throwable t) {
                                LOG.warn("[Slot] RequestWorker task execution failed", t);
                            }
                        }
                    } finally {
                        newTasks.clear();
                    }

                    AtomicBoolean sweepFailed = new AtomicBoolean(false);
                    boolean isAllocatedSlots = true;
                    while (isAllocatedSlots) {
                        isAllocatedSlots = schedule(sweepFailed);
                    }
                    prevSweepFailed = sweepFailed.get();
                } catch (Throwable t) {
                    LOG.warn("[Slot] RequestWorker throws unexpected error", t);
                }
            }
        }
    }
}
