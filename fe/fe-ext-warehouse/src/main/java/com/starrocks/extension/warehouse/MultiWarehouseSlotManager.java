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
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.QueryQueueOptions;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseEventListener;
import com.starrocks.server.WarehouseManager;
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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ToDoubleFunction;
import java.util.function.ToLongFunction;

/**
 * Per-warehouse {@link BaseSlotManager} replacing the stock single-tracker {@code SlotManager}
 * when {@link Config#enable_multi_warehouse} is enabled.
 *
 * <p>Each warehouse gets an isolated {@link WarehouseSlotTracker}, unknown/dropped warehouses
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

    private static final String LABEL_WAREHOUSE_ID = "warehouse_id";
    private static final String LABEL_WAREHOUSE_NAME = "warehouse_name";

    private final ConcurrentHashMap<Long, WarehouseSlotTracker> trackers = new ConcurrentHashMap<>();
    private final Set<Long> droppedWarehouseIds = ConcurrentHashMap.newKeySet();
    private final RequestWorker requestWorker = new RequestWorker();
    private final AtomicBoolean workerStarted = new AtomicBoolean(false);

    @Inject
    public MultiWarehouseSlotManager(ResourceUsageMonitor resourceUsageMonitor) {
        super(resourceUsageMonitor);
        if (!Config.enable_query_queue_v2) {
            resourceUsageMonitor.registerResourceUsageUpdateListener(this::notifyResourceUsageAvailable);
        }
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
    }

    @Override
    public void onQueryFinished(LogicalSlot slot, ConnectContext context) {
        // No-op, matching upstream SlotManager.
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
    public double getQueryQueueMemUsedPctLimit(long warehouseId) {
        Optional<String> propValue = getWarehousePropertyIfV2(warehouseId,
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT);
        if (propValue.isEmpty()) {
            return super.getQueryQueueMemUsedPctLimit(warehouseId);
        }
        String raw = propValue.get();
        try {
            double parsed = Double.parseDouble(raw);
            if (!Double.isNaN(parsed) && !Double.isInfinite(parsed) && parsed >= 0.0 && parsed <= 1.0) {
                return parsed;
            }
            LOG.warn("[Slot] Ignoring out-of-range {}='{}' for warehouse {}",
                    WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, raw, warehouseId);
        } catch (NumberFormatException e) {
            LOG.warn("[Slot] Ignoring invalid {}='{}' for warehouse {}",
                    WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, raw, warehouseId, e);
        }
        return super.getQueryQueueMemUsedPctLimit(warehouseId);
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
        // Phase 1 has a single default CNGroup per warehouse.
    }

    @Override
    public void onDropCNGroup(Warehouse wh, long workerGroupId) {
        // Phase 1 has a single default CNGroup per warehouse.
    }

    private WarehouseSlotTracker createTracker(Warehouse warehouse) {
        return new WarehouseSlotTracker(this, resourceUsageMonitor, warehouse);
    }

    private void handleCreateWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        droppedWarehouseIds.remove(warehouseId);
        WarehouseSlotTracker tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        tracker.updateWarehouse(wh);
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
        cancelPendingSlots(tracker, "Warehouse '" + wh.getName() + "' has been suspended");
        clearHeldByMemoryGate(warehouseId);
    }

    private void handleResumeWarehouseTask(Warehouse wh) {
        long warehouseId = wh.getId();
        droppedWarehouseIds.remove(warehouseId);
        WarehouseSlotTracker tracker = trackers.computeIfAbsent(warehouseId, id -> createTracker(wh));
        tracker.updateWarehouse(wh);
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
            tracker.updateWarehouse(wh);
            tracker.refreshStrategyOptionsOnWorker();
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
        // Mark dropped before removing from trackers so concurrent lookups never lazily re-create a tracker,
        // while keeping tracker present above so handleReleaseSlotTask cleans up requestFeNameToSlots and metrics.
        droppedWarehouseIds.add(warehouseId);
        trackers.remove(warehouseId);
    }

    private void cancelPendingSlots(WarehouseSlotTracker tracker, String errorMessage) {
        List<LogicalSlot> pending = tracker.copyPendingSlotsOnWorker();
        for (LogicalSlot slot : pending) {
            slot.onCancel();
            TStatus status = new TStatus(TStatusCode.INTERNAL_ERROR);
            status.setError_msgs(Collections.singletonList(errorMessage));
            finishSlotRequirementToEndpoint(slot, status);
            handleReleaseSlotTask(slot);
        }
    }

    private Optional<String> getWarehousePropertyIfV2(long warehouseId, String key) {
        if (!isEnableQueryQueueV2(warehouseId)) {
            return Optional.empty();
        }
        Warehouse wh = lookupWarehouseAllowNull(warehouseId);
        if (wh == null) {
            WarehouseSlotTracker tracker = trackers.get(warehouseId);
            if (tracker != null) {
                wh = tracker.getWarehouseSnapshot();
            }
        }
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            return managedWarehouse.getProperty(key);
        }
        return Optional.empty();
    }

    private int getIntWarehouseOverride(long warehouseId, String key, int defaultValue, int minInclusive) {
        Optional<String> propValue = getWarehousePropertyIfV2(warehouseId, key);
        if (propValue.isEmpty()) {
            return defaultValue;
        }
        String raw = propValue.get();
        try {
            int parsed = Integer.parseInt(raw);
            if (parsed >= minInclusive) {
                return parsed;
            }
            LOG.warn("[Slot] Ignoring out-of-range {}='{}' for warehouse {}", key, raw, warehouseId);
        } catch (NumberFormatException e) {
            LOG.warn("[Slot] Ignoring invalid {}='{}' for warehouse {}", key, raw, warehouseId, e);
        }
        return defaultValue;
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
                                    "Warehouse '" + tracker.getWarehouseName() + "' has been suspended");
                            clearHeldByMemoryGate(warehouseId);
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
