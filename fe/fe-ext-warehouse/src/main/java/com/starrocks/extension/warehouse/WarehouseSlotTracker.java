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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.DefaultSlotSelectionStrategy;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.QueryQueueOptions;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.qe.scheduler.slot.SlotSelectionStrategy;
import com.starrocks.qe.scheduler.slot.SlotSelectionStrategyV2;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.Warehouse;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Per-warehouse {@link BaseSlotTracker} isolating slot queues, V1/V2 admission strategies,
 * suspension state, and thread-safe metric snapshots for a single warehouse.
 *
 * <p>All slot map mutations and {@link #suspended} transitions happen strictly on
 * {@code MultiWarehouseSlotManager.RequestWorker}; cross-thread readers (SHOW statements,
 * information_schema views, Prometheus metrics) read only the immutable volatile {@link Snapshot}.
 */
public class WarehouseSlotTracker extends BaseSlotTracker {
    private final MultiWarehouseSlotManager slotManager;

    private volatile Warehouse warehouse;
    private volatile String cachedWarehouseName;
    private volatile Snapshot snapshot = Snapshot.EMPTY;

    // Accessed strictly on RequestWorker.
    private boolean suspended;
    private int pendingRequiredSlotsSum = 0;
    private final TreeMap<Integer, Integer> pendingPhysicalSlotCounts = new TreeMap<>();
    private final TreeMap<Long, Integer> pendingStartTimeCounts = new TreeMap<>();

    public WarehouseSlotTracker(MultiWarehouseSlotManager slotManager,
                                ResourceUsageMonitor resourceUsageMonitor,
                                Warehouse warehouse) {
        super(resourceUsageMonitor, Objects.requireNonNull(warehouse, "warehouse cannot be null").getId());
        this.slotManager = Objects.requireNonNull(slotManager, "slotManager cannot be null");
        this.warehouse = warehouse;
        this.cachedWarehouseName = Strings.nullToEmpty(warehouse.getName());
        this.warehouseName = Optional.of(this.cachedWarehouseName);
        this.suspended = !warehouse.isAvailable();
        this.slotSelectionStrategy = createSlotSelectionStrategy(slotManager);
        this.listeners = ImmutableList.of(
                this.slotSelectionStrategy,
                new SlotListenerForPipelineDriverAllocator());
    }

    private SlotSelectionStrategy createSlotSelectionStrategy(MultiWarehouseSlotManager manager) {
        if (manager.isEnableQueryQueueV2(warehouseId)) {
            return new SlotSelectionStrategyV2(manager, warehouseId);
        }
        return new DefaultSlotSelectionStrategy(
                this::isWarehouseResourceOverloaded,
                this::isWarehouseGroupResourceOverloaded);
    }

    private boolean isWarehouseResourceOverloaded() {
        SystemInfoService clusterInfo = getClusterInfo();
        if (clusterInfo == null) {
            return false;
        }
        return clusterInfo.backendAndComputeNodeStream()
                .anyMatch(node -> node != null
                        && node.getWarehouseId() == warehouseId
                        && node.isAlive()
                        && node.isResourceOverloaded());
    }

    private boolean isWarehouseGroupResourceOverloaded(long groupId) {
        SystemInfoService clusterInfo = getClusterInfo();
        if (clusterInfo == null) {
            return false;
        }
        return clusterInfo.backendAndComputeNodeStream()
                .anyMatch(node -> node != null
                        && node.getWarehouseId() == warehouseId
                        && node.isAlive()
                        && node.isResourceGroupOverloaded(groupId));
    }

    private static SystemInfoService getClusterInfo() {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        NodeMgr nodeMgr = gsm == null ? null : gsm.getNodeMgr();
        return nodeMgr == null ? null : nodeMgr.getClusterInfo();
    }

    void updateWarehouse(Warehouse updated) {
        if (updated == null) {
            return;
        }
        this.warehouse = updated;
        String name = Strings.nullToEmpty(updated.getName());
        if (!name.isEmpty()) {
            this.cachedWarehouseName = name;
        }
    }

    Warehouse getWarehouseSnapshot() {
        return warehouse;
    }

    void setSuspended(boolean suspended) {
        this.suspended = suspended;
    }

    boolean isSuspended() {
        return suspended;
    }

    List<LogicalSlot> copyPendingSlotsOnWorker() {
        return new ArrayList<>(pendingSlots.values());
    }

    List<LogicalSlot> copyAllocatedSlotsOnWorker() {
        return new ArrayList<>(allocatedSlots.values());
    }

    void refreshStrategyOptionsOnWorker() {
        if (slotSelectionStrategy instanceof SlotSelectionStrategyV2 v2Strategy) {
            v2Strategy.updateOptionsPeriodically();
            publishSnapshot();
        }
    }

    @Override
    public String getWarehouseName() {
        String name = cachedWarehouseName;
        if (name != null && !name.isEmpty()) {
            return name;
        }
        try {
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            WarehouseManager warehouseMgr = gsm == null ? null : gsm.getWarehouseMgr();
            Warehouse wh = warehouseMgr == null ? null : warehouseMgr.getWarehouseAllowNull(warehouseId);
            if (wh != null && !Strings.isNullOrEmpty(wh.getName())) {
                cachedWarehouseName = wh.getName();
                return cachedWarehouseName;
            }
        } catch (Exception ignored) {
            // Fall back to empty string without warning spam in partially mocked contexts.
        }
        return "";
    }

    @Override
    public long getQueuePendingLength() {
        return snapshot.queuePendingLength;
    }

    @Override
    public int getCurrentCurrency() {
        return snapshot.currentConcurrency;
    }

    @Override
    public int getNumAllocatedSlots() {
        return snapshot.numAllocatedSlots;
    }

    @Override
    public Optional<Integer> getMaxRequiredSlots() {
        return snapshot.maxRequiredSlots;
    }

    @Override
    public Optional<Integer> getSumRequiredSlots() {
        return snapshot.sumRequiredSlots;
    }

    @Override
    public Optional<Integer> getMaxSlots() {
        return snapshot.maxSlots;
    }

    @Override
    public Optional<Integer> getRemainSlots() {
        Snapshot snap = snapshot;
        return snap.maxSlots.map(s -> Math.max(0, s - snap.numAllocatedSlots));
    }

    @Override
    public double getEarliestQueryWaitTimeSecond() {
        long earliestStartMs = snapshot.earliestPendingStartTimeMs;
        if (earliestStartMs < 0L) {
            return 0.0;
        }
        return Math.max(0.0, (System.currentTimeMillis() - earliestStartMs) / 1000.0);
    }

    @Override
    public long getMaxQueueQueueLength() {
        return slotManager.getQueryQueueMaxQueuedQueries(warehouseId);
    }

    @Override
    public long getMaxQueuePendingTimeSecond() {
        return slotManager.getQueryQueuePendingTimeoutSecond(warehouseId);
    }

    @Override
    protected boolean isResourceCapacityEnough(LogicalSlot slot) {
        int maxQueuedQueries = slotManager.getQueryQueueMaxQueuedQueries(warehouseId);
        if (maxQueuedQueries > 0 && pendingSlots.size() >= maxQueuedQueries) {
            return false;
        }
        return true;
    }

    @Override
    public boolean requireSlot(LogicalSlot slot) {
        boolean existed = slots.containsKey(slot.getSlotId());
        boolean accepted = super.requireSlot(slot);
        if (accepted && !existed && pendingSlots.containsKey(slot.getSlotId())) {
            onPendingSlotAdded(slot);
            publishSnapshot();
        }
        return accepted;
    }

    @Override
    public void allocateSlot(LogicalSlot slot) {
        LogicalSlot wasPending = pendingSlots.get(slot.getSlotId());
        super.allocateSlot(slot);
        if (wasPending != null && !pendingSlots.containsKey(slot.getSlotId())) {
            onPendingSlotRemoved(wasPending);
        }
        publishSnapshot();
    }

    @Override
    protected LogicalSlot releaseSlotImpl(TUniqueId slotId) {
        LogicalSlot wasPending = pendingSlots.get(slotId);
        LogicalSlot released = super.releaseSlotImpl(slotId);
        if (released != null) {
            if (wasPending != null && !pendingSlots.containsKey(slotId)) {
                onPendingSlotRemoved(wasPending);
            }
            publishSnapshot();
        }
        return released;
    }

    @Override
    public Collection<LogicalSlot> peakSlotsToAllocate() {
        if (suspended) {
            return Collections.emptyList();
        }
        try {
            return slotSelectionStrategy.peakSlotsToAllocate(this);
        } finally {
            publishSnapshot();
        }
    }

    @Override
    public Collection<LogicalSlot> getSlots() {
        return new ArrayList<>(super.getSlots());
    }

    private void onPendingSlotAdded(LogicalSlot slot) {
        int physicalSlots = slot.getNumPhysicalSlots();
        pendingRequiredSlotsSum += physicalSlots;
        pendingPhysicalSlotCounts.merge(physicalSlots, 1, Integer::sum);
        pendingStartTimeCounts.merge(slot.getStartTimeMs(), 1, Integer::sum);
    }

    private void onPendingSlotRemoved(LogicalSlot slot) {
        int physicalSlots = slot.getNumPhysicalSlots();
        pendingRequiredSlotsSum -= physicalSlots;
        decrementCount(pendingPhysicalSlotCounts, physicalSlots);
        decrementCount(pendingStartTimeCounts, slot.getStartTimeMs());
    }

    private static <K> void decrementCount(TreeMap<K, Integer> counts, K key) {
        Integer current = counts.get(key);
        if (current == null) {
            return;
        }
        if (current <= 1) {
            counts.remove(key);
        } else {
            counts.put(key, current - 1);
        }
    }

    private void publishSnapshot() {
        long pendingLen = pendingSlots.size();
        int concurrency = allocatedSlots.size();
        int allocatedNum = numAllocatedSlots;

        boolean hasPending = pendingLen > 0;
        Optional<Integer> maxRequiredOpt = hasPending && !pendingPhysicalSlotCounts.isEmpty()
                ? Optional.of(pendingPhysicalSlotCounts.lastKey())
                : Optional.empty();
        Optional<Integer> sumRequiredOpt = hasPending
                ? Optional.of(pendingRequiredSlotsSum)
                : Optional.empty();
        long earliestStartMs = hasPending && !pendingStartTimeCounts.isEmpty()
                ? pendingStartTimeCounts.firstKey()
                : -1L;

        Optional<Integer> maxSlotsOpt = Optional.empty();
        if (slotSelectionStrategy instanceof SlotSelectionStrategyV2 v2Strategy) {
            QueryQueueOptions opts = v2Strategy.getOpts();
            if (opts != null && opts.isEnableQueryQueueV2() && opts.v2() != null) {
                maxSlotsOpt = Optional.of(opts.v2().getTotalSlots());
            }
        }

        this.snapshot = new Snapshot(
                concurrency,
                pendingLen,
                allocatedNum,
                maxRequiredOpt,
                sumRequiredOpt,
                earliestStartMs,
                maxSlotsOpt);
    }

    private static final class Snapshot {
        private static final Snapshot EMPTY = new Snapshot(
                0, 0L, 0, Optional.empty(), Optional.empty(), -1L, Optional.empty());

        private final int currentConcurrency;
        private final long queuePendingLength;
        private final int numAllocatedSlots;
        private final Optional<Integer> maxRequiredSlots;
        private final Optional<Integer> sumRequiredSlots;
        private final long earliestPendingStartTimeMs;
        private final Optional<Integer> maxSlots;

        private Snapshot(int currentConcurrency,
                         long queuePendingLength,
                         int numAllocatedSlots,
                         Optional<Integer> maxRequiredSlots,
                         Optional<Integer> sumRequiredSlots,
                         long earliestPendingStartTimeMs,
                         Optional<Integer> maxSlots) {
            this.currentConcurrency = currentConcurrency;
            this.queuePendingLength = queuePendingLength;
            this.numAllocatedSlots = numAllocatedSlots;
            this.maxRequiredSlots = maxRequiredSlots;
            this.sumRequiredSlots = sumRequiredSlots;
            this.earliestPendingStartTimeMs = earliestPendingStartTimeMs;
            this.maxSlots = maxSlots;
        }
    }
}
