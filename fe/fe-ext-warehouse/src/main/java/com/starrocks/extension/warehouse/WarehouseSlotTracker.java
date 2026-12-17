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
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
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
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import com.starrocks.warehouse.cngroup.WarehouseComputeResourceProvider;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Per-warehouse {@link BaseSlotTracker} isolating slot queues, V1/V2 admission strategies,
 * suspension state, and thread-safe metric snapshots for a single warehouse.
 *
 * <p>For single-CNGroup warehouses, executes the exact Phase 1 single-tracker path.
 * For multi-CNGroup {@link ManagedWarehouse} instances, delegates per-CNGroup slot tracking
 * to child {@link CNGroupSlotTracker} instances keyed by {@code workerGroupId}, enforces
 * warehouse-wide pending caps and rotating-cursor dual-limit admission, and exposes lock-free
 * aggregate snapshots and {@link TCNGroupLoadInfo} views.
 *
 * <p>All slot map mutations and {@link #suspended} transitions happen strictly on
 * {@code MultiWarehouseSlotManager.RequestWorker}; cross-thread readers (SHOW statements,
 * information_schema views, Prometheus metrics, load sync) read only immutable volatile state.
 */
public class WarehouseSlotTracker extends BaseSlotTracker {
    private final MultiWarehouseSlotManager slotManager;

    private volatile Warehouse warehouse;
    private volatile String cachedWarehouseName;
    private volatile Snapshot snapshot = Snapshot.EMPTY;
    private volatile boolean multiGroupMode;
    private volatile List<CNGroupSlotTracker> cnGroupTrackersView = Collections.emptyList();

    // Accessed strictly on RequestWorker.
    private boolean suspended;
    private int pendingRequiredSlotsSum = 0;
    private final TreeMap<Integer, Integer> pendingPhysicalSlotCounts = new TreeMap<>();
    private final TreeMap<Long, Integer> pendingStartTimeCounts = new TreeMap<>();

    // Multi-CNGroup state, accessed strictly on RequestWorker.
    private final LinkedHashMap<Long, CNGroupSlotTracker> cnGroupTrackers = new LinkedHashMap<>();
    private final Map<TUniqueId, CNGroupSlotTracker> slotIdToGroupTracker = new HashMap<>();
    private final Map<TUniqueId, LogicalSlot> rejectedSlotsOnWorker = new HashMap<>();
    private long primaryWorkerGroupId = LogicalSlot.ABSENT_WORKER_GROUP_ID;
    private int nextGroupCursor = 0;
    private int warehouseAllocatedInRound = 0;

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
        if (warehouse instanceof ManagedWarehouse managedWarehouse) {
            this.primaryWorkerGroupId = managedWarehouse.getPrimaryWorkerGroupId();
            if (managedWarehouse.hasMultipleCNGroups()) {
                initMultiCNGroupTrackers(managedWarehouse);
            }
        }
    }

    private void initMultiCNGroupTrackers(ManagedWarehouse managedWarehouse) {
        cnGroupTrackers.clear();
        for (CNGroupMeta cg : managedWarehouse.getOrderedCNGroups()) {
            cnGroupTrackers.put(cg.getWorkerGroupId(),
                    new CNGroupSlotTracker(slotManager, resourceUsageMonitor, this, cg));
        }
        cnGroupTrackersView = List.copyOf(cnGroupTrackers.values());
        multiGroupMode = true;
        publishAggregateSnapshot();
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

    static List<ComputeNode> resolveAliveNodesForCNGroup(long warehouseId, long workerGroupId) {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        if (gsm == null) {
            return Collections.emptyList();
        }
        WarehouseManager warehouseMgr = gsm.getWarehouseMgr();
        if (warehouseMgr != null) {
            ComputeResourceProvider provider = warehouseMgr.getComputeResourceProvider();
            if (provider != null && (gsm.getStarOSAgent() != null
                    || provider.getClass() != WarehouseComputeResourceProvider.class)) {
                try {
                    ComputeResource cr = provider.ofComputeResource(warehouseId, workerGroupId);
                    List<ComputeNode> nodes = provider.getAliveComputeNodes(cr);
                    if (nodes != null) {
                        return nodes.stream().filter(Objects::nonNull).collect(Collectors.toList());
                    }
                } catch (Exception ignored) {
                    // Fall through to SystemInfoService in partially mocked contexts.
                }
            }
        }
        SystemInfoService clusterInfo = getClusterInfo();
        if (clusterInfo == null) {
            return Collections.emptyList();
        }
        return clusterInfo.backendAndComputeNodeStream()
                .filter(node -> node != null
                        && node.getWarehouseId() == warehouseId
                        && node.getWorkerGroupId() == workerGroupId
                        && node.isAlive())
                .collect(Collectors.toList());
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
        if (updated instanceof ManagedWarehouse managedWarehouse) {
            this.primaryWorkerGroupId = managedWarehouse.getPrimaryWorkerGroupId();
        }
    }

    /**
     * Synchronizes child {@link CNGroupSlotTracker} instances with an updated {@link ManagedWarehouse}
     * on {@code RequestWorker}. Preserves the Phase 1 fast path for single-CNGroup warehouses.
     */
    void syncCNGroups(ManagedWarehouse managedWarehouse) {
        if (managedWarehouse == null) {
            return;
        }
        updateWarehouse(managedWarehouse);
        List<CNGroupMeta> orderedGroups = managedWarehouse.getOrderedCNGroups();
        if (managedWarehouse.hasMultipleCNGroups()) {
            LinkedHashMap<Long, CNGroupSlotTracker> nextMap = new LinkedHashMap<>();
            for (CNGroupMeta cg : orderedGroups) {
                long wgId = cg.getWorkerGroupId();
                CNGroupSlotTracker existing = cnGroupTrackers.get(wgId);
                if (existing != null) {
                    existing.setDisabled(!cg.isEnabled());
                    nextMap.put(wgId, existing);
                } else {
                    nextMap.put(wgId, new CNGroupSlotTracker(slotManager, resourceUsageMonitor, this, cg));
                }
            }
            cnGroupTrackers.clear();
            cnGroupTrackers.putAll(nextMap);
            slotIdToGroupTracker.values().removeIf(child -> !cnGroupTrackers.containsKey(child.getWorkerGroupId()));
            cnGroupTrackersView = List.copyOf(cnGroupTrackers.values());
            multiGroupMode = true;
            publishAggregateSnapshot();
        } else if (multiGroupMode) {
            LinkedHashMap<Long, CNGroupSlotTracker> nextMap = new LinkedHashMap<>();
            for (CNGroupMeta cg : orderedGroups) {
                CNGroupSlotTracker existing = cnGroupTrackers.get(cg.getWorkerGroupId());
                if (existing != null) {
                    existing.setDisabled(!cg.isEnabled());
                    nextMap.put(cg.getWorkerGroupId(), existing);
                }
            }
            cnGroupTrackers.clear();
            cnGroupTrackers.putAll(nextMap);
            slotIdToGroupTracker.values().removeIf(child -> !cnGroupTrackers.containsKey(child.getWorkerGroupId()));
            boolean anyActiveChildSlots = cnGroupTrackers.values().stream()
                    .anyMatch(c -> c.getCurrentCurrencyOnWorker() > 0 || c.getPendingCountOnWorker() > 0);
            if (!anyActiveChildSlots) {
                cnGroupTrackers.clear();
                slotIdToGroupTracker.clear();
                cnGroupTrackersView = Collections.emptyList();
                multiGroupMode = false;
                publishSnapshot();
            } else {
                cnGroupTrackersView = List.copyOf(cnGroupTrackers.values());
                publishAggregateSnapshot();
            }
        }
    }

    void disableCNGroup(long workerGroupId) {
        if (!multiGroupMode) {
            return;
        }
        CNGroupSlotTracker child = cnGroupTrackers.get(workerGroupId);
        if (child != null) {
            child.setDisabled(true);
            publishAggregateSnapshot();
        }
    }

    void enableCNGroup(long workerGroupId) {
        if (!multiGroupMode) {
            return;
        }
        CNGroupSlotTracker child = cnGroupTrackers.get(workerGroupId);
        if (child != null) {
            child.setDisabled(false);
            publishAggregateSnapshot();
        }
    }

    void dropCNGroup(long workerGroupId) {
        if (!multiGroupMode) {
            return;
        }
        CNGroupSlotTracker removed = cnGroupTrackers.remove(workerGroupId);
        if (removed != null) {
            slotIdToGroupTracker.values().removeIf(child -> child == removed);
            cnGroupTrackersView = List.copyOf(cnGroupTrackers.values());
            publishAggregateSnapshot();
        }
    }

    boolean isMultiCNGroupMode() {
        return multiGroupMode;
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

    int getCurrentRoundWarehouseRunning() {
        return getCurrentRunningCountOnWorker() + warehouseAllocatedInRound;
    }

    int getPendingCountOnWorker() {
        int total = pendingSlots.size();
        if (multiGroupMode) {
            for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
                total += child.getPendingCountOnWorker();
            }
        }
        return total;
    }

    private int getCurrentRunningCountOnWorker() {
        int total = allocatedSlots.size();
        if (multiGroupMode) {
            for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
                total += child.getCurrentCurrencyOnWorker();
            }
        }
        return total;
    }

    List<LogicalSlot> copyPendingSlotsOnWorker() {
        if (!multiGroupMode) {
            return new ArrayList<>(pendingSlots.values());
        }
        List<LogicalSlot> all = new ArrayList<>(pendingSlots.values());
        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            all.addAll(child.copyPendingSlotsOnWorker());
        }
        return all;
    }

    List<LogicalSlot> copyAllocatedSlotsOnWorker() {
        if (!multiGroupMode) {
            return new ArrayList<>(allocatedSlots.values());
        }
        List<LogicalSlot> all = new ArrayList<>(allocatedSlots.values());
        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            all.addAll(child.copyAllocatedSlotsOnWorker());
        }
        return all;
    }

    List<LogicalSlot> copyPendingSlotsForCNGroupOnWorker(long workerGroupId) {
        if (!multiGroupMode) {
            return Collections.emptyList();
        }
        CNGroupSlotTracker child = cnGroupTrackers.get(workerGroupId);
        return child == null ? Collections.emptyList() : child.copyPendingSlotsOnWorker();
    }

    List<LogicalSlot> copyAllocatedSlotsForCNGroupOnWorker(long workerGroupId) {
        if (!multiGroupMode) {
            return Collections.emptyList();
        }
        CNGroupSlotTracker child = cnGroupTrackers.get(workerGroupId);
        return child == null ? Collections.emptyList() : child.copyAllocatedSlotsOnWorker();
    }

    void refreshStrategyOptionsOnWorker() {
        if (!multiGroupMode) {
            if (slotSelectionStrategy instanceof SlotSelectionStrategyV2 v2Strategy) {
                v2Strategy.updateOptionsPeriodically();
                publishSnapshot();
            }
            return;
        }
        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            child.refreshStrategyOptionsOnWorker();
        }
        publishAggregateSnapshot();
    }

    List<TCNGroupLoadInfo> buildCNGroupLoadInfos() {
        List<CNGroupMetricSample> samples = collectCNGroupMetricSamples();
        if (samples.isEmpty()) {
            return Collections.emptyList();
        }
        List<TCNGroupLoadInfo> infos = new ArrayList<>(samples.size());
        for (CNGroupMetricSample sample : samples) {
            infos.add(sample.toThrift());
        }
        return Collections.unmodifiableList(infos);
    }

    List<CNGroupMetricSample> collectCNGroupMetricSamples() {
        String whName = getWarehouseName();
        if (multiGroupMode) {
            List<CNGroupSlotTracker> children = cnGroupTrackersView;
            if (children.isEmpty()) {
                return Collections.emptyList();
            }
            List<CNGroupMetricSample> result = new ArrayList<>(children.size());
            for (CNGroupSlotTracker child : children) {
                result.add(buildMetricSampleForChild(whName, child));
            }
            return result;
        }
        Warehouse wh = this.warehouse;
        if (wh instanceof ManagedWarehouse managedWarehouse) {
            List<CNGroupMeta> groups = managedWarehouse.getOrderedCNGroups();
            if (groups.isEmpty()) {
                return Collections.emptyList();
            }
            CNGroupMeta primary = groups.get(0);
            return Collections.singletonList(buildMetricSampleForSingleGroup(whName, primary));
        }
        return Collections.emptyList();
    }

    private CNGroupMetricSample buildMetricSampleForChild(String whName, CNGroupSlotTracker child) {
        long wgId = child.getWorkerGroupId();
        List<ComputeNode> aliveNodes = resolveAliveNodesForCNGroup(warehouseId, wgId);
        NodeTelemetry telemetry = computeNodeTelemetry(aliveNodes);
        double memLimit = slotManager.getQueryQueueMemUsedPctLimit(warehouseId, wgId);
        boolean memoryGateBlocked = memLimit > 0.0 && telemetry.hasFreshNode && telemetry.maxMemUsedPct >= memLimit;
        int effectiveMaxSlots = child.getEffectiveMaxSlots(aliveNodes.size());
        int effectiveRemainSlots = child.getEffectiveRemainSlots(aliveNodes.size());
        int concurrencyLimit = slotManager.getQueryQueueConcurrencyLimit(warehouseId, wgId);
        return new CNGroupMetricSample(
                warehouseId,
                whName,
                child.getCnGroupId(),
                child.getCnGroupName(),
                wgId,
                child.getQueuePendingLength(),
                child.getCurrentCurrency(),
                effectiveMaxSlots,
                effectiveRemainSlots,
                child.getEarliestQueryWaitTimeSecond(),
                aliveNodes.size(),
                telemetry.maxCpuUsedPermille,
                telemetry.maxMemUsedPct,
                memoryGateBlocked,
                child.getNumAllocatedSlots(),
                concurrencyLimit);
    }

    private CNGroupMetricSample buildMetricSampleForSingleGroup(String whName, CNGroupMeta group) {
        long wgId = group.getWorkerGroupId();
        List<ComputeNode> aliveNodes = resolveAliveNodesForCNGroup(warehouseId, wgId);
        NodeTelemetry telemetry = computeNodeTelemetry(aliveNodes);
        double memLimit = slotManager.getQueryQueueMemUsedPctLimit(warehouseId, wgId);
        boolean memoryGateBlocked = memLimit > 0.0 && telemetry.hasFreshNode && telemetry.maxMemUsedPct >= memLimit;
        Snapshot snap = snapshot;
        int effectiveMaxSlots = (!group.isEnabled() || aliveNodes.isEmpty())
                ? 0
                : QueryQueueOptions.correctSlotNum(snap.maxSlots.orElse(0));
        int effectiveRemainSlots = (!group.isEnabled() || aliveNodes.isEmpty())
                ? 0
                : Math.max(0, effectiveMaxSlots - snap.numAllocatedSlots);
        int concurrencyLimit = slotManager.getQueryQueueConcurrencyLimit(warehouseId, wgId);
        return new CNGroupMetricSample(
                warehouseId,
                whName,
                group.getId(),
                group.getName(),
                wgId,
                snap.queuePendingLength,
                snap.currentConcurrency,
                effectiveMaxSlots,
                effectiveRemainSlots,
                getEarliestQueryWaitTimeSecond(),
                aliveNodes.size(),
                telemetry.maxCpuUsedPermille,
                telemetry.maxMemUsedPct,
                memoryGateBlocked,
                snap.numAllocatedSlots,
                concurrencyLimit);
    }

    private static NodeTelemetry computeNodeTelemetry(List<ComputeNode> aliveNodes) {
        int maxCpu = 0;
        double maxMem = 0.0;
        boolean hasFresh = false;
        for (ComputeNode node : aliveNodes) {
            if (node == null || !node.isAlive() || !node.isResourceUsageFresh()) {
                continue;
            }
            hasFresh = true;
            int cpu = Math.max(0, node.getCpuUsedPermille());
            if (cpu > maxCpu) {
                maxCpu = cpu;
            }
            double mem = Math.max(0.0, node.getMemUsedPct());
            if (mem > maxMem) {
                maxMem = mem;
            }
        }
        return new NodeTelemetry(maxCpu, maxMem, hasFresh);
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
        if (!multiGroupMode) {
            return snapshot.maxSlots;
        }
        if (!slotManager.isEnableQueryQueueV2(warehouseId)) {
            return Optional.empty();
        }
        int totalMaxSlots = 0;
        for (CNGroupSlotTracker child : cnGroupTrackersView) {
            int aliveNodes = resolveAliveNodesForCNGroup(warehouseId, child.getWorkerGroupId()).size();
            totalMaxSlots += child.getEffectiveMaxSlots(aliveNodes);
        }
        return Optional.of(totalMaxSlots);
    }

    @Override
    public Optional<Integer> getRemainSlots() {
        if (!multiGroupMode) {
            Snapshot snap = snapshot;
            return snap.maxSlots.map(s -> Math.max(0, s - snap.numAllocatedSlots));
        }
        if (!slotManager.isEnableQueryQueueV2(warehouseId)) {
            return Optional.empty();
        }
        int totalRemainSlots = 0;
        for (CNGroupSlotTracker child : cnGroupTrackersView) {
            int aliveNodes = resolveAliveNodesForCNGroup(warehouseId, child.getWorkerGroupId()).size();
            totalRemainSlots += child.getEffectiveRemainSlots(aliveNodes);
        }
        return Optional.of(totalRemainSlots);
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
        if (maxQueuedQueries > 0 && getPendingCountOnWorker() >= maxQueuedQueries) {
            return false;
        }
        return true;
    }

    @Override
    public boolean requireSlot(LogicalSlot slot) {
        if (suspended) {
            if (slotManager.isOnRequestWorker()) {
                String errMsg = ErrorCode.ERR_WAREHOUSE_SUSPENDED.formatErrorMsg(getWarehouseName());
                rejectedSlotsOnWorker.put(slot.getSlotId(), slot);
                slotManager.recordPendingRejectionOnWorker(slot, errMsg);
                return true;
            }
            return false;
        }
        if (!multiGroupMode) {
            if (slot.getWorkerGroupId() >= 0L
                    && primaryWorkerGroupId >= 0L
                    && slot.getWorkerGroupId() != primaryWorkerGroupId) {
                return rejectMissingCNGroup(slot, slot.getWorkerGroupId());
            }
            boolean existed = slots.containsKey(slot.getSlotId());
            boolean accepted = super.requireSlot(slot);
            if (accepted && !existed && pendingSlots.containsKey(slot.getSlotId())) {
                onPendingSlotAdded(slot);
                publishSnapshot();
            }
            return accepted;
        }
        long targetWgId = slot.getWorkerGroupId() >= 0L ? slot.getWorkerGroupId() : primaryWorkerGroupId;
        CNGroupSlotTracker child = cnGroupTrackers.get(targetWgId);
        if (child == null) {
            return rejectMissingCNGroup(slot, targetWgId);
        }
        // Disabled CNGroups still accept already-routed slots to drain cleanly.
        boolean accepted = child.requireSlot(slot);
        if (accepted) {
            slotIdToGroupTracker.put(slot.getSlotId(), child);
            publishAggregateSnapshot();
        }
        return accepted;
    }

    private boolean rejectMissingCNGroup(LogicalSlot slot, long workerGroupId) {
        if (slotManager.isOnRequestWorker()) {
            String errMsg = "CNGroup with workerGroupId " + workerGroupId
                    + " does not exist or has been dropped in warehouse '" + getWarehouseName() + "'";
            rejectedSlotsOnWorker.put(slot.getSlotId(), slot);
            slotManager.recordPendingRejectionOnWorker(slot, errMsg);
            return true;
        }
        return false;
    }

    @Override
    public void allocateSlot(LogicalSlot slot) {
        if (!multiGroupMode) {
            LogicalSlot wasPending = pendingSlots.get(slot.getSlotId());
            super.allocateSlot(slot);
            if (wasPending != null && !pendingSlots.containsKey(slot.getSlotId())) {
                onPendingSlotRemoved(wasPending);
            }
            publishSnapshot();
            return;
        }
        CNGroupSlotTracker child = slotIdToGroupTracker.get(slot.getSlotId());
        if (child != null) {
            child.allocateSlot(slot);
        } else if (slots.containsKey(slot.getSlotId())) {
            LogicalSlot wasPending = pendingSlots.get(slot.getSlotId());
            super.allocateSlot(slot);
            if (wasPending != null && !pendingSlots.containsKey(slot.getSlotId())) {
                onPendingSlotRemoved(wasPending);
            }
        }
        publishAggregateSnapshot();
    }

    @Override
    protected LogicalSlot releaseSlotImpl(TUniqueId slotId) {
        LogicalSlot rejected = rejectedSlotsOnWorker.remove(slotId);
        if (rejected != null) {
            return rejected;
        }
        if (!multiGroupMode) {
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
        CNGroupSlotTracker child = slotIdToGroupTracker.remove(slotId);
        if (child != null) {
            LogicalSlot released = child.releaseSlotImpl(slotId);
            publishAggregateSnapshot();
            return released;
        }
        LogicalSlot wasPending = pendingSlots.get(slotId);
        LogicalSlot released = super.releaseSlotImpl(slotId);
        if (released != null) {
            if (wasPending != null && !pendingSlots.containsKey(slotId)) {
                onPendingSlotRemoved(wasPending);
            }
            publishAggregateSnapshot();
        }
        return released;
    }

    @Override
    public Collection<LogicalSlot> peakSlotsToAllocate() {
        if (suspended) {
            return Collections.emptyList();
        }
        if (!multiGroupMode) {
            try {
                return slotSelectionStrategy.peakSlotsToAllocate(this);
            } finally {
                publishSnapshot();
            }
        }
        warehouseAllocatedInRound = 0;
        List<LogicalSlot> allPicked = new ArrayList<>();
        try {
            if (!pendingSlots.isEmpty()) {
                Collection<LogicalSlot> legacyPicked = slotSelectionStrategy.peakSlotsToAllocate(this);
                allPicked.addAll(legacyPicked);
                warehouseAllocatedInRound += legacyPicked.size();
            }
            List<CNGroupSlotTracker> ordered = new ArrayList<>(cnGroupTrackers.values());
            int groupCount = ordered.size();
            if (groupCount > 0) {
                int startCursor = Math.floorMod(nextGroupCursor, groupCount);
                int nextCursor = startCursor;
                for (int i = 0; i < groupCount; i++) {
                    int idx = (startCursor + i) % groupCount;
                    CNGroupSlotTracker child = ordered.get(idx);
                    Collection<LogicalSlot> picked = child.peakSlotsToAllocate();
                    if (!picked.isEmpty()) {
                        allPicked.addAll(picked);
                        warehouseAllocatedInRound += picked.size();
                        nextCursor = (idx + 1) % groupCount;
                    }
                }
                nextGroupCursor = nextCursor;
            }
            return allPicked;
        } finally {
            warehouseAllocatedInRound = 0;
            publishAggregateSnapshot();
        }
    }

    @Override
    public List<LogicalSlot> peakExpiredSlots() {
        if (!multiGroupMode) {
            return super.peakExpiredSlots();
        }
        List<LogicalSlot> expired = new ArrayList<>(super.peakExpiredSlots());
        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            expired.addAll(child.peakExpiredSlots());
        }
        return expired;
    }

    @Override
    public long getMinExpiredTimeMs() {
        if (!multiGroupMode) {
            return super.getMinExpiredTimeMs();
        }
        long minExpired = super.getMinExpiredTimeMs();
        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            long childMin = child.getMinExpiredTimeMs();
            if (childMin > 0L && (minExpired == 0L || childMin < minExpired)) {
                minExpired = childMin;
            }
        }
        return minExpired;
    }

    @Override
    public Collection<LogicalSlot> getSlots() {
        if (!multiGroupMode) {
            return new ArrayList<>(super.getSlots());
        }
        List<LogicalSlot> result = new ArrayList<>(slots.values());
        for (CNGroupSlotTracker child : cnGroupTrackersView) {
            result.addAll(child.getActiveSlots());
        }
        if (Config.max_query_queue_history_slots_number > 0) {
            List<LogicalSlot> histories = new ArrayList<>(getHistorySlots());
            if (!histories.isEmpty()) {
                Collections.reverse(histories);
                result.addAll(histories);
            }
        }
        return result;
    }

    @Override
    public LogicalSlot getSlot(TUniqueId slotId) {
        LogicalSlot found = super.getSlot(slotId);
        if (found != null || !multiGroupMode) {
            return found;
        }
        for (CNGroupSlotTracker child : cnGroupTrackersView) {
            found = child.getSlot(slotId);
            if (found != null) {
                return found;
            }
        }
        return null;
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

    private void publishAggregateSnapshot() {
        long pendingLen = pendingSlots.size();
        int concurrency = allocatedSlots.size();
        int allocatedNum = numAllocatedSlots;
        int sumRequired = pendingSlots.isEmpty() ? 0 : pendingRequiredSlotsSum;
        Integer maxRequired = pendingPhysicalSlotCounts.isEmpty() ? null : pendingPhysicalSlotCounts.lastKey();
        long earliestStartMs = pendingStartTimeCounts.isEmpty() ? -1L : pendingStartTimeCounts.firstKey();

        for (CNGroupSlotTracker child : cnGroupTrackers.values()) {
            pendingLen += child.getQueuePendingLength();
            concurrency += child.getCurrentCurrency();
            allocatedNum += child.getNumAllocatedSlots();
            Optional<Integer> childMaxReq = child.getMaxRequiredSlots();
            if (childMaxReq.isPresent()) {
                maxRequired = maxRequired == null ? childMaxReq.get() : Math.max(maxRequired, childMaxReq.get());
            }
            Optional<Integer> childSumReq = child.getSumRequiredSlots();
            if (childSumReq.isPresent()) {
                sumRequired += childSumReq.get();
            }
            long childEarliest = child.getEarliestPendingStartTimeMs();
            if (childEarliest >= 0L && (earliestStartMs < 0L || childEarliest < earliestStartMs)) {
                earliestStartMs = childEarliest;
            }
        }

        boolean hasPending = pendingLen > 0L;
        this.snapshot = new Snapshot(
                concurrency,
                pendingLen,
                allocatedNum,
                hasPending ? Optional.ofNullable(maxRequired) : Optional.empty(),
                hasPending ? Optional.of(sumRequired) : Optional.empty(),
                hasPending ? earliestStartMs : -1L,
                Optional.empty());
    }

    private record NodeTelemetry(int maxCpuUsedPermille, double maxMemUsedPct, boolean hasFreshNode) {
    }

    record CNGroupMetricSample(
            long warehouseId,
            String warehouseName,
            long cnGroupId,
            String cnGroupName,
            long workerGroupId,
            long pendingQueries,
            long runningQueries,
            int effectiveMaxSlots,
            int effectiveRemainSlots,
            double oldestPendingWaitSec,
            int aliveNodes,
            int maxCpuUsedPermille,
            double maxMemUsedPct,
            boolean memoryGateBlocked,
            int allocatedSlots,
            int concurrencyLimit) {

        TCNGroupLoadInfo toThrift() {
            TCNGroupLoadInfo info = new TCNGroupLoadInfo();
            info.setCngroup_id(cnGroupId);
            info.setWorker_group_id(workerGroupId);
            info.setRunning_queries((int) Math.min(Integer.MAX_VALUE, runningQueries));
            info.setPending_queries((int) Math.min(Integer.MAX_VALUE, pendingQueries));
            info.setConcurrency_limit(concurrencyLimit);
            info.setMax_mem_used_pct(maxMemUsedPct);
            info.setMax_cpu_used_permille(maxCpuUsedPermille);
            info.setMemory_gate_blocked(memoryGateBlocked);
            info.setAlive_nodes(aliveNodes);
            info.setAllocated_slots(allocatedSlots);
            info.setMax_slots(effectiveMaxSlots);
            return info;
        }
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
