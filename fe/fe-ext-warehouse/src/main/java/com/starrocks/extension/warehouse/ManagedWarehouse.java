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
import com.google.common.collect.Lists;
import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.proc.BaseProcResult;
import com.starrocks.common.proc.ProcResult;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.warehouse.cngroup.AlterCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.CreateCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.DropCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.EnableDisableCnGroupStmt;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;

import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Persisted, user-managed virtual warehouse for shared-data multi-warehouse execution.
 * Supports a primary {@link CNGroupMeta#DEFAULT_CNGROUP_NAME} and optional secondary burst CNGroups.
 */
public class ManagedWarehouse extends Warehouse {
    private static final ImmutableList<String> CLUSTER_PROC_TITLES = ImmutableList.of(
            "CNGroupId", "CNGroupName", "WorkerGroupId", "Enabled",
            "AliveNodes", "TotalNodes", "RunningSql", "QueuedSql",
            "Priority", "Properties", "Comment", "CreatedOn", "CoreMismatch");

    private static final Comparator<CNGroupMeta> SECONDARY_CNGROUP_COMPARATOR =
            Comparator.comparingInt(CNGroupMeta::getPriority)
                    .thenComparingLong(CNGroupMeta::getCreateTime)
                    .thenComparingLong(CNGroupMeta::getId);

    @SerializedName(value = "state")
    private WarehouseState state;
    @SerializedName(value = "createTime")
    private long createTime;
    @SerializedName(value = "resumeTime")
    private long resumeTime;
    @SerializedName(value = "updateTime")
    private long updateTime;
    @SerializedName(value = "cnGroups")
    private Map<Long, CNGroupMeta> cnGroups;
    @SerializedName(value = "properties")
    private Map<String, String> properties;

    /**
     * No-arg constructor for Gson deserialization.
     */
    protected ManagedWarehouse() {
        super(0L, "", "");
        this.state = WarehouseState.RUNNING;
        this.cnGroups = new LinkedHashMap<>();
        this.properties = new LinkedHashMap<>();
    }

    public ManagedWarehouse(long id, String name, String comment, WarehouseState state,
                            long createTime, long resumeTime, long updateTime,
                            Map<Long, CNGroupMeta> cnGroups, Map<String, String> properties) {
        super(id, Objects.requireNonNull(name, "name cannot be null"), comment == null ? "" : comment);
        this.state = Objects.requireNonNull(state, "state cannot be null");
        this.createTime = createTime;
        this.resumeTime = resumeTime;
        this.updateTime = updateTime;
        this.cnGroups = cnGroups == null ? new LinkedHashMap<>() : new LinkedHashMap<>(cnGroups);
        this.properties = copyPropertiesWithoutComment(properties);
    }

    /**
     * Creates a new {@link WarehouseState#RUNNING} warehouse with a single default CNGroup.
     */
    public static ManagedWarehouse create(long id, String name, String comment,
                                          long cnGroupId, long workerGroupId,
                                          Map<String, String> properties, long nowMs) {
        CNGroupMeta defaultGroup = new CNGroupMeta(
                cnGroupId, CNGroupMeta.DEFAULT_CNGROUP_NAME, workerGroupId, true, nowMs, Collections.emptyMap());
        Map<Long, CNGroupMeta> groups = new LinkedHashMap<>();
        groups.put(cnGroupId, defaultGroup);
        return new ManagedWarehouse(id, name, comment, WarehouseState.RUNNING,
                nowMs, nowMs, nowMs, groups, properties);
    }

    private static Map<String, String> copyPropertiesWithoutComment(Map<String, String> props) {
        Map<String, String> copy = new LinkedHashMap<>();
        if (props != null) {
            copy.putAll(props);
            copy.remove(WarehousePropertyValidator.PROP_COMMENT);
        }
        return copy;
    }

    public WarehouseState getState() {
        return state == null ? WarehouseState.RUNNING : state;
    }

    public long getCreateTime() {
        return createTime;
    }

    @Override
    public long getResumeTime() {
        return resumeTime;
    }

    public long getUpdateTime() {
        return updateTime;
    }

    public Map<Long, CNGroupMeta> getCnGroups() {
        return cnGroups == null ? Collections.emptyMap() : Collections.unmodifiableMap(cnGroups);
    }

    public Map<String, String> getProperties() {
        return properties == null ? Collections.emptyMap() : Collections.unmodifiableMap(properties);
    }

    public Optional<String> getProperty(String key) {
        if (properties == null || key == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(properties.get(key));
    }

    /**
     * Returns all CNGroups with {@link CNGroupMeta#DEFAULT_CNGROUP_NAME} ALWAYS at index 0,
     * followed by secondary CNGroups sorted by {@code (priority asc, createTime asc, id asc)}.
     */
    public List<CNGroupMeta> getOrderedCNGroups() {
        if (cnGroups == null || cnGroups.isEmpty()) {
            return Collections.emptyList();
        }
        CNGroupMeta primary = null;
        List<CNGroupMeta> secondaries = new ArrayList<>(cnGroups.size());
        for (CNGroupMeta meta : cnGroups.values()) {
            if (meta == null) {
                continue;
            }
            if (primary == null && CNGroupMeta.DEFAULT_CNGROUP_NAME.equals(meta.getName())) {
                primary = meta;
            } else {
                secondaries.add(meta);
            }
        }
        secondaries.sort(SECONDARY_CNGROUP_COMPARATOR);
        List<CNGroupMeta> ordered = new ArrayList<>(secondaries.size() + (primary != null ? 1 : 0));
        if (primary != null) {
            ordered.add(primary);
        }
        ordered.addAll(secondaries);
        return Collections.unmodifiableList(ordered);
    }

    public CNGroupMeta getCNGroupByName(String name) {
        if (Strings.isNullOrEmpty(name) || cnGroups == null) {
            return null;
        }
        for (CNGroupMeta meta : cnGroups.values()) {
            if (meta != null && name.equals(meta.getName())) {
                return meta;
            }
        }
        return null;
    }

    public CNGroupMeta getCNGroupByWorkerGroupId(long workerGroupId) {
        if (cnGroups == null) {
            return null;
        }
        for (CNGroupMeta meta : cnGroups.values()) {
            if (meta != null && meta.getWorkerGroupId() == workerGroupId) {
                return meta;
            }
        }
        return null;
    }

    public boolean hasMultipleCNGroups() {
        return cnGroups != null && cnGroups.size() > 1;
    }

    public long getPrimaryWorkerGroupId() {
        List<CNGroupMeta> ordered = getOrderedCNGroups();
        return ordered.isEmpty() ? -1L : ordered.get(0).getWorkerGroupId();
    }

    private Optional<CNGroupMeta> resolvePrimaryCNGroup() {
        List<CNGroupMeta> ordered = getOrderedCNGroups();
        return ordered.isEmpty() ? Optional.empty() : Optional.of(ordered.get(0));
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot transitioned to {@code newState}.
     */
    public ManagedWarehouse withState(WarehouseState newState, long nowMs) {
        Objects.requireNonNull(newState, "newState cannot be null");
        WarehouseState currentState = getState();
        if (currentState == newState) {
            return this;
        }
        long nextResumeTime = newState == WarehouseState.RUNNING ? nowMs : resumeTime;
        return new ManagedWarehouse(
                getId(), getName(), getComment(), newState,
                createTime, nextResumeTime, nowMs, cnGroups, properties);
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot with updated properties and comment.
     */
    public ManagedWarehouse withProperties(Map<String, String> mergedProps, String newComment, long nowMs) {
        String effectiveComment = newComment != null ? newComment : getComment();
        return new ManagedWarehouse(
                getId(), getName(), effectiveComment, getState(),
                createTime, resumeTime, nowMs, cnGroups, mergedProps);
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot with an added secondary CNGroup.
     */
    public ManagedWarehouse withAddedCNGroup(CNGroupMeta group, long nowMs) {
        Objects.requireNonNull(group, "group cannot be null");
        Map<Long, CNGroupMeta> nextGroups = cnGroups == null ? new LinkedHashMap<>() : new LinkedHashMap<>(cnGroups);
        if (nextGroups.containsKey(group.getId()) || getCNGroupByName(group.getName()) != null) {
            throw new IllegalArgumentException("CNGroup '" + group.getName() + "' (id=" + group.getId()
                    + ") already exists in warehouse '" + getName() + "'");
        }
        nextGroups.put(group.getId(), group);
        return new ManagedWarehouse(
                getId(), getName(), getComment(), getState(),
                createTime, resumeTime, nowMs, nextGroups, properties);
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot with the named secondary CNGroup removed.
     */
    public ManagedWarehouse withDroppedCNGroup(String name, long nowMs) {
        CNGroupMeta target = requireCNGroupByName(name);
        if (CNGroupMeta.DEFAULT_CNGROUP_NAME.equals(target.getName())) {
            throw new IllegalArgumentException("Cannot drop primary CNGroup '"
                    + CNGroupMeta.DEFAULT_CNGROUP_NAME + "' from warehouse '" + getName() + "'");
        }
        Map<Long, CNGroupMeta> nextGroups = new LinkedHashMap<>(cnGroups);
        nextGroups.remove(target.getId());
        return new ManagedWarehouse(
                getId(), getName(), getComment(), getState(),
                createTime, resumeTime, nowMs, nextGroups, properties);
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot with the named CNGroup enabled or disabled.
     */
    public ManagedWarehouse withCNGroupEnabled(String name, boolean enabled, long nowMs) {
        CNGroupMeta target = requireCNGroupByName(name);
        if (!enabled && CNGroupMeta.DEFAULT_CNGROUP_NAME.equals(target.getName())) {
            throw new IllegalArgumentException("Cannot disable primary CNGroup '"
                    + CNGroupMeta.DEFAULT_CNGROUP_NAME + "' in warehouse '" + getName() + "'");
        }
        Map<Long, CNGroupMeta> nextGroups = new LinkedHashMap<>(cnGroups);
        nextGroups.put(target.getId(), target.withEnabled(enabled, nowMs));
        return new ManagedWarehouse(
                getId(), getName(), getComment(), getState(),
                createTime, resumeTime, nowMs, nextGroups, properties);
    }

    /**
     * Returns a new {@link ManagedWarehouse} snapshot with the named CNGroup's properties/comment altered.
     */
    public ManagedWarehouse withAlteredCNGroup(String name, Map<String, String> props, String comment, long nowMs) {
        CNGroupMeta target = requireCNGroupByName(name);
        Map<Long, CNGroupMeta> nextGroups = new LinkedHashMap<>(cnGroups);
        nextGroups.put(target.getId(), target.withAltered(props, comment, nowMs));
        return new ManagedWarehouse(
                getId(), getName(), getComment(), getState(),
                createTime, resumeTime, nowMs, nextGroups, properties);
    }

    private CNGroupMeta requireCNGroupByName(String name) {
        CNGroupMeta target = getCNGroupByName(name);
        if (target == null) {
            throw new IllegalArgumentException("CNGroup '" + name + "' does not exist in warehouse '" + getName() + "'");
        }
        return target;
    }

    @Override
    public Long getAnyWorkerGroupId() {
        long workerGroupId = getPrimaryWorkerGroupId();
        return workerGroupId >= 0 ? workerGroupId : null;
    }

    @Override
    public List<Long> getWorkerGroupIds() {
        List<CNGroupMeta> ordered = getOrderedCNGroups();
        if (ordered.isEmpty()) {
            return Collections.emptyList();
        }
        return ordered.stream()
                .map(CNGroupMeta::getWorkerGroupId)
                .collect(Collectors.toUnmodifiableList());
    }

    @Override
    public void addNodeToCNGroup(ComputeNode node, String cnGroupName) throws DdlException {
        if (Strings.isNullOrEmpty(cnGroupName)) {
            long primaryWorkerGroupId = getPrimaryWorkerGroupId();
            if (primaryWorkerGroupId < 0) {
                throw new DdlException("Warehouse '" + getName() + "' has no primary CNGroup");
            }
            node.setWorkerGroupId(primaryWorkerGroupId);
            node.setWarehouseId(getId());
            return;
        }
        CNGroupMeta target = getCNGroupByName(cnGroupName);
        if (target == null) {
            throw new DdlException("CNGroup '" + cnGroupName + "' does not exist in warehouse '" + getName() + "'");
        }
        node.setWorkerGroupId(target.getWorkerGroupId());
        node.setWarehouseId(getId());
    }

    @Override
    public void validateRemoveNodeFromCNGroup(ComputeNode node, String cnGroupName) throws DdlException {
        validateRemoveNodeFromCNGroup(node, cnGroupName, System.currentTimeMillis());
    }

    void validateRemoveNodeFromCNGroup(ComputeNode node, String cnGroupName, long nowMs) throws DdlException {
        if (!Strings.isNullOrEmpty(cnGroupName)) {
            CNGroupMeta namedGroup = getCNGroupByName(cnGroupName);
            if (namedGroup == null) {
                throw new DdlException("CNGroup '" + cnGroupName + "' does not exist in warehouse '" + getName() + "'");
            }
            if (node.getWorkerGroupId() != namedGroup.getWorkerGroupId()) {
                throw new DdlException("Compute node " + node.getId()
                        + " does not belong to CNGroup '" + cnGroupName + "' of warehouse '" + getName() + "'");
            }
        }

        CNGroupMeta cg = getCNGroupByWorkerGroupId(node.getWorkerGroupId());
        if (cg == null || CNGroupMeta.DEFAULT_CNGROUP_NAME.equals(cg.getName())) {
            // Primary CNGroup preserves Phase 1 behavior.
            return;
        }

        if (!node.isAvailable()) {
            // Dead, SHUTDOWN, or decommissioned CNs are always removable.
            return;
        }

        // Condition 1: CNGroup must be disabled and past the drain quiet period.
        if (cg.isEnabled()) {
            throw new DdlException("Cannot drop available compute node " + node.getId()
                    + " from enabled CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                    + "'; disable the CNGroup and wait for it to drain first");
        }
        long quietSec = Config.warehouse_cngroup_drain_quiet_sec;
        if (quietSec > 0L) {
            long quietMs = quietSec * 1000L;
            long disabledTimeMs = cg.getDisabledTimeMs();
            long elapsedMs = disabledTimeMs > 0L ? (nowMs - disabledTimeMs) : 0L;
            if (disabledTimeMs <= 0L || elapsedMs < quietMs) {
                long remainingSec = Math.max(1L, (quietMs - Math.max(0L, elapsedMs) + 999L) / 1000L);
                throw new DdlException("Cannot drop available compute node " + node.getId()
                        + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                        + "': drain quiet period (" + quietSec + "s) has not elapsed ("
                        + remainingSec + "s remaining)");
            }
        }

        // Condition 2: Leader slot manager reports 0 pending and 0 running slots for (warehouseId, workerGroupId).
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        BaseSlotManager slotManager = gsm == null ? null : gsm.getSlotManager();
        if (slotManager != null) {
            checkNoActiveSlotsForCNGroup(node, cg, slotManager);
        }

        // Condition 3: Every alive, available CN in (warehouseId, workerGroupId) has fresh resource usage
        // and 0 running queries.
        SystemInfoService infoService = getSystemInfoService(gsm);
        boolean checkedTargetNode = false;
        if (infoService != null) {
            for (ComputeNode cn : getWarehouseComputeNodes(infoService)) {
                if (cn.getWorkerGroupId() != cg.getWorkerGroupId() || !cn.isAlive() || !cn.isAvailable()) {
                    continue;
                }
                if (cn.getId() == node.getId()) {
                    checkedTargetNode = true;
                }
                verifyNodeDrained(node, cg, cn);
            }
        }
        if (!checkedTargetNode && node.isAlive()) {
            verifyNodeDrained(node, cg, node);
        }
    }

    private void checkNoActiveSlotsForCNGroup(ComputeNode node, CNGroupMeta cg, BaseSlotManager slotManager)
            throws DdlException {
        List<TCNGroupLoadInfo> loads = slotManager.getCNGroupLoadInfos(getId());
        if (loads != null && !loads.isEmpty()) {
            for (TCNGroupLoadInfo info : loads) {
                if (info != null && info.isSetWorker_group_id()
                        && info.getWorker_group_id() == cg.getWorkerGroupId()) {
                    int running = info.isSetRunning_queries() ? info.getRunning_queries() : 0;
                    int pending = info.isSetPending_queries() ? info.getPending_queries() : 0;
                    if (running > 0 || pending > 0) {
                        throw new DdlException("Cannot drop compute node " + node.getId()
                                + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                                + "': CNGroup still has " + running + " running and "
                                + pending + " pending query slots");
                    }
                    return;
                }
            }
        }

        BaseSlotTracker tracker = slotManager.getSlotTracker(getId());
        if (tracker == null) {
            return;
        }
        Collection<LogicalSlot> slots = tracker.getSlots();
        if (slots != null && !slots.isEmpty()) {
            long activeGroupSlots = slots.stream()
                    .filter(s -> s != null
                            && s.getWorkerGroupId() == cg.getWorkerGroupId()
                            && s.getState() != LogicalSlot.State.RELEASED
                            && s.getState() != LogicalSlot.State.CANCELLED)
                    .count();
            if (activeGroupSlots > 0) {
                throw new DdlException("Cannot drop compute node " + node.getId()
                        + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                        + "': CNGroup still has " + activeGroupSlots + " active query slots");
            }
            return;
        }
        long running = tracker.getCurrentCurrency();
        long pending = tracker.getQueuePendingLength();
        if (running > 0 || pending > 0) {
            throw new DdlException("Cannot drop compute node " + node.getId()
                    + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                    + "': warehouse slot tracker still has " + running + " running and "
                    + pending + " pending query slots");
        }
    }

    private void verifyNodeDrained(ComputeNode targetNode, CNGroupMeta cg, ComputeNode cn) throws DdlException {
        if (!cn.isResourceUsageFresh()) {
            throw new DdlException("Cannot drop compute node " + targetNode.getId()
                    + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                    + "': compute node " + cn.getId() + " has no fresh resource usage report");
        }
        if (cn.getNumRunningQueries() > 0) {
            throw new DdlException("Cannot drop compute node " + targetNode.getId()
                    + " from CNGroup '" + cg.getName() + "' of warehouse '" + getName()
                    + "': compute node " + cn.getId() + " still reports "
                    + cn.getNumRunningQueries() + " running queries");
        }
    }

    @Override
    public boolean isAvailable() {
        return getState() == WarehouseState.RUNNING;
    }

    @Override
    public Map<String, String> getWarehouseSessionVariable() {
        if (properties == null || properties.isEmpty()) {
            return Collections.emptyMap();
        }
        int prefixLen = WarehousePropertyValidator.PROP_SESSION_PREFIX.length();
        Map<String, String> sessionVars = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            if (key != null && key.startsWith(WarehousePropertyValidator.PROP_SESSION_PREFIX)
                    && key.length() > prefixLen) {
                sessionVars.put(key.substring(prefixLen), entry.getValue());
            }
        }
        return sessionVars;
    }

    /**
     * Formats the 14 columns matching {@code ShowResultMetaFactory.visitShowWarehousesStatement}:
     * Id, Name, State, NodeCount, CurrentClusterCount, MaxClusterCount, StartedClusters,
     * RunningSql, QueuedSql, CreatedOn, ResumedOn, UpdatedOn, Property, Comment.
     */
    @Override
    public List<String> getWarehouseInfo() {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        SystemInfoService infoService = getSystemInfoService(gsm);
        BaseSlotManager slotManager = gsm == null ? null : gsm.getSlotManager();
        ComputeResourceProvider provider = getComputeResourceProvider(gsm);

        List<ComputeNode> nodes = infoService == null ? Collections.emptyList() : getWarehouseComputeNodes(infoService);
        long nodeCount = nodes.size();

        List<CNGroupMeta> orderedGroups = getOrderedCNGroups();
        long maxClusterCount = orderedGroups.size();
        long currentClusterCount = orderedGroups.stream().filter(CNGroupMeta::isEnabled).count();
        long startedClusters = 0L;
        if (getState() == WarehouseState.RUNNING) {
            for (CNGroupMeta group : orderedGroups) {
                if (!group.isEnabled()) {
                    continue;
                }
                long eligibleNodes = countEligibleNodesForCNGroup(group, nodes, provider);
                if (eligibleNodes >= group.getMinRoutableNodes()) {
                    startedClusters++;
                }
            }
        }

        long runningSql = 0L;
        long queuedSql = 0L;
        if (slotManager != null) {
            BaseSlotTracker tracker = slotManager.getSlotTracker(getId());
            if (tracker != null) {
                runningSql = tracker.getCurrentCurrency();
                queuedSql = tracker.getQueuePendingLength();
            }
        }

        return Lists.newArrayList(
                String.valueOf(getId()),
                getName(),
                getState().name(),
                String.valueOf(nodeCount),
                String.valueOf(currentClusterCount),
                String.valueOf(maxClusterCount),
                String.valueOf(startedClusters),
                String.valueOf(runningSql),
                String.valueOf(queuedSql),
                formatTimestamp(createTime),
                formatTimestamp(resumeTime),
                formatTimestamp(updateTime),
                formatProperties(properties),
                getComment() == null ? "" : getComment());
    }

    private long countEligibleNodesForCNGroup(CNGroupMeta group, List<ComputeNode> warehouseNodes,
                                              ComputeResourceProvider provider) {
        if (provider != null) {
            try {
                List<ComputeNode> registeredAlive = provider.getAliveComputeNodes(
                        CNGroupComputeResource.of(getId(), group));
                return registeredAlive == null ? 0L : registeredAlive.size();
            } catch (Exception ignored) {
                // Fall back to FE-alive nodes below if provider is unavailable in minimal contexts.
            }
        }
        return warehouseNodes.stream()
                .filter(n -> n.getWorkerGroupId() == group.getWorkerGroupId() && n.isAlive())
                .count();
    }

    private static ComputeResourceProvider getComputeResourceProvider(GlobalStateMgr gsm) {
        if (gsm == null) {
            return null;
        }
        WarehouseManager warehouseManager = gsm.getWarehouseMgr();
        return warehouseManager == null ? null : warehouseManager.getComputeResourceProvider();
    }

    /**
     * Formats the 21 columns per compute node matching {@code ShowResultMetaFactory.visitShowNodesStatement}:
     * WarehouseName, CNGroupId, WorkerGroupId, NodeId, WorkerId, IP, HeartbeatPort, BePort,
     * HttpPort, BrpcPort, StarletPort, LastStartTime, LastUpdateMs, Alive, ErrMsg, Version,
     * NumRunningQueries, CpuCores, MemUsedPct, CpuUsedPct, CNGroupName.
     */
    @Override
    public List<List<String>> getWarehouseNodesInfo() {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        SystemInfoService infoService = getSystemInfoService(gsm);
        if (infoService == null) {
            return Collections.emptyList();
        }
        StarOSAgent starOSAgent = gsm == null ? null : gsm.getStarOSAgent();

        Map<Long, CNGroupMeta> byWorkerGroupId = new LinkedHashMap<>();
        if (cnGroups != null) {
            for (CNGroupMeta meta : cnGroups.values()) {
                byWorkerGroupId.put(meta.getWorkerGroupId(), meta);
            }
        }
        CNGroupMeta fallbackGroup = resolvePrimaryCNGroup().orElse(null);

        List<ComputeNode> nodes = getWarehouseComputeNodes(infoService);
        List<List<String>> rows = new ArrayList<>(nodes.size());
        for (ComputeNode node : nodes) {
            CNGroupMeta group = byWorkerGroupId.getOrDefault(node.getWorkerGroupId(), fallbackGroup);
            long cnGroupId = group != null ? group.getId() : -1L;
            String cnGroupName = group != null ? group.getName() : CNGroupMeta.DEFAULT_CNGROUP_NAME;
            long workerId = starOSAgent != null ? starOSAgent.getWorkerIdByNodeId(node.getId()) : -1L;

            rows.add(Lists.newArrayList(
                    getName(),
                    String.valueOf(cnGroupId),
                    String.valueOf(node.getWorkerGroupId()),
                    String.valueOf(node.getId()),
                    String.valueOf(workerId),
                    Strings.nullToEmpty(node.getHost()),
                    String.valueOf(node.getHeartbeatPort()),
                    String.valueOf(node.getBePort()),
                    String.valueOf(node.getHttpPort()),
                    String.valueOf(node.getBrpcPort()),
                    String.valueOf(node.getStarletPort()),
                    formatNodeTimestamp(node.getLastStartTime()),
                    formatNodeTimestamp(node.getLastUpdateMs()),
                    String.valueOf(node.isAlive()),
                    Strings.nullToEmpty(node.getHeartbeatErrMsg()),
                    Strings.nullToEmpty(node.getVersion()),
                    String.valueOf(node.getNumRunningQueries()),
                    String.valueOf(node.getCpuCores()),
                    String.format(Locale.ROOT, "%.2f", node.getMemUsedPct() * 100) + " %",
                    String.format(Locale.ROOT, "%.1f", node.getCpuUsedPermille() / 10.0) + " %",
                    cnGroupName));
        }
        return rows;
    }

    @Override
    public ProcResult fetchResult() {
        BaseProcResult result = new BaseProcResult();
        result.setNames(CLUSTER_PROC_TITLES);
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        SystemInfoService infoService = getSystemInfoService(gsm);
        BaseSlotManager slotManager = gsm == null ? null : gsm.getSlotManager();
        List<ComputeNode> nodes = infoService == null ? Collections.emptyList() : getWarehouseComputeNodes(infoService);

        boolean coreMismatch = hasCpuCoreMismatch(nodes);
        Map<Long, TCNGroupLoadInfo> loadsByWg = new HashMap<>();
        if (slotManager != null) {
            List<TCNGroupLoadInfo> loads = slotManager.getCNGroupLoadInfos(getId());
            if (loads != null) {
                for (TCNGroupLoadInfo info : loads) {
                    if (info != null && info.isSetWorker_group_id()) {
                        loadsByWg.put(info.getWorker_group_id(), info);
                    }
                }
            }
        }

        BaseSlotTracker tracker = slotManager == null ? null : slotManager.getSlotTracker(getId());
        List<CNGroupMeta> orderedGroups = getOrderedCNGroups();
        boolean singleGroup = orderedGroups.size() == 1;

        for (CNGroupMeta group : orderedGroups) {
            long totalNodes = 0L;
            long aliveNodes = 0L;
            for (ComputeNode node : nodes) {
                if (node.getWorkerGroupId() == group.getWorkerGroupId()) {
                    totalNodes++;
                    if (node.isAlive()) {
                        aliveNodes++;
                    }
                }
            }

            long running = 0L;
            long queued = 0L;
            TCNGroupLoadInfo loadInfo = loadsByWg.get(group.getWorkerGroupId());
            if (loadInfo != null) {
                running = loadInfo.isSetRunning_queries() ? loadInfo.getRunning_queries() : 0L;
                queued = loadInfo.isSetPending_queries() ? loadInfo.getPending_queries() : 0L;
            } else if (tracker != null) {
                if (singleGroup) {
                    running = tracker.getCurrentCurrency();
                    queued = tracker.getQueuePendingLength();
                } else {
                    Collection<LogicalSlot> slots = tracker.getSlots();
                    if (slots != null) {
                        for (LogicalSlot slot : slots) {
                            if (slot == null || slot.getWorkerGroupId() != group.getWorkerGroupId()) {
                                continue;
                            }
                            if (slot.getState() == LogicalSlot.State.ALLOCATED) {
                                running++;
                            } else if (slot.getState() == LogicalSlot.State.REQUIRING
                                    || slot.getState() == LogicalSlot.State.CREATED) {
                                queued++;
                            }
                        }
                    }
                }
            }

            result.addRow(Lists.newArrayList(
                    String.valueOf(group.getId()),
                    group.getName(),
                    String.valueOf(group.getWorkerGroupId()),
                    String.valueOf(group.isEnabled()),
                    String.valueOf(aliveNodes),
                    String.valueOf(totalNodes),
                    String.valueOf(running),
                    String.valueOf(queued),
                    String.valueOf(group.getPriority()),
                    formatProperties(group.getProperties()),
                    group.getComment(),
                    formatTimestamp(group.getCreateTime()),
                    String.valueOf(coreMismatch)));
        }
        return result;
    }

    private static boolean hasCpuCoreMismatch(List<ComputeNode> warehouseNodes) {
        int firstPositiveCores = -1;
        for (ComputeNode node : warehouseNodes) {
            int cores = node.getCpuCores();
            if (cores <= 0) {
                continue;
            }
            if (firstPositiveCores < 0) {
                firstPositiveCores = cores;
            } else if (cores != firstPositiveCores) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void createCNGroup(CreateCnGroupStmt stmt) throws DdlException {
        ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
    }

    @Override
    public void dropCNGroup(DropCnGroupStmt stmt) throws DdlException {
        ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
    }

    @Override
    public void enableCNGroup(EnableDisableCnGroupStmt stmt) throws DdlException {
        ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
    }

    @Override
    public void disableCNGroup(EnableDisableCnGroupStmt stmt) throws DdlException {
        ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
    }

    @Override
    public void alterCNGroup(AlterCnGroupStmt stmt) throws DdlException {
        ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
    }

    @Override
    public void replayInternalOpLog(String payload) {
    }

    private List<ComputeNode> getWarehouseComputeNodes(SystemInfoService infoService) {
        return infoService.backendAndComputeNodeStream()
                .filter(node -> node != null && node.getWarehouseId() == getId())
                .sorted(Comparator.comparingLong(ComputeNode::getId))
                .collect(Collectors.toList());
    }

    private static SystemInfoService getSystemInfoService(GlobalStateMgr gsm) {
        if (gsm == null) {
            return null;
        }
        NodeMgr nodeMgr = gsm.getNodeMgr();
        return nodeMgr == null ? null : nodeMgr.getClusterInfo();
    }

    private static final DateTimeFormatter FALLBACK_DATETIME_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(TimeUtils.DEFAULT_STORAGE_ZONE);

    private static String formatNodeTimestamp(long epochMs) {
        if (epochMs <= 0L) {
            return FeConstants.NULL_STRING;
        }
        return formatTimestamp(epochMs);
    }

    private static String formatTimestamp(long epochMs) {
        if (epochMs <= 0L) {
            return "";
        }
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        if (ConnectContext.get() != null || (gsm != null && gsm.getVariableMgr() != null)) {
            return TimeUtils.longToTimeString(epochMs);
        }
        return TimeUtils.longToTimeString(epochMs, FALLBACK_DATETIME_FORMAT);
    }

    private static String formatProperties(Map<String, String> props) {
        if (props == null || props.isEmpty()) {
            return "{}";
        }
        // Use a local Gson instance so SHOW formatting never forces static GsonUtils initialization.
        return new Gson().toJson(new TreeMap<>(props));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedWarehouse)) {
            return false;
        }
        ManagedWarehouse that = (ManagedWarehouse) o;
        return getId() == that.getId()
                && createTime == that.createTime
                && resumeTime == that.resumeTime
                && updateTime == that.updateTime
                && Objects.equals(getName(), that.getName())
                && Objects.equals(getComment(), that.getComment())
                && getState() == that.getState()
                && Objects.equals(getCnGroups(), that.getCnGroups())
                && Objects.equals(getProperties(), that.getProperties());
    }

    @Override
    public int hashCode() {
        return Objects.hash(getId(), getName(), getComment(), getState(),
                createTime, resumeTime, updateTime, getCnGroups(), getProperties());
    }
}
