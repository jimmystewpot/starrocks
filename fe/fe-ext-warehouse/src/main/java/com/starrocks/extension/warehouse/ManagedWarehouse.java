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
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.ast.warehouse.cngroup.AlterCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.CreateCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.DropCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.EnableDisableCnGroupStmt;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.Warehouse;

import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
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
 * Phase 1 uses one {@link CNGroupMeta} ({@link CNGroupMeta#DEFAULT_CNGROUP_NAME}) per warehouse.
 */
public class ManagedWarehouse extends Warehouse {
    private static final ImmutableList<String> CLUSTER_PROC_TITLES = ImmutableList.of(
            "CNGroupId", "CNGroupName", "WorkerGroupId", "ComputeNodeIds",
            "Pending", "Running", "Enabled", "Properties");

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

    public long getPrimaryWorkerGroupId() {
        Optional<CNGroupMeta> primary = resolvePrimaryCNGroup();
        return primary.map(CNGroupMeta::getWorkerGroupId).orElse(-1L);
    }

    private Optional<CNGroupMeta> resolvePrimaryCNGroup() {
        if (cnGroups == null || cnGroups.isEmpty()) {
            return Optional.empty();
        }
        for (CNGroupMeta meta : cnGroups.values()) {
            if (CNGroupMeta.DEFAULT_CNGROUP_NAME.equals(meta.getName())) {
                return Optional.of(meta);
            }
        }
        return cnGroups.values().stream().findFirst();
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

    @Override
    public Long getAnyWorkerGroupId() {
        long workerGroupId = getPrimaryWorkerGroupId();
        return workerGroupId >= 0 ? workerGroupId : null;
    }

    @Override
    public List<Long> getWorkerGroupIds() {
        if (cnGroups == null || cnGroups.isEmpty()) {
            return Collections.emptyList();
        }
        return cnGroups.values().stream()
                .map(CNGroupMeta::getWorkerGroupId)
                .collect(Collectors.toUnmodifiableList());
    }

    @Override
    public void addNodeToCNGroup(ComputeNode node, String cnGroupName) throws DdlException {
        if (!Strings.isNullOrEmpty(cnGroupName)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
        }
        node.setWorkerGroupId(getPrimaryWorkerGroupId());
        node.setWarehouseId(getId());
    }

    @Override
    public void validateRemoveNodeFromCNGroup(ComputeNode node, String cnGroupName) throws DdlException {
        if (!Strings.isNullOrEmpty(cnGroupName)) {
            ErrorReport.reportDdlException(ErrorCode.ERR_CNGROUP_NOT_IMPLEMENTED);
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

        long nodeCount = 0L;
        long aliveNodeCount = 0L;
        if (infoService != null) {
            List<ComputeNode> nodes = getWarehouseComputeNodes(infoService);
            nodeCount = nodes.size();
            aliveNodeCount = nodes.stream().filter(ComputeNode::isAlive).count();
        }

        long startedClusters = (getState() == WarehouseState.RUNNING && aliveNodeCount > 0) ? 1L : 0L;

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
                String.valueOf(1L),
                String.valueOf(1L),
                String.valueOf(startedClusters),
                String.valueOf(runningSql),
                String.valueOf(queuedSql),
                formatTimestamp(createTime),
                formatTimestamp(resumeTime),
                formatTimestamp(updateTime),
                formatProperties(properties),
                getComment() == null ? "" : getComment());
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

        BaseSlotTracker tracker = slotManager == null ? null : slotManager.getSlotTracker(getId());
        long pending = tracker != null ? tracker.getQueuePendingLength() : 0L;
        long running = tracker != null ? tracker.getCurrentCurrency() : 0L;

        for (CNGroupMeta group : getCnGroups().values()) {
            List<Long> nodeIds = nodes.stream()
                    .filter(n -> n.getWorkerGroupId() == group.getWorkerGroupId())
                    .map(ComputeNode::getId)
                    .collect(Collectors.toList());
            result.addRow(Lists.newArrayList(
                    String.valueOf(group.getId()),
                    group.getName(),
                    String.valueOf(group.getWorkerGroupId()),
                    nodeIds.toString(),
                    String.valueOf(pending),
                    String.valueOf(running),
                    String.valueOf(group.isEnabled()),
                    formatProperties(group.getProperties())));
        }
        return result;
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
