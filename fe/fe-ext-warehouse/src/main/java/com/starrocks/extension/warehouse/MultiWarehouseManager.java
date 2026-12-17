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
import com.google.common.base.Strings;
import com.google.gson.reflect.TypeToken;
import com.staros.util.LockCloseable;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.load.pipe.Pipe;
import com.starrocks.load.pipe.PipeManager;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.WarehouseInternalOpLog;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.TaskRunScheduler;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseEventListener;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.FeNameFormat;
import com.starrocks.sql.ast.warehouse.AlterWarehouseStmt;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.sql.ast.warehouse.ResumeWarehouseStmt;
import com.starrocks.sql.ast.warehouse.SuspendWarehouseStmt;
import com.starrocks.sql.ast.warehouse.cngroup.AlterCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.CreateCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.DropCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.EnableDisableCnGroupStmt;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * Multi-warehouse {@link WarehouseManager} implementation providing warehouse DDL lifecycle,
 * 5-way DROP dependency gating, BDBJE EditLog & checkpoint persistence, clean rollback,
 * per-table affinity routing, and configurable tableless background fallback policy.
 */
public class MultiWarehouseManager extends WarehouseManager {
    private static final Logger LOG = LogManager.getLogger(MultiWarehouseManager.class);

    private static final String POLICY_PIN_DEFAULT = "PIN_DEFAULT";
    private static final String POLICY_PREFER_CONFIGURED = "PREFER_CONFIGURED";
    private static final String POLICY_STRICT = "STRICT";
    private static final long BACKGROUND_WARN_INTERVAL_MS = 30_000L;

    private final Object ddlLock = new Object();
    private final ReentrantReadWriteLock dropNodeAttachLock = new ReentrantReadWriteLock();
    private final ConcurrentHashMap<Long, Long> tableIdToWarehouseId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicInteger> inFlightByWorkerGroup = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ConnectContext, Long> contextInFlightWorkerGroup = new ConcurrentHashMap<>();
    private final AtomicLong lastBackgroundWarnMs = new AtomicLong(0L);
    private final AtomicInteger activeCreateCount = new AtomicInteger(0);

    /**
     * Single public no-arg constructor for {@code ExtensionManager} DI instantiation.
     * Holds zero static mutable state so checkpoint {@code GlobalStateMgr(true)} remains isolated.
     */
    public MultiWarehouseManager() {
        super(new MultiWarehouseComputeResourceProvider(), new CopyOnWriteArrayList<>());
    }

    @Override
    public boolean isWarehouseCreationInProgress() {
        return activeCreateCount.get() > 0;
    }

    @Override
    public NodeAttachGuard acquireNodeAttachGuard() {
        dropNodeAttachLock.readLock().lock();
        AtomicBoolean released = new AtomicBoolean(false);
        return () -> {
            if (released.compareAndSet(false, true)) {
                dropNodeAttachLock.readLock().unlock();
            }
        };
    }

    @Override
    public void createWarehouse(CreateWarehouseStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        validateWarehouseNameFormat(whName);

        synchronized (ddlLock) {
            if (isDefaultWarehouseName(whName) || warehouseExists(whName)) {
                if (stmt.isSetIfNotExists()) {
                    return;
                }
                throw ddlException(ErrorCode.ERR_WAREHOUSE_EXISTS, whName);
            }

            Map<String, String> rawProps = stmt.getProperties();
            Map<String, String> validatedProps = WarehousePropertyValidator.validateCreateProperties(rawProps);
            String propComment = rawProps == null ? null : rawProps.get(WarehousePropertyValidator.PROP_COMMENT);
            String comment = !Strings.isNullOrEmpty(stmt.getComment())
                    ? stmt.getComment()
                    : (propComment != null ? propComment : Strings.nullToEmpty(stmt.getComment()));

            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            StarOSAgent starOSAgent = gsm.getStarOSAgent();
            if (starOSAgent == null) {
                throw new DdlException("StarOSAgent is not initialized");
            }

            long warehouseId = gsm.getNextId();
            long cnGroupId = gsm.getNextId();
            String size = validatedProps.getOrDefault(
                    WarehousePropertyValidator.PROP_SIZE, WarehousePropertyValidator.DEFAULT_SIZE);
            int replicaNum = parseReplicaNum(validatedProps);
            long workerGroupId;
            activeCreateCount.incrementAndGet();
            try {
                workerGroupId = starOSAgent.createWorkerGroup(size, replicaNum);

                long nowMs = System.currentTimeMillis();
                ManagedWarehouse wh = ManagedWarehouse.create(
                        warehouseId, whName, comment, cnGroupId, workerGroupId, validatedProps, nowMs);

                try {
                    gsm.getEditLog().logJsonObject(OperationType.OP_CREATE_WAREHOUSE, wh,
                            obj -> applyCreateWarehouse(obj instanceof Warehouse w ? w : wh));
                } catch (Throwable t) {
                    try {
                        starOSAgent.deleteWorkerGroup(workerGroupId);
                    } catch (Throwable cleanupErr) {
                        LOG.warn("Best-effort cleanup of workerGroup {} failed after CREATE WAREHOUSE '{}' failure",
                                workerGroupId, whName, cleanupErr);
                    }
                    throw t;
                }
            } finally {
                activeCreateCount.decrementAndGet();
            }
            LOG.info("Created warehouse '{}' (id={}, workerGroupId={}, size={}, replicaNum={})",
                    whName, warehouseId, workerGroupId, size, replicaNum);
        }
    }

    @Override
    public void alterWarehouse(AlterWarehouseStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "alter");
            Map<String, String> updates = stmt.getProperties();
            Map<String, String> mergedProps =
                    WarehousePropertyValidator.validateAlterProperties(current.getProperties(), updates);
            String newComment = updates != null && updates.containsKey(WarehousePropertyValidator.PROP_COMMENT)
                    ? updates.get(WarehousePropertyValidator.PROP_COMMENT)
                    : null;

            int oldReplica = parseReplicaNum(current.getProperties());
            long primaryWgId = current.getPrimaryWorkerGroupId();
            StarOSAgent starOSAgent = null;
            boolean updatedStarMgrReplica = false;
            if (updates != null && updates.containsKey(WarehousePropertyValidator.PROP_REPLICA_NUM)) {
                int newReplica = parseReplicaNum(mergedProps);
                if (newReplica != oldReplica && primaryWgId >= 0L) {
                    starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
                    if (starOSAgent == null) {
                        throw new DdlException("StarOSAgent is not initialized");
                    }
                    starOSAgent.updateWorkerGroup(primaryWgId, newReplica);
                    updatedStarMgrReplica = true;
                }
            }

            long nowMs = System.currentTimeMillis();
            ManagedWarehouse updated = current.withProperties(mergedProps, newComment, nowMs);
            if (updates != null && updates.containsKey(WarehousePropertyValidator.PROP_REPLICA_NUM)) {
                int newReplica = parseReplicaNum(mergedProps);
                CNGroupMeta primary = updated.getCNGroupByName(CNGroupMeta.DEFAULT_CNGROUP_NAME);
                if (newReplica != oldReplica && primary != null) {
                    Map<String, String> primaryProps = new LinkedHashMap<>(primary.getProperties());
                    primaryProps.put(WarehousePropertyValidator.PROP_REPLICA_NUM, String.valueOf(newReplica));
                    updated = updated.withAlteredCNGroup(primary.getName(), primaryProps, null, nowMs);
                }
            }
            ManagedWarehouse finalUpdated = updated;
            try {
                GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, finalUpdated,
                        obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : finalUpdated));
            } catch (Throwable t) {
                if (updatedStarMgrReplica && starOSAgent != null && primaryWgId >= 0L) {
                    try {
                        starOSAgent.updateWorkerGroup(primaryWgId, oldReplica);
                    } catch (Throwable revertError) {
                        LOG.warn("Failed to revert StarMgr replica_num to {} for worker group {} after EditLog failure",
                                oldReplica, primaryWgId, revertError);
                    }
                }
                throw t;
            }
            LOG.info("Altered warehouse '{}' (id={})", whName, current.getId());
        }
    }

    @Override
    public void suspendWarehouse(SuspendWarehouseStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "suspend");
            if (current.getState() == WarehouseState.SUSPENDED) {
                return;
            }
            ManagedWarehouse suspended = current.withState(WarehouseState.SUSPENDED, System.currentTimeMillis());
            GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, suspended,
                    obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : suspended));
            LOG.info("Suspended warehouse '{}' (id={})", whName, current.getId());
        }
    }

    @Override
    public void resumeWarehouse(ResumeWarehouseStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "resume");
            if (current.getState() == WarehouseState.RUNNING) {
                return;
            }
            ManagedWarehouse resumed = current.withState(WarehouseState.RUNNING, System.currentTimeMillis());
            GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, resumed,
                    obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : resumed));
            LOG.info("Resumed warehouse '{}' (id={})", whName, current.getId());
        }
    }

    @Override
    public void dropWarehouse(DropWarehouseStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());

        synchronized (ddlLock) {
            if (isDefaultWarehouseName(whName)) {
                throw new DdlException("Cannot drop default_warehouse");
            }
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            Warehouse existing;
            try (LockCloseable ignored = new LockCloseable(dropNodeAttachLock.writeLock())) {
                existing = getWarehouseAllowNull(whName);
                if (existing == null) {
                    if (stmt.isSetIfExists()) {
                        return;
                    }
                    throw ddlException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", whName));
                }
                if (isDefaultWarehouse(existing)) {
                    throw new DdlException("Cannot drop default_warehouse");
                }

                checkDropDependencies(gsm, existing);

                DropWarehouseLog dropLog = new DropWarehouseLog(existing.getName());
                gsm.getEditLog().logJsonObject(OperationType.OP_DROP_WAREHOUSE, dropLog,
                        obj -> applyDropWarehouse(obj instanceof DropWarehouseLog log ? log : dropLog));
            }

            StarOSAgent starOSAgent = gsm.getStarOSAgent();
            if (starOSAgent != null) {
                for (long wgId : existing.getWorkerGroupIds()) {
                    try {
                        starOSAgent.deleteWorkerGroup(wgId);
                    } catch (Throwable t) {
                        LOG.warn("Best-effort deleteWorkerGroup({}) failed after DROP WAREHOUSE '{}'",
                                wgId, existing.getName(), t);
                    }
                }
            }
            LOG.info("Dropped warehouse '{}' (id={})", existing.getName(), existing.getId());
        }
    }

    @Override
    public void createCnGroup(CreateCnGroupStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        String cgName = requireValidCNGroupName(stmt == null ? null : stmt.getCnGroupName());
        validateCNGroupNameFormat(cgName);

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "add CNGroup to");
            if (isDefaultCNGroupName(cgName)) {
                throw new DdlException("Cannot create reserved CNGroup '" + CNGroupMeta.DEFAULT_CNGROUP_NAME + "'");
            }
            if (current.getCNGroupByName(cgName) != null) {
                if (stmt.isSetIfNotExists()) {
                    return;
                }
                throw ddlException(ErrorCode.ERR_CNGROUP_EXISTS, cgName);
            }
            int maxCNGroups = Math.max(1, Config.warehouse_max_cngroups_per_warehouse);
            if (current.getCnGroups().size() >= maxCNGroups) {
                throw new DdlException("Warehouse '" + whName + "' has reached the maximum number of CNGroups ("
                        + maxCNGroups + ")");
            }

            Map<String, String> rawProps = stmt.getProperties();
            Map<String, String> validatedProps = WarehousePropertyValidator.validateCreateCNGroupProperties(
                    rawProps, current.getProperties());
            String propComment = rawProps == null ? null : rawProps.get(WarehousePropertyValidator.PROP_COMMENT);
            String comment = !Strings.isNullOrEmpty(stmt.getComment())
                    ? stmt.getComment()
                    : (propComment != null ? propComment : Strings.nullToEmpty(stmt.getComment()));

            int minRoutableNodes = parseMinRoutableNodes(validatedProps);
            if (minRoutableNodes <= 1) {
                LOG.warn("CNGroup '{}' in warehouse '{}' has min_routable_nodes={}; single early-registered CNs may "
                        + "experience shard skew during scale-out. Consider setting min_routable_nodes to the target "
                        + "group size.", cgName, whName, minRoutableNodes);
            }
            if (current.getCnGroups().size() == 1) {
                LOG.warn("Adding CNGroup '{}' to warehouse '{}' transitions the warehouse to multi-CNGroup mode and "
                        + "automatically enables SELECT query queue admission control (can be opted out per session "
                        + "via SET enable_query_queue = false).", cgName, whName);
            }

            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            StarOSAgent starOSAgent = gsm.getStarOSAgent();
            if (starOSAgent == null) {
                throw new DdlException("StarOSAgent is not initialized");
            }

            long cnGroupId = gsm.getNextId();
            String size = validatedProps.getOrDefault(
                    WarehousePropertyValidator.PROP_SIZE, WarehousePropertyValidator.DEFAULT_SIZE);
            int replicaNum = parseReplicaNum(validatedProps);
            long workerGroupId;
            activeCreateCount.incrementAndGet();
            try {
                workerGroupId = starOSAgent.createWorkerGroup(size, replicaNum);

                long nowMs = System.currentTimeMillis();
                CNGroupMeta newGroup = new CNGroupMeta(
                        cnGroupId, cgName, workerGroupId, true, nowMs, nowMs, 0L, comment, validatedProps);
                ManagedWarehouse updated = current.withAddedCNGroup(newGroup, nowMs);

                try {
                    gsm.getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, updated,
                            obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : updated));
                } catch (Throwable t) {
                    try {
                        starOSAgent.deleteWorkerGroup(workerGroupId);
                    } catch (Throwable cleanupErr) {
                        LOG.warn("Best-effort cleanup of workerGroup {} failed after ADD CNGROUP '{}' failure in "
                                + "warehouse '{}'", workerGroupId, cgName, whName, cleanupErr);
                    }
                    throw t;
                }
            } finally {
                activeCreateCount.decrementAndGet();
            }
            LOG.info("Created CNGroup '{}' (id={}, workerGroupId={}, size={}, replicaNum={}) in warehouse '{}' (id={})",
                    cgName, cnGroupId, workerGroupId, size, replicaNum, whName, current.getId());
        }
    }

    @Override
    public void dropCnGroup(DropCnGroupStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        String cgName = requireValidCNGroupName(stmt == null ? null : stmt.getCnGroupName());

        synchronized (ddlLock) {
            if (isDefaultWarehouseName(whName)) {
                throw new DdlException("Cannot drop CNGroup from default_warehouse");
            }
            if (isDefaultCNGroupName(cgName)) {
                throw new DdlException("Cannot drop " + CNGroupMeta.DEFAULT_CNGROUP_NAME);
            }

            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            ManagedWarehouse current;
            CNGroupMeta target;
            try (LockCloseable ignored = new LockCloseable(dropNodeAttachLock.writeLock())) {
                current = requireManagedWarehouseForMutation(whName, "drop CNGroup from");
                target = current.getCNGroupByName(cgName);
                if (target == null) {
                    if (stmt.isSetIfExists()) {
                        return;
                    }
                    throw ddlException(ErrorCode.ERR_UNKNOWN_CNGROUP, cgName);
                }
                if (target.isPrimary()) {
                    throw new DdlException("Cannot drop " + CNGroupMeta.DEFAULT_CNGROUP_NAME);
                }

                // Always reject while any CN or BE belongs to this CNGroup (even with FORCE).
                long[] attachedNodes = countAttachedNodesForWorkerGroup(gsm, current.getId(), target.getWorkerGroupId());
                if (attachedNodes[0] > 0L || attachedNodes[1] > 0L) {
                    List<String> blockers = new ArrayList<>();
                    if (attachedNodes[0] > 0L) {
                        blockers.add(attachedNodes[0] + " compute node(s)");
                    }
                    if (attachedNodes[1] > 0L) {
                        blockers.add(attachedNodes[1] + " backend(s)");
                    }
                    throw new DdlException("Cannot drop CNGroup '" + cgName + "' in warehouse '" + whName
                            + "' because it still has attached nodes: " + String.join(", ", blockers));
                }

                // Without FORCE, reject while target group has pending or running query slots.
                if (!stmt.isSetForce()) {
                    long activeSlots = countActiveQuerySlotsForWorkerGroup(gsm, current.getId(), target.getWorkerGroupId());
                    if (activeSlots > 0L) {
                        throw new DdlException("Cannot drop CNGroup '" + cgName + "' in warehouse '" + whName
                                + "' because it still has " + activeSlots + " active/queued query slot(s)");
                    }
                }

                ManagedWarehouse updated = current.withDroppedCNGroup(target.getName(), System.currentTimeMillis());
                gsm.getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, updated,
                        obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : updated));
            }

            StarOSAgent starOSAgent = gsm.getStarOSAgent();
            if (starOSAgent != null && target.getWorkerGroupId() >= 0L) {
                try {
                    starOSAgent.deleteWorkerGroup(target.getWorkerGroupId());
                } catch (Throwable t) {
                    LOG.warn("Best-effort deleteWorkerGroup({}) failed after DROP CNGROUP '{}' in warehouse '{}'",
                            target.getWorkerGroupId(), target.getName(), whName, t);
                }
            }
            LOG.info("Dropped CNGroup '{}' (id={}, workerGroupId={}) from warehouse '{}' (id={})",
                    target.getName(), target.getId(), target.getWorkerGroupId(), whName, current.getId());
        }
    }

    @Override
    public void enableCnGroup(EnableDisableCnGroupStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        String cgName = requireValidCNGroupName(stmt == null ? null : stmt.getCnGroupName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "enable CNGroup in");
            CNGroupMeta target = current.getCNGroupByName(cgName);
            if (target == null) {
                throw ddlException(ErrorCode.ERR_UNKNOWN_CNGROUP, cgName);
            }
            if (target.isEnabled()) {
                return;
            }
            ManagedWarehouse updated = current.withCNGroupEnabled(target.getName(), true, System.currentTimeMillis());
            GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, updated,
                    obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : updated));
            LOG.info("Enabled CNGroup '{}' (id={}, workerGroupId={}) in warehouse '{}' (id={})",
                    target.getName(), target.getId(), target.getWorkerGroupId(), whName, current.getId());
        }
    }

    @Override
    public void disableCnGroup(EnableDisableCnGroupStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        String cgName = requireValidCNGroupName(stmt == null ? null : stmt.getCnGroupName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "disable CNGroup in");
            if (isDefaultCNGroupName(cgName)) {
                throw new DdlException("Cannot disable " + CNGroupMeta.DEFAULT_CNGROUP_NAME);
            }
            CNGroupMeta target = current.getCNGroupByName(cgName);
            if (target == null) {
                throw ddlException(ErrorCode.ERR_UNKNOWN_CNGROUP, cgName);
            }
            if (target.isPrimary()) {
                throw new DdlException("Cannot disable " + CNGroupMeta.DEFAULT_CNGROUP_NAME);
            }
            if (!target.isEnabled()) {
                return;
            }
            ManagedWarehouse updated = current.withCNGroupEnabled(target.getName(), false, System.currentTimeMillis());
            GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, updated,
                    obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : updated));
            LOG.info("Disabled CNGroup '{}' (id={}, workerGroupId={}) in warehouse '{}' (id={})",
                    target.getName(), target.getId(), target.getWorkerGroupId(), whName, current.getId());
        }
    }

    @Override
    public void alterCnGroup(AlterCnGroupStmt stmt) throws DdlException {
        requireSharedDataMode();
        String whName = requireValidWarehouseName(stmt == null ? null : stmt.getWarehouseName());
        String cgName = requireValidCNGroupName(stmt == null ? null : stmt.getCnGroupName());

        synchronized (ddlLock) {
            ManagedWarehouse current = requireManagedWarehouseForMutation(whName, "alter CNGroup in");
            CNGroupMeta target = current.getCNGroupByName(cgName);
            if (target == null) {
                throw ddlException(ErrorCode.ERR_UNKNOWN_CNGROUP, cgName);
            }
            boolean isPrimary = isDefaultCNGroupName(target.getName());
            Map<String, String> updates = stmt.getProperties();
            Map<String, String> mergedProps = WarehousePropertyValidator.validateAlterCNGroupProperties(
                    target.getProperties(), updates, isPrimary);
            String newComment = updates != null && updates.containsKey(WarehousePropertyValidator.PROP_COMMENT)
                    ? updates.get(WarehousePropertyValidator.PROP_COMMENT)
                    : null;

            int oldReplica = target.getProperty(WarehousePropertyValidator.PROP_REPLICA_NUM).isPresent()
                    ? parseReplicaNum(target.getProperties())
                    : parseReplicaNum(current.getProperties());
            long targetWgId = target.getWorkerGroupId();
            StarOSAgent starOSAgent = null;
            boolean updatedStarMgrReplica = false;
            if (!isPrimary && updates != null && updates.containsKey(WarehousePropertyValidator.PROP_REPLICA_NUM)) {
                int newReplica = parseReplicaNum(mergedProps);
                if (newReplica != oldReplica && targetWgId >= 0L) {
                    starOSAgent = GlobalStateMgr.getCurrentState().getStarOSAgent();
                    if (starOSAgent == null) {
                        throw new DdlException("StarOSAgent is not initialized");
                    }
                    starOSAgent.updateWorkerGroup(targetWgId, newReplica);
                    updatedStarMgrReplica = true;
                }
            }

            ManagedWarehouse updated = current.withAlteredCNGroup(
                    target.getName(), mergedProps, newComment, System.currentTimeMillis());
            try {
                GlobalStateMgr.getCurrentState().getEditLog().logJsonObject(OperationType.OP_ALTER_WAREHOUSE, updated,
                        obj -> applyAlterWarehouse(obj instanceof Warehouse w ? w : updated));
            } catch (Throwable t) {
                if (updatedStarMgrReplica && starOSAgent != null && targetWgId >= 0L) {
                    try {
                        starOSAgent.updateWorkerGroup(targetWgId, oldReplica);
                    } catch (Throwable revertError) {
                        LOG.warn("Failed to revert StarMgr replica_num to {} for worker group {} after EditLog failure",
                                oldReplica, targetWgId, revertError);
                    }
                }
                throw t;
            }
            LOG.info("Altered CNGroup '{}' (id={}, workerGroupId={}) in warehouse '{}' (id={})",
                    target.getName(), target.getId(), targetWgId, whName, current.getId());
        }
    }

    @Override
    public void replayCreateWarehouse(Warehouse warehouse) {
        applyCreateWarehouse(warehouse);
    }

    @Override
    public void replayAlterWarehouse(Warehouse warehouse) {
        applyAlterWarehouse(warehouse);
    }

    @Override
    public void replayDropWarehouse(DropWarehouseLog log) {
        applyDropWarehouse(log);
    }

    @Override
    public void replayInternalOpLog(WarehouseInternalOpLog log) {
        if (log == null || Strings.isNullOrEmpty(log.getWarehouseName())) {
            return;
        }
        Warehouse wh = getWarehouseAllowNull(log.getWarehouseName());
        if (wh != null) {
            try {
                wh.replayInternalOpLog(log.getPayload());
            } catch (Throwable t) {
                LOG.warn("Failed to replay internal op log for warehouse '{}'", log.getWarehouseName(), t);
            }
        }
    }

    @Override
    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        List<Warehouse> nonDefaultWarehouses = new ArrayList<>();
        Map<Long, Long> affinitySnapshot = new LinkedHashMap<>();

        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            for (Warehouse wh : idToWh.values()) {
                if (wh != null && !isDefaultWarehouse(wh)) {
                    nonDefaultWarehouses.add(wh);
                }
            }
            nonDefaultWarehouses.sort(Comparator.comparingLong(Warehouse::getId));

            for (Map.Entry<Long, Long> entry : tableIdToWarehouseId.entrySet()) {
                Long tableId = entry.getKey();
                Long whId = entry.getValue();
                if (tableId != null && whId != null
                        && whId != DEFAULT_WAREHOUSE_ID
                        && idToWh.containsKey(whId)) {
                    affinitySnapshot.put(tableId, whId);
                }
            }
        }

        // Clean rollback invariant: write ZERO WAREHOUSE_MGR blocks when nothing non-default remains.
        if (nonDefaultWarehouses.isEmpty() && affinitySnapshot.isEmpty()) {
            return;
        }

        int numJson = 1 + nonDefaultWarehouses.size() + 1;
        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.WAREHOUSE_MGR, numJson);
        writer.writeInt(nonDefaultWarehouses.size());
        for (Warehouse wh : nonDefaultWarehouses) {
            writer.writeJson(wh);
        }
        writer.writeJson(affinitySnapshot);
        writer.close();
    }

    @Override
    public void load(SRMetaBlockReader reader)
            throws SRMetaBlockEOFException, IOException, SRMetaBlockException {
        if (reader == null || (reader.getHeader() != null && reader.getHeader().getNumJson() == 0)) {
            initDefaultWarehouse();
            return;
        }

        int count = reader.readInt();
        List<Warehouse> loadedWarehouses = new ArrayList<>(Math.max(0, count));
        for (int i = 0; i < count; i++) {
            Warehouse wh = reader.readJson(Warehouse.class);
            if (wh != null) {
                loadedWarehouses.add(wh);
            }
        }

        Map<Long, Long> loadedAffinity = null;
        if (reader.getHeader() == null || reader.getHeader().getNumJson() > 1 + count) {
            Type mapType = new TypeToken<Map<Long, Long>>() { }.getType();
            loadedAffinity = reader.readJson(mapType);
        }

        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            idToWh.clear();
            nameToWh.clear();
            tableIdToWarehouseId.clear();

            for (Warehouse wh : loadedWarehouses) {
                if (!isDefaultWarehouse(wh)) {
                    idToWh.put(wh.getId(), wh);
                    nameToWh.put(wh.getName(), wh);
                }
            }

            if (loadedAffinity != null) {
                for (Map.Entry<Long, Long> entry : loadedAffinity.entrySet()) {
                    Long tableId = entry.getKey();
                    Long whId = entry.getValue();
                    if (tableId != null && whId != null
                            && whId != DEFAULT_WAREHOUSE_ID
                            && idToWh.containsKey(whId)) {
                        tableIdToWarehouseId.put(tableId, whId);
                    }
                }
            }
        }
        initDefaultWarehouse();
    }

    @Override
    public Set<String> getAllWarehouseNames() {
        try (LockCloseable ignored = new LockCloseable(rwLock.readLock())) {
            return new HashSet<>(nameToWh.keySet());
        }
    }

    @Override
    public boolean hasMultipleCNGroups(long warehouseId) {
        Warehouse wh = getWarehouseAllowNull(warehouseId);
        return wh instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups();
    }

    @Override
    public String getComputeResourceName(ComputeResource computeResource) {
        ComputeResource unwrapped = unwrapIfInitialized(computeResource);
        if (unwrapped instanceof CNGroupComputeResource cgr) {
            return cgr.getCnGroupName();
        }
        return "";
    }

    @Override
    public String getWarehouseComputeResourceName(ComputeResource computeResource) {
        if (!RunMode.isSharedDataMode() || computeResource == null) {
            return "";
        }
        try {
            Warehouse warehouse = getWarehouse(computeResource.getWarehouseId());
            String whName = warehouse.getName();
            ComputeResource unwrapped = unwrapIfInitialized(computeResource);
            if (unwrapped instanceof CNGroupComputeResource cgr) {
                return whName + "(" + cgr.getCnGroupName() + ")";
            }
            return whName;
        } catch (Exception e) {
            LOG.warn("Failed to get warehouse name for computeResource: {}", computeResource, e);
            return "";
        }
    }

    /**
     * Records an optimistic per-FE in-flight read query against {@code workerGroupId} for {@code ctx}.
     * If {@code ctx} already had a prior in-flight binding, releases the previous binding first.
     */
    public void recordInFlightComputeResource(ConnectContext ctx, long workerGroupId) {
        if (ctx == null || workerGroupId < 0L) {
            return;
        }
        contextInFlightWorkerGroup.compute(ctx, (k, prevWgId) -> {
            if (prevWgId != null) {
                if (prevWgId == workerGroupId) {
                    return prevWgId;
                }
                decrementInFlight(prevWgId);
            }
            inFlightByWorkerGroup.computeIfAbsent(workerGroupId, id -> new AtomicInteger()).incrementAndGet();
            return workerGroupId;
        });
    }

    @Override
    public void releaseInFlightComputeResource(ConnectContext ctx) {
        if (ctx == null) {
            return;
        }
        contextInFlightWorkerGroup.computeIfPresent(ctx, (k, wgId) -> {
            decrementInFlight(wgId);
            return null;
        });
    }

    public int getInFlightCount(long workerGroupId) {
        if (workerGroupId < 0L) {
            return 0;
        }
        AtomicInteger counter = inFlightByWorkerGroup.get(workerGroupId);
        return counter == null ? 0 : Math.max(0, counter.get());
    }

    private void decrementInFlight(long workerGroupId) {
        AtomicInteger counter = inFlightByWorkerGroup.get(workerGroupId);
        if (counter != null) {
            counter.updateAndGet(v -> Math.max(0, v - 1));
        }
    }

    private static ComputeResource unwrapIfInitialized(ComputeResource computeResource) {
        ComputeResource current = computeResource;
        while (current instanceof LazyComputeResource lcr) {
            if (!lcr.isInitialized()) {
                return null;
            }
            current = lcr.get();
        }
        return current;
    }

    @Override
    public List<Long> getAllComputeNodeIds(long warehouseId) {
        if (!warehouseExists(warehouseId)) {
            throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("id: %d", warehouseId));
        }
        return computeResourceProvider.getAllComputeNodeIds(WarehouseComputeResource.of(warehouseId));
    }

    @Override
    public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
        if (computeResource == null) {
            return computeResourceProvider.getAllComputeNodeIds(null);
        }
        return super.getAllComputeNodeIds(computeResource);
    }

    @Override
    public void recordWarehouseInfoForTable(long tableId, ComputeResource computeResource) {
        if (computeResource == null || computeResource.getWarehouseId() == DEFAULT_WAREHOUSE_ID) {
            tableIdToWarehouseId.remove(tableId);
        } else {
            tableIdToWarehouseId.put(tableId, computeResource.getWarehouseId());
        }
    }

    @Override
    public void removeTableWarehouseInfo(long tableId) {
        tableIdToWarehouseId.remove(tableId);
    }

    @Override
    public ComputeResource getCompactionComputeResource(long tableId) {
        Warehouse warehouse = resolvePerTableWarehouse(Config.lake_compaction_warehouse, tableId, "compaction");
        return acquirePerTableComputeResource(warehouse, tableId, "compaction");
    }

    @Override
    public Warehouse getBackgroundWarehouse(long tableId) {
        return resolvePerTableWarehouse(Config.lake_background_warehouse, tableId, "background");
    }

    @Override
    public ComputeResource getBackgroundComputeResource(long tableId) {
        Warehouse warehouse = getBackgroundWarehouse(tableId);
        return acquirePerTableComputeResource(warehouse, tableId, "background");
    }

    @Override
    public Warehouse getBackgroundWarehouse() {
        String policy = normalizeFallbackPolicy(Config.warehouse_background_fallback_policy);
        if (POLICY_PIN_DEFAULT.equals(policy)) {
            return getWarehouse(DEFAULT_WAREHOUSE_ID);
        }

        String configuredName = Strings.isNullOrEmpty(Config.lake_background_warehouse)
                ? DEFAULT_WAREHOUSE_NAME
                : Config.lake_background_warehouse;
        Warehouse configured = DEFAULT_WAREHOUSE_NAME.equalsIgnoreCase(configuredName)
                ? getWarehouseAllowNull(DEFAULT_WAREHOUSE_ID)
                : getWarehouseAllowNull(configuredName);

        if (POLICY_STRICT.equals(policy)) {
            if (configured == null) {
                throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE,
                        String.format("name: %s", configuredName));
            }
            return configured;
        }

        // PREFER_CONFIGURED: use configured if usable; else float to default_warehouse or any RUNNING usable warehouse.
        if (configured != null && isWarehouseUsable(configured)) {
            return configured;
        }

        Warehouse defaultWh = getWarehouseAllowNull(DEFAULT_WAREHOUSE_ID);
        if (defaultWh != null && (configured == null || defaultWh.getId() != configured.getId())
                && isWarehouseUsable(defaultWh)) {
            logBackgroundWarnRateLimited("Configured background warehouse '{}' is unavailable; "
                    + "floating tableless background work to '{}'", configuredName, defaultWh.getName());
            return defaultWh;
        }

        List<Warehouse> candidates = getAllWarehouses();
        candidates.sort(Comparator.comparingLong(Warehouse::getId));
        for (Warehouse candidate : candidates) {
            if (candidate == null || candidate.getId() == DEFAULT_WAREHOUSE_ID) {
                continue;
            }
            if (configured != null && candidate.getId() == configured.getId()) {
                continue;
            }
            if (isWarehouseUsable(candidate)) {
                logBackgroundWarnRateLimited("Configured background warehouse '{}' and default_warehouse are "
                        + "unavailable; floating tableless background work to '{}'", configuredName, candidate.getName());
                return candidate;
            }
        }

        if (configured != null) {
            return configured;
        }
        if (defaultWh != null) {
            return defaultWh;
        }
        throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", configuredName));
    }

    @VisibleForTesting
    Map<Long, Long> getTableIdToWarehouseIdForTesting() {
        return Collections.unmodifiableMap(new HashMap<>(tableIdToWarehouseId));
    }

    private void applyCreateWarehouse(Warehouse wh) {
        if (wh == null || isDefaultWarehouse(wh)) {
            return;
        }
        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            idToWh.put(wh.getId(), wh);
            nameToWh.put(wh.getName(), wh);
        }
        notifyListeners(listener -> listener.onCreateWarehouse(wh));
    }

    private void applyAlterWarehouse(Warehouse wh) {
        if (wh == null || isDefaultWarehouse(wh)) {
            return;
        }
        Warehouse previous;
        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            previous = idToWh.get(wh.getId());
            if (previous == null) {
                previous = nameToWh.get(wh.getName());
            }
            if (previous != null && !Objects.equals(previous.getName(), wh.getName())) {
                nameToWh.remove(previous.getName());
            }
            idToWh.put(wh.getId(), wh);
            nameToWh.put(wh.getName(), wh);
        }
        cleanupDroppedCNGroups(previous, wh);
        notifyAlterListeners(previous, wh);
    }

    private void applyDropWarehouse(DropWarehouseLog log) {
        if (log == null || Strings.isNullOrEmpty(log.getWarehouseName())
                || isDefaultWarehouseName(log.getWarehouseName())) {
            return;
        }
        Warehouse removed;
        try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
            removed = nameToWh.remove(log.getWarehouseName());
            if (removed != null) {
                idToWh.remove(removed.getId());
                long removedId = removed.getId();
                tableIdToWarehouseId.entrySet().removeIf(entry -> Objects.equals(entry.getValue(), removedId));
            }
        }
        if (removed == null) {
            return;
        }
        for (long wgId : removed.getWorkerGroupIds()) {
            inFlightByWorkerGroup.remove(wgId);
            if (computeResourceProvider instanceof MultiWarehouseComputeResourceProvider provider) {
                provider.invalidateWorkerGroupCache(wgId);
            }
        }
        if (computeResourceProvider instanceof MultiWarehouseComputeResourceProvider provider) {
            provider.invalidateWarehouse(removed.getId());
        }
        notifyListeners(listener -> listener.onDropWarehouse(removed));
    }

    private void cleanupDroppedCNGroups(Warehouse previous, Warehouse updated) {
        if (!(previous instanceof ManagedWarehouse prevWh) || !(updated instanceof ManagedWarehouse nextWh)) {
            return;
        }
        Map<Long, CNGroupMeta> nextById = nextWh.getCnGroups();
        for (CNGroupMeta prevCg : prevWh.getCnGroups().values()) {
            if (prevCg != null && !nextById.containsKey(prevCg.getId())) {
                inFlightByWorkerGroup.remove(prevCg.getWorkerGroupId());
                if (computeResourceProvider instanceof MultiWarehouseComputeResourceProvider provider) {
                    provider.invalidateWorkerGroupCache(prevCg.getWorkerGroupId());
                }
            }
        }
    }

    private void notifyAlterListeners(Warehouse previous, Warehouse updated) {
        if (previous == null) {
            return;
        }
        if (previous instanceof ManagedWarehouse prevWh && updated instanceof ManagedWarehouse nextWh) {
            diffAndNotifyCNGroups(prevWh, nextWh);
        }
        if (previous.isAvailable() == updated.isAvailable()) {
            notifyListeners(listener -> {
                if (listener instanceof ExtendedWarehouseEventListener ext) {
                    ext.onAlterWarehouse(updated);
                }
            });
            return;
        }
        if (!updated.isAvailable()) {
            notifyListeners(listener -> {
                if (listener instanceof ExtendedWarehouseEventListener ext) {
                    ext.onSuspendWarehouse(updated);
                }
            });
        } else {
            notifyListeners(listener -> {
                if (listener instanceof ExtendedWarehouseEventListener ext) {
                    ext.onResumeWarehouse(updated);
                }
            });
        }
    }

    private void diffAndNotifyCNGroups(ManagedWarehouse prevWh, ManagedWarehouse nextWh) {
        Map<Long, CNGroupMeta> prevById = prevWh.getCnGroups();
        Map<Long, CNGroupMeta> nextById = nextWh.getCnGroups();

        for (CNGroupMeta prevCg : prevWh.getOrderedCNGroups()) {
            if (!nextById.containsKey(prevCg.getId())) {
                notifyListeners(listener -> {
                    if (listener instanceof ExtendedWarehouseEventListener ext) {
                        ext.onDropCNGroup(nextWh, prevCg);
                    } else {
                        listener.onDropCNGroup(nextWh, prevCg.getWorkerGroupId());
                    }
                });
            }
        }

        for (CNGroupMeta nextCg : nextWh.getOrderedCNGroups()) {
            CNGroupMeta prevCg = prevById.get(nextCg.getId());
            if (prevCg == null) {
                notifyListeners(listener -> {
                    if (listener instanceof ExtendedWarehouseEventListener ext) {
                        ext.onCreateCNGroup(nextWh, nextCg);
                    } else {
                        listener.onCreateCNGroup(nextWh, nextCg.getWorkerGroupId());
                    }
                });
            } else if (!prevCg.isEnabled() && nextCg.isEnabled()) {
                notifyListeners(listener -> {
                    if (listener instanceof ExtendedWarehouseEventListener ext) {
                        ext.onEnableCNGroup(nextWh, nextCg);
                    }
                });
            } else if (prevCg.isEnabled() && !nextCg.isEnabled()) {
                notifyListeners(listener -> {
                    if (listener instanceof ExtendedWarehouseEventListener ext) {
                        ext.onDisableCNGroup(nextWh, nextCg);
                    }
                });
            }
        }
    }

    private void notifyListeners(Consumer<WarehouseEventListener> action) {
        if (GlobalStateMgr.isCheckpointThread()) {
            return;
        }
        for (WarehouseEventListener listener : warehouseEventListeners) {
            if (listener == null) {
                continue;
            }
            try {
                action.accept(listener);
            } catch (Throwable t) {
                LOG.warn("WarehouseEventListener {} threw during notification; ignoring",
                        listener.getClass().getName(), t);
            }
        }
    }

    private Warehouse resolvePerTableWarehouse(String configuredName, long tableId, String purpose) {
        if (!Strings.isNullOrEmpty(configuredName) && !DEFAULT_WAREHOUSE_NAME.equalsIgnoreCase(configuredName)) {
            Warehouse configured = getWarehouseAllowNull(configuredName);
            if (configured != null) {
                return configured;
            }
            logBackgroundWarnRateLimited("Configured {} warehouse '{}' does not exist; falling back for table {}",
                    purpose, configuredName, tableId);
        }

        Long recordedWhId = tableIdToWarehouseId.get(tableId);
        if (recordedWhId != null && recordedWhId != DEFAULT_WAREHOUSE_ID) {
            Warehouse recorded = getWarehouseAllowNull(recordedWhId);
            if (recorded != null) {
                return recorded;
            }
            tableIdToWarehouseId.remove(tableId, recordedWhId);
            logBackgroundWarnRateLimited("Recorded warehouse {} for table {} was dropped; falling back to default_warehouse",
                    recordedWhId, tableId);
        }

        return getWarehouse(DEFAULT_WAREHOUSE_ID);
    }

    private ComputeResource acquirePerTableComputeResource(Warehouse warehouse, long tableId, String purpose) {
        try {
            return acquireComputeResource(CRAcquireContext.of(warehouse.getId()));
        } catch (ErrorReportException e) {
            if (e.getErrorCode() == ErrorCode.ERR_UNKNOWN_WAREHOUSE && !isDefaultWarehouse(warehouse)) {
                tableIdToWarehouseId.remove(tableId, warehouse.getId());
                logBackgroundWarnRateLimited("Warehouse '{}' ({}) disappeared before {} acquire for table {}; "
                        + "falling back to default_warehouse", warehouse.getName(), warehouse.getId(), purpose, tableId);
                return acquireComputeResource(CRAcquireContext.of(DEFAULT_WAREHOUSE_ID));
            }
            logBackgroundWarnRateLimited("Pausing {} for table {} on warehouse '{}' ({}): {}",
                    purpose, tableId, warehouse.getName(), warehouse.getId(), e.getMessage());
            throw e;
        }
    }

    private boolean isWarehouseUsable(Warehouse warehouse) {
        if (warehouse == null || !warehouse.isAvailable()) {
            return false;
        }
        return computeResourceProvider.isResourceAvailable(WarehouseComputeResource.of(warehouse.getId()));
    }

    private String normalizeFallbackPolicy(String rawPolicy) {
        String normalized = rawPolicy == null ? "" : rawPolicy.trim().toUpperCase(Locale.ROOT);
        if (POLICY_PIN_DEFAULT.equals(normalized)
                || POLICY_PREFER_CONFIGURED.equals(normalized)
                || POLICY_STRICT.equals(normalized)) {
            return normalized;
        }
        logBackgroundWarnRateLimited("Unknown or empty warehouse_background_fallback_policy '{}'; using {}",
                rawPolicy, POLICY_PREFER_CONFIGURED);
        return POLICY_PREFER_CONFIGURED;
    }

    private void logBackgroundWarnRateLimited(String message, Object... args) {
        long nowMs = System.currentTimeMillis();
        long prevMs = lastBackgroundWarnMs.get();
        if ((prevMs == 0L || nowMs - prevMs >= BACKGROUND_WARN_INTERVAL_MS)
                && lastBackgroundWarnMs.compareAndSet(prevMs, nowMs)) {
            LOG.warn(message, args);
        }
    }

    private void checkDropDependencies(GlobalStateMgr gsm, Warehouse wh) throws DdlException {
        List<String> blockers = new ArrayList<>();
        long whId = wh.getId();
        String whName = wh.getName();

        long[] nodeCounts = countAttachedNodes(gsm, whId);
        if (nodeCounts[0] > 0) {
            blockers.add(nodeCounts[0] + " compute node(s)");
        }
        if (nodeCounts[1] > 0) {
            blockers.add(nodeCounts[1] + " backend(s)");
        }

        long activeRoutineLoads = countActiveRoutineLoadJobs(gsm, whId);
        if (activeRoutineLoads > 0) {
            blockers.add(activeRoutineLoads + " active routine load job(s)");
        }

        long activePipes = countActivePipes(gsm, whName);
        if (activePipes > 0) {
            blockers.add(activePipes + " active pipe(s)");
        }

        long attachedMvs = countAttachedMaterializedViews(gsm, whId);
        if (attachedMvs > 0) {
            blockers.add(attachedMvs + " materialized view(s)");
        }

        long nonTerminalTasks = countNonTerminalTasks(gsm, whName);
        if (nonTerminalTasks > 0) {
            blockers.add(nonTerminalTasks + " non-terminal task(s)");
        }

        long activeQuerySlots = countActiveQuerySlots(gsm, whId);
        if (activeQuerySlots > 0) {
            blockers.add(activeQuerySlots + " active/queued query slot(s)");
        }

        if (!blockers.isEmpty()) {
            throw new DdlException("Cannot drop warehouse '" + whName + "' because it is still referenced by: "
                    + String.join(", ", blockers));
        }
    }

    private static long[] countAttachedNodes(GlobalStateMgr gsm, long warehouseId) {
        NodeMgr nodeMgr = gsm == null ? null : gsm.getNodeMgr();
        SystemInfoService clusterInfo = nodeMgr == null ? null : nodeMgr.getClusterInfo();
        if (clusterInfo == null) {
            return new long[] {0L, 0L};
        }
        long cnCount = 0L;
        long beCount = 0L;
        for (ComputeNode node : clusterInfo.backendAndComputeNodeStream().toList()) {
            if (node != null && node.getWarehouseId() == warehouseId) {
                if (node instanceof com.starrocks.system.Backend) {
                    beCount++;
                } else {
                    cnCount++;
                }
            }
        }
        return new long[] {cnCount, beCount};
    }

    private static long[] countAttachedNodesForWorkerGroup(GlobalStateMgr gsm, long warehouseId, long workerGroupId) {
        NodeMgr nodeMgr = gsm == null ? null : gsm.getNodeMgr();
        SystemInfoService clusterInfo = nodeMgr == null ? null : nodeMgr.getClusterInfo();
        if (clusterInfo == null) {
            return new long[] {0L, 0L};
        }
        long cnCount = 0L;
        long beCount = 0L;
        for (ComputeNode node : clusterInfo.backendAndComputeNodeStream().toList()) {
            if (node != null && node.getWarehouseId() == warehouseId && node.getWorkerGroupId() == workerGroupId) {
                if (node instanceof com.starrocks.system.Backend) {
                    beCount++;
                } else {
                    cnCount++;
                }
            }
        }
        return new long[] {cnCount, beCount};
    }

    private static long countActiveQuerySlots(GlobalStateMgr gsm, long warehouseId) {
        BaseSlotManager slotManager = gsm == null ? null : gsm.getSlotManager();
        if (slotManager == null) {
            return 0L;
        }
        BaseSlotTracker tracker = slotManager.getSlotTracker(warehouseId);
        if (tracker == null) {
            return 0L;
        }
        return tracker.getCurrentCurrency() + tracker.getQueuePendingLength();
    }

    private static long countActiveQuerySlotsForWorkerGroup(GlobalStateMgr gsm, long warehouseId, long workerGroupId) {
        BaseSlotManager slotManager = gsm == null ? null : gsm.getSlotManager();
        if (slotManager == null) {
            return 0L;
        }
        List<TCNGroupLoadInfo> loads = slotManager.getCNGroupLoadInfos(warehouseId);
        if (loads != null && !loads.isEmpty()) {
            for (TCNGroupLoadInfo info : loads) {
                if (info != null && info.isSetWorker_group_id() && info.getWorker_group_id() == workerGroupId) {
                    long running = info.isSetRunning_queries() ? info.getRunning_queries() : 0L;
                    long pending = info.isSetPending_queries() ? info.getPending_queries() : 0L;
                    return running + pending;
                }
            }
        }
        BaseSlotTracker tracker = slotManager.getSlotTracker(warehouseId);
        if (tracker == null) {
            return 0L;
        }
        Collection<LogicalSlot> slots = tracker.getSlots();
        if (slots != null && !slots.isEmpty()) {
            return slots.stream()
                    .filter(s -> s != null
                            && s.getWorkerGroupId() == workerGroupId
                            && s.getState() != LogicalSlot.State.RELEASED
                            && s.getState() != LogicalSlot.State.CANCELLED)
                    .count();
        }
        return tracker.getCurrentCurrency() + tracker.getQueuePendingLength();
    }

    private static long countActiveRoutineLoadJobs(GlobalStateMgr gsm, long warehouseId) {
        RoutineLoadMgr rlMgr = gsm == null ? null : gsm.getRoutineLoadMgr();
        if (rlMgr == null) {
            return 0L;
        }
        List<RoutineLoadJob> jobs;
        try {
            jobs = rlMgr.getJob(null, null, false);
        } catch (MetaNotFoundException e) {
            return 0L;
        }
        if (jobs == null || jobs.isEmpty()) {
            return 0L;
        }
        long count = 0L;
        for (RoutineLoadJob job : jobs) {
            if (job != null && job.getState() != null && !job.getState().isFinalState()
                    && job.getWarehouseId() == warehouseId) {
                count++;
            }
        }
        return count;
    }

    private static long countActivePipes(GlobalStateMgr gsm, String warehouseName) {
        PipeManager pipeManager = gsm == null ? null : gsm.getPipeManager();
        if (pipeManager == null) {
            return 0L;
        }
        List<Pipe> pipes = pipeManager.getAllPipes();
        if (pipes == null || pipes.isEmpty()) {
            return 0L;
        }
        long count = 0L;
        for (Pipe pipe : pipes) {
            if (pipe == null) {
                continue;
            }
            Pipe.State state = pipe.getState();
            if (state == Pipe.State.FINISHED) {
                continue;
            }
            String pipeWarehouse = getPropertyIgnoreCase(pipe.getProperties(), PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            if (pipeWarehouse == null) {
                pipeWarehouse = getPropertyIgnoreCase(pipe.getTaskProperties(), PropertyAnalyzer.PROPERTIES_WAREHOUSE);
            }
            if (pipeWarehouse != null && pipeWarehouse.equalsIgnoreCase(warehouseName)) {
                count++;
            }
        }
        return count;
    }

    private static long countAttachedMaterializedViews(GlobalStateMgr gsm, long warehouseId) {
        LocalMetastore localMetastore = gsm == null ? null : gsm.getLocalMetastore();
        if (localMetastore == null) {
            return 0L;
        }
        List<Long> dbIds = localMetastore.getDbIds();
        if (dbIds == null || dbIds.isEmpty()) {
            return 0L;
        }

        boolean hasLockManager = gsm.getLockManager() != null;
        long count = 0L;
        for (Long dbId : dbIds) {
            if (dbId == null) {
                continue;
            }
            Database db = localMetastore.getDb(dbId);
            if (db == null) {
                continue;
            }
            List<MaterializedView> mvs;
            if (hasLockManager) {
                Locker dbLocker = new Locker();
                if (!dbLocker.lockDatabaseAndCheckExist(db, LockType.INTENTION_SHARED)) {
                    continue;
                }
                try {
                    mvs = db.getMaterializedViews();
                } finally {
                    dbLocker.unLockDatabase(db.getId(), LockType.INTENTION_SHARED);
                }
            } else {
                mvs = db.getMaterializedViews();
            }

            if (mvs == null || mvs.isEmpty()) {
                continue;
            }
            for (MaterializedView mv : mvs) {
                if (mv == null) {
                    continue;
                }
                if (hasLockManager) {
                    Locker tableLocker = new Locker();
                    if (!tableLocker.lockTableAndCheckDbExist(db, mv.getId(), LockType.READ)) {
                        continue;
                    }
                    try {
                        Table current = db.getTable(mv.getId());
                        if (current instanceof MaterializedView currentMv
                                && currentMv.getWarehouseId() == warehouseId) {
                            count++;
                        }
                    } finally {
                        tableLocker.unLockTablesWithIntensiveDbLock(
                                db.getId(), Collections.singletonList(mv.getId()), LockType.READ);
                    }
                } else if (mv.getWarehouseId() == warehouseId) {
                    count++;
                }
            }
        }
        return count;
    }

    private static long countNonTerminalTasks(GlobalStateMgr gsm, String warehouseName) {
        TaskManager taskManager = gsm == null ? null : gsm.getTaskManager();
        if (taskManager == null) {
            return 0L;
        }
        TaskRunScheduler scheduler = taskManager.getTaskRunScheduler();
        Set<Long> blockingTaskIds = new HashSet<>();
        long extraRunCount = 0L;
        long nowMs = System.currentTimeMillis();

        List<Task> tasks = taskManager.filterTasks(null);
        if (tasks != null) {
            for (Task task : tasks) {
                if (task == null) {
                    continue;
                }
                if (!taskReferencesWarehouse(task, warehouseName)) {
                    continue;
                }
                if (!isTaskTerminal(task, scheduler, nowMs)) {
                    blockingTaskIds.add(task.getId());
                }
            }
        }

        if (scheduler != null) {
            for (TaskRun run : scheduler.getCopiedPendingTaskRuns()) {
                extraRunCount += countActiveTaskRunIfUnseen(run, warehouseName, blockingTaskIds);
            }
            for (TaskRun run : scheduler.getCopiedRunningTaskRuns()) {
                extraRunCount += countActiveTaskRunIfUnseen(run, warehouseName, blockingTaskIds);
            }
        }
        return blockingTaskIds.size() + extraRunCount;
    }

    private static long countActiveTaskRunIfUnseen(TaskRun run, String warehouseName, Set<Long> seenTaskIds) {
        if (run == null || run.getStatus() == null) {
            return 0L;
        }
        TaskRunStatus status = run.getStatus();
        if (status.getState() != null && status.getState().isFinishState()) {
            return 0L;
        }
        String runWarehouse = getPropertyIgnoreCase(status.getProperties(), PropertyAnalyzer.PROPERTIES_WAREHOUSE);
        if (Strings.isNullOrEmpty(runWarehouse) && run.getTask() != null) {
            if (!taskReferencesWarehouse(run.getTask(), warehouseName)) {
                return 0L;
            }
        } else if (!warehouseName.equalsIgnoreCase(runWarehouse)) {
            return 0L;
        }
        if (seenTaskIds.add(run.getTaskId())) {
            return 1L;
        }
        return 0L;
    }

    private static boolean isTaskTerminal(Task task, TaskRunScheduler scheduler, long nowMs) {
        Long expireTime = task.getExpireTime();
        if (expireTime != null && expireTime > 0L && nowMs > expireTime) {
            return true;
        }
        Constants.TaskState state = task.getState();
        if (state == Constants.TaskState.ACTIVE || state == Constants.TaskState.PAUSE) {
            return false;
        }
        return scheduler == null || scheduler.getRunnableTaskRun(task.getId()) == null;
    }

    private static boolean taskReferencesWarehouse(Task task, String warehouseName) {
        String propWh = getPropertyIgnoreCase(task.getProperties(), PropertyAnalyzer.PROPERTIES_WAREHOUSE);
        if (propWh != null) {
            return propWh.equalsIgnoreCase(warehouseName);
        }
        if (task.getSource() == Constants.TaskSource.MV) {
            try {
                return warehouseName.equalsIgnoreCase(task.getWarehouseName());
            } catch (Exception ignored) {
                return false;
            }
        }
        return false;
    }

    private static String getPropertyIgnoreCase(Map<String, String> properties, String key) {
        if (properties == null || properties.isEmpty() || key == null) {
            return null;
        }
        String direct = properties.get(key);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private ManagedWarehouse requireManagedWarehouseForMutation(String warehouseName, String action)
            throws DdlException {
        if (isDefaultWarehouseName(warehouseName)) {
            throw new DdlException("Cannot " + action + " default_warehouse");
        }
        Warehouse existing = getWarehouseAllowNull(warehouseName);
        if (existing == null) {
            throw ddlException(ErrorCode.ERR_UNKNOWN_WAREHOUSE, String.format("name: %s", warehouseName));
        }
        if (isDefaultWarehouse(existing) || !(existing instanceof ManagedWarehouse managed)) {
            throw new DdlException("Cannot " + action + " default_warehouse");
        }
        return managed;
    }

    private static int parseReplicaNum(Map<String, String> properties) {
        String raw = properties == null ? null : properties.get(WarehousePropertyValidator.PROP_REPLICA_NUM);
        if (Strings.isNullOrEmpty(raw)) {
            return WarehousePropertyValidator.DEFAULT_REPLICA_NUM;
        }
        return Integer.parseInt(raw);
    }

    private static int parseMinRoutableNodes(Map<String, String> properties) {
        String raw = properties == null ? null : properties.get(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES);
        if (Strings.isNullOrEmpty(raw)) {
            return WarehousePropertyValidator.DEFAULT_MIN_ROUTABLE_NODES;
        }
        return Integer.parseInt(raw);
    }

    private static void requireSharedDataMode() throws DdlException {
        if (!RunMode.isSharedDataMode()) {
            throw ddlException(ErrorCode.ERR_NOT_SUPPORTED_STATEMENT_IN_SHARED_NOTHING_MODE);
        }
    }

    private static String requireValidWarehouseName(String name) throws DdlException {
        if (Strings.isNullOrEmpty(name)) {
            throw ddlException(ErrorCode.ERR_INVALID_WAREHOUSE_NAME);
        }
        return name;
    }

    private static String requireValidCNGroupName(String name) throws DdlException {
        if (Strings.isNullOrEmpty(name)) {
            throw ddlException(ErrorCode.ERR_INVALID_CNGROUP_NAME);
        }
        return name;
    }

    private static void validateWarehouseNameFormat(String name) throws DdlException {
        if (name.length() > FeNameFormat.MAX_COMMON_NAME_LENGTH || !name.matches(FeNameFormat.COMMON_NAME_REGEX)) {
            throw ddlException(ErrorCode.ERR_WRONG_NAME_FORMAT, "warehouse", name);
        }
    }

    private static void validateCNGroupNameFormat(String name) throws DdlException {
        if (name.length() > FeNameFormat.MAX_COMMON_NAME_LENGTH || !name.matches(FeNameFormat.COMMON_NAME_REGEX)) {
            throw ddlException(ErrorCode.ERR_WRONG_NAME_FORMAT, "cngroup", name);
        }
    }

    private static boolean isDefaultWarehouse(Warehouse wh) {
        return wh instanceof DefaultWarehouse
                || wh.getId() == DEFAULT_WAREHOUSE_ID
                || DEFAULT_WAREHOUSE_NAME.equalsIgnoreCase(wh.getName());
    }

    private static boolean isDefaultWarehouseName(String name) {
        return DEFAULT_WAREHOUSE_NAME.equalsIgnoreCase(name);
    }

    private static boolean isDefaultCNGroupName(String name) {
        return CNGroupMeta.DEFAULT_CNGROUP_NAME.equalsIgnoreCase(name);
    }

    private static DdlException ddlException(ErrorCode errorCode, Object... objs) {
        ErrorReport.report(errorCode, objs);
        return new DdlException(errorCode, objs);
    }
}
