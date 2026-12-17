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
import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.StarRocksException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.CRAcquireStrategy;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Multi-warehouse {@link ComputeResourceProvider} with an instance-scoped TTL cache for StarMgr
 * worker-group membership, null-safe FE node filtering, zero-delay {@code isAlive()} liveness
 * filtering on every read, and Multi-CNGroup {@code SELECT} burst routing with per-FE herd control.
 */
public class MultiWarehouseComputeResourceProvider implements ComputeResourceProvider {
    private static final Logger LOG = LogManager.getLogger(MultiWarehouseComputeResourceProvider.class);
    private static final long LOCAL_FIRST_WARN_INTERVAL_MS = 60_000L;
    private static final double RELATIVE_LOAD_EPSILON = 1e-9;

    private record CacheEntry(List<Long> workerIds, long expireAtMs) {
    }

    private record CandidateLoad(CNGroupMeta group, boolean saturated, double relativeLoad, int pending) {
    }

    private final ConcurrentHashMap<Long, CacheEntry> workerGroupCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicInteger> roundRobinCursors = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Object> selectionLocks = new ConcurrentHashMap<>();
    private final AtomicLong lastLocalFirstWarnMs = new AtomicLong(-1L);
    private final LongSupplier clockMs;
    private volatile CNGroupLoadSyncDaemon loadSyncDaemon;

    public MultiWarehouseComputeResourceProvider() {
        this(System::currentTimeMillis, null);
    }

    MultiWarehouseComputeResourceProvider(LongSupplier clockMs) {
        this(clockMs, null);
    }

    MultiWarehouseComputeResourceProvider(LongSupplier clockMs, CNGroupLoadSyncDaemon loadSyncDaemon) {
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs cannot be null");
        this.loadSyncDaemon = loadSyncDaemon;
    }

    public void setLoadSyncDaemon(CNGroupLoadSyncDaemon loadSyncDaemon) {
        this.loadSyncDaemon = loadSyncDaemon;
    }

    public CNGroupLoadSyncDaemon getLoadSyncDaemon() {
        return loadSyncDaemon;
    }

    @Override
    public ComputeResource ofComputeResource(long warehouseId, long workerGroupId) {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        WarehouseManager warehouseManager = gsm == null ? null : gsm.getWarehouseMgr();
        if (warehouseManager != null) {
            Warehouse warehouse = resolveWarehouseAllowNull(warehouseManager, warehouseId);
            if (warehouse instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups()) {
                if (workerGroupId < 0L || workerGroupId == mw.getPrimaryWorkerGroupId()) {
                    return WarehouseComputeResource.of(warehouseId);
                }
                CNGroupMeta cg = mw.getCNGroupByWorkerGroupId(workerGroupId);
                if (cg != null) {
                    return CNGroupComputeResource.of(warehouseId, workerGroupId, cg.getId(), cg.getName());
                }
                return CNGroupComputeResource.of(warehouseId, workerGroupId, -1L, "");
            }
        }
        return WarehouseComputeResource.of(warehouseId);
    }

    @Override
    public List<ComputeResource> getComputeResources(Warehouse warehouse) {
        if (warehouse == null) {
            throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, "warehouse is null");
        }
        // Always return the single stock WarehouseComputeResource so DataCacheSelectExecutor
        // (CACHE SELECT) never persists a CNGroupComputeResource into TransactionState.
        return Lists.newArrayList(WarehouseComputeResource.of(warehouse.getId()));
    }

    @Override
    public Optional<ComputeResource> acquireComputeResource(Warehouse warehouse, CRAcquireContext acquireContext) {
        if (warehouse == null) {
            String detail = acquireContext != null
                    ? String.format("id: %d", acquireContext.getWarehouseId())
                    : "warehouse is null";
            throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, detail);
        }
        if (warehouse instanceof ManagedWarehouse managedWarehouse
                && managedWarehouse.getState() == WarehouseState.SUSPENDED) {
            throw ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_SUSPENDED, warehouse.getName());
        }
        if (!warehouse.isAvailable()) {
            LOG.warn("warehouse {} is not available", warehouse.getName());
            return Optional.empty();
        }
        if (!RunMode.isSharedDataMode()
                || !(warehouse instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups())
                || acquireContext == null
                || acquireContext.getIntent() != CRAcquireContext.Intent.READ_QUERY) {
            WarehouseComputeResource computeResource = WarehouseComputeResource.of(warehouse.getId());
            if (!isResourceAvailable(computeResource)) {
                LOG.warn("failed to get alive compute nodes from warehouse {}", warehouse.getName());
                return Optional.empty();
            }
            return Optional.of(computeResource);
        }

        return acquireMultiCNGroupReadResource(mw, acquireContext);
    }

    private Optional<ComputeResource> acquireMultiCNGroupReadResource(ManagedWarehouse mw,
                                                                      CRAcquireContext acquireContext) {
        List<CNGroupMeta> orderedGroups = mw.getOrderedCNGroups();
        if (orderedGroups.isEmpty()) {
            LOG.warn("warehouse {} has no CNGroups", mw.getName());
            return Optional.empty();
        }

        List<CNGroupMeta> eligible = new ArrayList<>(orderedGroups.size());
        int primaryAliveCount = 0;
        CNGroupMeta primary = orderedGroups.get(0);
        for (int i = 0; i < orderedGroups.size(); i++) {
            CNGroupMeta cg = orderedGroups.get(i);
            int aliveCount = countAliveOwnedComputeNodes(mw.getId(), cg.getWorkerGroupId());
            if (i == 0) {
                primaryAliveCount = aliveCount;
            }
            if (cg.isEnabled() && aliveCount >= cg.getMinRoutableNodes()) {
                eligible.add(cg);
            }
        }

        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        WarehouseManager warehouseManager = gsm == null ? null : gsm.getWarehouseMgr();
        MultiWarehouseManager multiWarehouseManager =
                warehouseManager instanceof MultiWarehouseManager m ? m : null;

        CNGroupMeta chosen;
        if (eligible.isEmpty()) {
            if (primaryAliveCount <= 0) {
                LOG.warn("failed to get alive compute nodes from warehouse {}", mw.getName());
                return Optional.empty();
            }
            chosen = primary;
            recordInFlight(multiWarehouseManager, acquireContext, chosen.getWorkerGroupId());
        } else if (eligible.size() == 1) {
            chosen = eligible.get(0);
            recordInFlight(multiWarehouseManager, acquireContext, chosen.getWorkerGroupId());
        } else {
            CRAcquireStrategy strategy = resolveStrategy(mw.getName(), acquireContext.getStrategy());
            Map<Long, TCNGroupLoadInfo> loadsByWg = fetchGroupLoadsAllowNull(gsm, mw.getId());
            Object selectionLock = selectionLocks.computeIfAbsent(mw.getId(), id -> new Object());
            synchronized (selectionLock) {
                if (loadsByWg == null) {
                    chosen = selectWithUnknownLoad(mw.getId(), eligible, strategy);
                } else {
                    chosen = selectWithKnownLoad(mw, eligible, strategy, loadsByWg, multiWarehouseManager);
                }
                recordInFlight(multiWarehouseManager, acquireContext, chosen.getWorkerGroupId());
            }
        }

        return Optional.of(CNGroupComputeResource.of(
                mw.getId(), chosen.getWorkerGroupId(), chosen.getId(), chosen.getName()));
    }

    private CRAcquireStrategy resolveStrategy(String warehouseName, CRAcquireStrategy requested) {
        CRAcquireStrategy strategy = requested != null ? requested : CRAcquireStrategy.STANDARD;
        if (strategy == CRAcquireStrategy.LOCAL_FIRST) {
            logLocalFirstFallbackRateLimited(warehouseName);
            return CRAcquireStrategy.STANDARD;
        }
        return strategy;
    }

    private void logLocalFirstFallbackRateLimited(String warehouseName) {
        long nowMs = clockMs.getAsLong();
        long prevMs = lastLocalFirstWarnMs.get();
        if ((prevMs < 0L || nowMs - prevMs >= LOCAL_FIRST_WARN_INTERVAL_MS)
                && lastLocalFirstWarnMs.compareAndSet(prevMs, nowMs)) {
            LOG.warn("CNGroup schedule strategy LOCAL_FIRST is not implemented in Phase 2; "
                    + "falling back to STANDARD for warehouse {}", warehouseName);
        }
    }

    /**
     * Fetches per-worker-group load telemetry for {@code warehouseId}.
     * On the Leader FE, reads directly from {@link BaseSlotManager#getCNGroupLoadInfos(long)}.
     * On Follower/Observer FEs, reads from {@link CNGroupLoadSyncDaemon}; returns {@code null}
     * if missing, stale, or empty for this warehouse (unknown load fallback).
     */
    private Map<Long, TCNGroupLoadInfo> fetchGroupLoadsAllowNull(GlobalStateMgr gsm, long warehouseId) {
        if (gsm != null && gsm.isLeader()) {
            BaseSlotManager slotManager = gsm.getSlotManager();
            List<TCNGroupLoadInfo> infos = slotManager == null ? null : slotManager.getCNGroupLoadInfos(warehouseId);
            if (infos == null || infos.isEmpty()) {
                return Collections.emptyMap();
            }
            Map<Long, TCNGroupLoadInfo> byWg = new HashMap<>(infos.size() * 2);
            for (TCNGroupLoadInfo info : infos) {
                if (info != null && info.isSetWorker_group_id()) {
                    byWg.put(info.getWorker_group_id(), info);
                }
            }
            return byWg;
        }

        CNGroupLoadSyncDaemon daemon = this.loadSyncDaemon;
        CNGroupLoadSnapshot snapshot = daemon == null ? null : daemon.getLatestSnapshot();
        if (snapshot == null || snapshot.isStale(clockMs.getAsLong(), Config.warehouse_cngroup_load_stale_ms)) {
            return null;
        }
        Map<Long, TCNGroupLoadInfo> warehouseLoads = snapshot.getWarehouseLoads(warehouseId);
        return warehouseLoads.isEmpty() ? null : warehouseLoads;
    }

    private CNGroupMeta selectWithUnknownLoad(long warehouseId, List<CNGroupMeta> eligible,
                                              CRAcquireStrategy strategy) {
        if (strategy == CRAcquireStrategy.RANDOM) {
            return pickRoundRobin(warehouseId, eligible);
        }
        return eligible.get(0);
    }

    private CNGroupMeta selectWithKnownLoad(ManagedWarehouse mw, List<CNGroupMeta> eligible,
                                            CRAcquireStrategy strategy, Map<Long, TCNGroupLoadInfo> loadsByWg,
                                            MultiWarehouseManager multiWarehouseManager) {
        List<CandidateLoad> candidates = new ArrayList<>(eligible.size());
        for (CNGroupMeta cg : eligible) {
            candidates.add(evaluateCandidateLoad(mw, cg, loadsByWg.get(cg.getWorkerGroupId()), multiWarehouseManager));
        }

        if (strategy == CRAcquireStrategy.RANDOM) {
            return selectRandom(mw.getId(), candidates);
        }
        return selectStandard(candidates);
    }

    private CandidateLoad evaluateCandidateLoad(ManagedWarehouse mw, CNGroupMeta cg, TCNGroupLoadInfo info,
                                                MultiWarehouseManager multiWarehouseManager) {
        int running = (info != null && info.isSetRunning_queries()) ? Math.max(0, info.getRunning_queries()) : 0;
        int pending = (info != null && info.isSetPending_queries()) ? Math.max(0, info.getPending_queries()) : 0;
        int allocatedSlots = (info != null && info.isSetAllocated_slots()) ? Math.max(0, info.getAllocated_slots()) : 0;
        int maxSlots = (info != null && info.isSetMax_slots()) ? Math.max(0, info.getMax_slots()) : 0;
        double maxMemUsedPct = (info != null && info.isSetMax_mem_used_pct()) ? info.getMax_mem_used_pct() : 0.0;
        int maxCpuUsedPermille = (info != null && info.isSetMax_cpu_used_permille())
                ? info.getMax_cpu_used_permille() : 0;
        boolean memoryGateBlocked = info != null && info.isSetMemory_gate_blocked() && info.isMemory_gate_blocked();

        int concurrencyLimit = resolveEffectiveConcurrencyLimit(mw, cg, info);
        double effectiveMemLimit = resolveEffectiveMemLimit(mw, cg);
        int effectiveCpuLimit = resolveEffectiveCpuLimit(mw, cg);
        int inFlight = multiWarehouseManager != null ? multiWarehouseManager.getInFlightCount(cg.getWorkerGroupId()) : 0;

        boolean saturated = memoryGateBlocked
                || (effectiveMemLimit > 0.0 && maxMemUsedPct >= effectiveMemLimit)
                || (effectiveCpuLimit > 0 && maxCpuUsedPermille >= effectiveCpuLimit)
                || pending > 0
                || (concurrencyLimit > 0 && (long) running + pending + inFlight >= concurrencyLimit)
                || (maxSlots > 0 && (long) allocatedSlots + inFlight >= maxSlots);

        double relativeLoad;
        if (concurrencyLimit > 0) {
            relativeLoad = ((double) running + pending + inFlight) / concurrencyLimit;
        } else if (maxSlots > 0) {
            relativeLoad = ((double) allocatedSlots + pending + inFlight) / maxSlots;
        } else {
            relativeLoad = (double) running + pending + inFlight;
        }
        return new CandidateLoad(cg, saturated, relativeLoad, pending);
    }

    private CNGroupMeta selectStandard(List<CandidateLoad> candidates) {
        for (CandidateLoad candidate : candidates) {
            if (!candidate.saturated()) {
                return candidate.group();
            }
        }
        CandidateLoad best = candidates.get(0);
        for (int i = 1; i < candidates.size(); i++) {
            CandidateLoad current = candidates.get(i);
            double diff = current.relativeLoad() - best.relativeLoad();
            if (diff < -RELATIVE_LOAD_EPSILON) {
                best = current;
            } else if (Math.abs(diff) <= RELATIVE_LOAD_EPSILON && current.pending() < best.pending()) {
                best = current;
            }
        }
        return best.group();
    }

    private CNGroupMeta selectRandom(long warehouseId, List<CandidateLoad> candidates) {
        List<CandidateLoad> pool = new ArrayList<>(candidates.size());
        for (CandidateLoad candidate : candidates) {
            if (!candidate.saturated()) {
                pool.add(candidate);
            }
        }
        if (pool.isEmpty()) {
            pool = candidates;
        }

        double minLoad = Double.POSITIVE_INFINITY;
        for (CandidateLoad candidate : pool) {
            if (candidate.relativeLoad() < minLoad) {
                minLoad = candidate.relativeLoad();
            }
        }

        List<CNGroupMeta> tied = new ArrayList<>(pool.size());
        for (CandidateLoad candidate : pool) {
            if (Math.abs(candidate.relativeLoad() - minLoad) <= RELATIVE_LOAD_EPSILON) {
                tied.add(candidate.group());
            }
        }
        if (tied.size() == 1) {
            return tied.get(0);
        }
        return pickRoundRobin(warehouseId, tied);
    }

    private CNGroupMeta pickRoundRobin(long warehouseId, List<CNGroupMeta> groups) {
        AtomicInteger cursor = roundRobinCursors.computeIfAbsent(warehouseId, id -> new AtomicInteger(0));
        int index = Math.floorMod(cursor.getAndIncrement(), groups.size());
        return groups.get(index);
    }

    private static void recordInFlight(MultiWarehouseManager multiWarehouseManager,
                                       CRAcquireContext acquireContext, long workerGroupId) {
        if (multiWarehouseManager != null && acquireContext != null && acquireContext.getConnectContext() != null) {
            multiWarehouseManager.recordInFlightComputeResource(acquireContext.getConnectContext(), workerGroupId);
        }
    }

    private static int resolveEffectiveConcurrencyLimit(ManagedWarehouse mw, CNGroupMeta cg, TCNGroupLoadInfo info) {
        if (info != null && info.isSetConcurrency_limit()) {
            return Math.max(0, info.getConcurrency_limit());
        }
        if (Config.enable_query_queue_v2) {
            Optional<Integer> cgVal = parseNonNegativeInt(
                    cg.getProperty(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT));
            if (cgVal.isPresent()) {
                return cgVal.get();
            }
            Optional<Integer> whVal = parseNonNegativeInt(
                    mw.getProperty(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT));
            if (whVal.isPresent()) {
                return whVal.get();
            }
        }
        return Math.max(0, GlobalVariable.getQueryQueueConcurrencyLimit());
    }

    private static double resolveEffectiveMemLimit(ManagedWarehouse mw, CNGroupMeta cg) {
        if (Config.enable_query_queue_v2) {
            Optional<Double> cgVal = parseFraction(
                    cg.getProperty(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT));
            if (cgVal.isPresent()) {
                return cgVal.get();
            }
            Optional<Double> whVal = parseFraction(
                    mw.getProperty(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT));
            if (whVal.isPresent()) {
                return whVal.get();
            }
        }
        return GlobalVariable.getQueryQueueMemUsedPctLimit();
    }

    private static int resolveEffectiveCpuLimit(ManagedWarehouse mw, CNGroupMeta cg) {
        if (Config.enable_query_queue_v2) {
            Optional<Integer> cgVal = parseNonNegativeInt(
                    cg.getProperty(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT));
            if (cgVal.isPresent()) {
                return cgVal.get();
            }
            Optional<Integer> whVal = parseNonNegativeInt(
                    mw.getProperty(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT));
            if (whVal.isPresent()) {
                return whVal.get();
            }
        }
        return Math.max(0, GlobalVariable.getQueryQueueCpuUsedPermilleLimit());
    }

    private static Optional<Integer> parseNonNegativeInt(Optional<String> raw) {
        if (raw.isEmpty() || raw.get().isEmpty()) {
            return Optional.empty();
        }
        try {
            int parsed = Integer.parseInt(raw.get());
            return parsed >= 0 ? Optional.of(parsed) : Optional.empty();
        } catch (NumberFormatException ignored) {
            return Optional.empty();
        }
    }

    private static Optional<Double> parseFraction(Optional<String> raw) {
        if (raw.isEmpty() || raw.get().isEmpty()) {
            return Optional.empty();
        }
        try {
            double parsed = Double.parseDouble(raw.get());
            if (!Double.isNaN(parsed) && !Double.isInfinite(parsed) && parsed >= 0.0 && parsed <= 1.0) {
                return Optional.of(parsed);
            }
        } catch (NumberFormatException ignored) {
            // Fall through to empty.
        }
        return Optional.empty();
    }

    @Override
    public boolean isResourceAvailable(ComputeResource computeResource) {
        if (!RunMode.isSharedDataMode()) {
            return true;
        }
        if (computeResource == null) {
            return false;
        }
        try {
            GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
            WarehouseManager warehouseManager = gsm == null ? null : gsm.getWarehouseMgr();
            if (warehouseManager == null) {
                return false;
            }

            ComputeResource unwrapped = computeResource;
            while (unwrapped instanceof LazyComputeResource lcr) {
                if (!lcr.isInitialized()) {
                    return isUninitializedWarehouseAvailable(warehouseManager, lcr.getWarehouseId());
                }
                unwrapped = lcr.get();
                if (unwrapped == null) {
                    return false;
                }
            }

            Warehouse warehouse = resolveWarehouseAllowNull(warehouseManager, unwrapped.getWarehouseId());
            if (warehouse == null || !warehouse.isAvailable()) {
                return false;
            }
            if (unwrapped instanceof CNGroupComputeResource cgr) {
                if (!(warehouse instanceof ManagedWarehouse mw)) {
                    return false;
                }
                // Intentionally omit cnGroup.isEnabled(): a mid-planning DISABLE CNGROUP must
                // let already-acquired in-flight queries finish without throwing errors.
                if (mw.getCNGroupByWorkerGroupId(cgr.getWorkerGroupId()) == null) {
                    return false;
                }
                return !getAliveComputeNodes(cgr).isEmpty();
            }
            return !getAliveComputeNodes(unwrapped).isEmpty();
        } catch (Exception e) {
            LOG.warn("Failed to get alive compute nodes from starMgr : {}", e.getMessage());
            return false;
        }
    }

    private boolean isUninitializedWarehouseAvailable(WarehouseManager warehouseManager, long warehouseId) {
        Warehouse warehouse = resolveWarehouseAllowNull(warehouseManager, warehouseId);
        if (warehouse == null || !warehouse.isAvailable()) {
            return false;
        }
        if (warehouse instanceof ManagedWarehouse mw && mw.hasMultipleCNGroups()) {
            for (CNGroupMeta cg : mw.getOrderedCNGroups()) {
                int aliveCount = countAliveOwnedComputeNodes(mw.getId(), cg.getWorkerGroupId());
                if (cg.isPrimary() && aliveCount > 0) {
                    return true;
                }
                if (cg.isEnabled() && aliveCount >= cg.getMinRoutableNodes()) {
                    return true;
                }
            }
            return false;
        }
        return !getAliveComputeNodes(WarehouseComputeResource.of(warehouseId)).isEmpty();
    }

    @Override
    public List<Long> getAllComputeNodeIds(ComputeResource computeResource) {
        List<ComputeNode> ownedNodes = resolveOwnedComputeNodes(computeResource, false);
        List<Long> validNodeIds = new ArrayList<>(ownedNodes.size());
        for (ComputeNode node : ownedNodes) {
            validNodeIds.add(node.getId());
        }
        return validNodeIds;
    }

    @Override
    public List<ComputeNode> getAliveComputeNodes(ComputeResource computeResource) {
        return resolveOwnedComputeNodes(computeResource, true);
    }

    private int countAliveOwnedComputeNodes(long warehouseId, long workerGroupId) {
        List<Long> rawWorkerIds;
        try {
            rawWorkerIds = getRawWorkerIds(workerGroupId);
        } catch (StarRocksException e) {
            LOG.warn("Fail to get compute node ids from starMgr : {}", e.getMessage());
            return 0;
        }
        if (rawWorkerIds.isEmpty()) {
            return 0;
        }
        SystemInfoService systemInfoService = getSystemInfoService();
        if (systemInfoService == null) {
            return 0;
        }
        int aliveCount = 0;
        for (int i = 0, size = rawWorkerIds.size(); i < size; i++) {
            Long id = rawWorkerIds.get(i);
            if (id == null) {
                continue;
            }
            ComputeNode node = systemInfoService.getBackendOrComputeNode(id);
            if (node != null
                    && node.getWarehouseId() == warehouseId
                    && node.getWorkerGroupId() == workerGroupId
                    && node.isAlive()) {
                aliveCount++;
            }
        }
        return aliveCount;
    }

    private List<ComputeNode> resolveOwnedComputeNodes(ComputeResource computeResource, boolean aliveOnly) {
        if (computeResource == null) {
            return Lists.newArrayList();
        }
        long warehouseId = computeResource.getWarehouseId();
        long workerGroupId = computeResource.getWorkerGroupId();
        List<Long> rawWorkerIds;
        try {
            rawWorkerIds = getRawWorkerIds(workerGroupId);
        } catch (StarRocksException e) {
            LOG.warn("Fail to get compute node ids from starMgr : {}", e.getMessage());
            return Lists.newArrayList();
        }
        if (rawWorkerIds.isEmpty()) {
            return Lists.newArrayList();
        }
        SystemInfoService systemInfoService = getSystemInfoService();
        if (systemInfoService == null) {
            return Lists.newArrayList();
        }
        List<ComputeNode> ownedNodes = new ArrayList<>(rawWorkerIds.size());
        for (Long id : rawWorkerIds) {
            if (id == null) {
                continue;
            }
            ComputeNode node = systemInfoService.getBackendOrComputeNode(id);
            if (node == null
                    || node.getWarehouseId() != warehouseId
                    || node.getWorkerGroupId() != workerGroupId) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Filtered out missing or mismatched FE node {} (nodeWh={}, nodeWg={}) "
                                    + "for warehouse {} worker group {}",
                            id,
                            node == null ? -1L : node.getWarehouseId(),
                            node == null ? -1L : node.getWorkerGroupId(),
                            warehouseId,
                            workerGroupId);
                }
                continue;
            }
            if (!aliveOnly || node.isAlive()) {
                ownedNodes.add(node);
            }
        }
        return ownedNodes;
    }

    /**
     * Best-effort cache invalidation for a worker group (for example, on {@code DROP WAREHOUSE}).
     */
    public void invalidateWorkerGroupCache(long workerGroupId) {
        workerGroupCache.remove(workerGroupId);
    }

    /**
     * Removes per-warehouse routing state (round-robin cursor and selection lock) when a
     * warehouse is dropped.
     */
    public void invalidateWarehouse(long warehouseId) {
        roundRobinCursors.remove(warehouseId);
        selectionLocks.remove(warehouseId);
    }

    @VisibleForTesting
    boolean hasRoundRobinCursorForTesting(long warehouseId) {
        return roundRobinCursors.containsKey(warehouseId);
    }

    @VisibleForTesting
    boolean hasSelectionLockForTesting(long warehouseId) {
        return selectionLocks.containsKey(warehouseId);
    }

    /**
     * Clears all cached worker-group memberships on this provider instance.
     */
    public void clearCache() {
        workerGroupCache.clear();
    }

    private List<Long> getRawWorkerIds(long workerGroupId) throws StarRocksException {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        StarOSAgent starOSAgent = gsm == null ? null : gsm.getStarOSAgent();
        if (starOSAgent == null) {
            return Collections.emptyList();
        }
        long ttlMs = Config.warehouse_compute_node_cache_ttl_ms;
        if (ttlMs <= 0L) {
            if (!workerGroupCache.isEmpty()) {
                workerGroupCache.remove(workerGroupId);
            }
            return fetchWorkersFromStarMgr(starOSAgent, workerGroupId);
        }
        CacheEntry cached = workerGroupCache.get(workerGroupId);
        if (cached != null && clockMs.getAsLong() < cached.expireAtMs()) {
            return cached.workerIds();
        }
        List<Long> fetched = fetchWorkersFromStarMgr(starOSAgent, workerGroupId);
        long afterMs = clockMs.getAsLong();
        long expireAtMs = (afterMs > 0L && ttlMs > Long.MAX_VALUE - afterMs) ? Long.MAX_VALUE : afterMs + ttlMs;
        workerGroupCache.put(workerGroupId, new CacheEntry(fetched, expireAtMs));
        return fetched;
    }

    private static List<Long> fetchWorkersFromStarMgr(StarOSAgent starOSAgent, long workerGroupId)
            throws StarRocksException {
        List<Long> workerIds = starOSAgent.getWorkersByWorkerGroup(workerGroupId);
        if (workerIds == null || workerIds.isEmpty()) {
            return Collections.emptyList();
        }
        List<Long> snapshot = new ArrayList<>(workerIds.size());
        for (Long id : workerIds) {
            if (id != null) {
                snapshot.add(id);
            }
        }
        return Collections.unmodifiableList(snapshot);
    }

    private static Warehouse resolveWarehouseAllowNull(WarehouseManager warehouseManager, long warehouseId) {
        Warehouse warehouse = warehouseManager.getWarehouseAllowNull(warehouseId);
        if (warehouse == null && warehouseManager.warehouseExists(warehouseId)) {
            warehouse = warehouseManager.getWarehouse(warehouseId);
        }
        return warehouse;
    }

    private static SystemInfoService getSystemInfoService() {
        GlobalStateMgr gsm = GlobalStateMgr.getCurrentState();
        NodeMgr nodeMgr = gsm == null ? null : gsm.getNodeMgr();
        return nodeMgr == null ? null : nodeMgr.getClusterInfo();
    }
}
