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

import com.google.common.collect.Lists;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.StarRocksException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Multi-warehouse {@link ComputeResourceProvider} with an instance-scoped TTL cache for StarMgr
 * worker-group membership, null-safe FE node filtering, and zero-delay {@code isAlive()} liveness
 * filtering on every read.
 */
public class MultiWarehouseComputeResourceProvider implements ComputeResourceProvider {
    private static final Logger LOG = LogManager.getLogger(MultiWarehouseComputeResourceProvider.class);

    private record CacheEntry(List<Long> workerIds, long expireAtMs) {
    }

    private final ConcurrentHashMap<Long, CacheEntry> workerGroupCache = new ConcurrentHashMap<>();
    private final LongSupplier clockMs;

    public MultiWarehouseComputeResourceProvider() {
        this(System::currentTimeMillis);
    }

    MultiWarehouseComputeResourceProvider(LongSupplier clockMs) {
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs cannot be null");
    }

    @Override
    public ComputeResource ofComputeResource(long warehouseId, long workerGroupId) {
        return WarehouseComputeResource.of(warehouseId);
    }

    @Override
    public List<ComputeResource> getComputeResources(Warehouse warehouse) {
        if (warehouse == null) {
            throw ErrorReportException.report(ErrorCode.ERR_UNKNOWN_WAREHOUSE, "warehouse is null");
        }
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
        WarehouseComputeResource computeResource = WarehouseComputeResource.of(warehouse.getId());
        if (!isResourceAvailable(computeResource)) {
            LOG.warn("failed to get alive compute nodes from warehouse {}", warehouse.getName());
            return Optional.empty();
        }
        return Optional.of(computeResource);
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
            Warehouse warehouse = resolveWarehouseAllowNull(warehouseManager, computeResource.getWarehouseId());
            if (warehouse == null || !warehouse.isAvailable()) {
                return false;
            }
            return !getAliveComputeNodes(computeResource).isEmpty();
        } catch (Exception e) {
            LOG.warn("Failed to get alive compute nodes from starMgr : {}", e.getMessage());
            return false;
        }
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
