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
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.FrontendDaemon;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TGetWarehousesRequest;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.warehouse.Warehouse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Background daemon running on non-Leader FEs (Followers/Observers) to periodically fetch
 * lightweight {@code cngroup_loads_only} snapshots from the Leader FE.
 *
 * <p>Skips polling completely on the Leader FE and whenever no warehouse has more than one CNGroup.
 */
public class CNGroupLoadSyncDaemon extends FrontendDaemon {
    private static final Logger LOG = LogManager.getLogger(CNGroupLoadSyncDaemon.class);
    private static final String DAEMON_NAME = "cngroup-load-sync-daemon";
    private static final long MIN_SYNC_INTERVAL_MS = 100L;
    private static final long WARN_LOG_INTERVAL_MS = 30_000L;

    @FunctionalInterface
    public interface LeaderWarehouseFetcher {
        TGetWarehousesResponse fetch(TGetWarehousesRequest req) throws Exception;
    }

    private final LeaderWarehouseFetcher fetcher;
    private final LongSupplier clockMs;
    private volatile CNGroupLoadSnapshot latestSnapshot = CNGroupLoadSnapshot.empty();
    private volatile long unfetchedSinceMs;
    private long lastWarnLogMs = -1L;

    public CNGroupLoadSyncDaemon() {
        this(CNGroupLoadSyncDaemon::fetchFromLeader, System::currentTimeMillis);
    }

    public CNGroupLoadSyncDaemon(LeaderWarehouseFetcher fetcher, LongSupplier clockMs) {
        super(DAEMON_NAME, normalizeIntervalMs(Config.warehouse_cngroup_load_sync_interval_ms));
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher cannot be null");
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs cannot be null");
        this.unfetchedSinceMs = this.clockMs.getAsLong();
    }

    private static long normalizeIntervalMs(long configuredIntervalMs) {
        return Math.max(MIN_SYNC_INTERVAL_MS, configuredIntervalMs);
    }

    private static TGetWarehousesResponse fetchFromLeader(TGetWarehousesRequest req) throws Exception {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        if (globalStateMgr == null || globalStateMgr.getNodeMgr() == null) {
            throw new IllegalStateException("GlobalStateMgr or NodeMgr is not initialized");
        }
        Pair<String, Integer> leaderIpAndPort = globalStateMgr.getNodeMgr().getLeaderIpAndRpcPort();
        if (leaderIpAndPort == null
                || Strings.isNullOrEmpty(leaderIpAndPort.first)
                || leaderIpAndPort.second == null
                || leaderIpAndPort.second <= 0) {
            throw new IllegalStateException("Leader FE RPC address is not available");
        }
        TNetworkAddress leaderAddr = new TNetworkAddress(leaderIpAndPort.first, leaderIpAndPort.second);
        return ThriftRPCRequestExecutor.call(
                ThriftConnectionPool.frontendPool,
                leaderAddr,
                client -> client.getWarehouses(req));
    }

    @Override
    protected void runAfterCatalogReady() {
        setInterval(normalizeIntervalMs(Config.warehouse_cngroup_load_sync_interval_ms));

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        if (globalStateMgr == null) {
            return;
        }
        if (globalStateMgr.isLeader()) {
            if (latestSnapshot.getFetchedAtMs() > 0L) {
                latestSnapshot = CNGroupLoadSnapshot.empty();
            }
            unfetchedSinceMs = clockMs.getAsLong();
            return;
        }

        WarehouseManager warehouseMgr = globalStateMgr.getWarehouseMgr();
        if (warehouseMgr == null || !hasAnyMultiCNGroupWarehouse(warehouseMgr)) {
            if (latestSnapshot.getFetchedAtMs() > 0L) {
                latestSnapshot = CNGroupLoadSnapshot.empty();
            }
            unfetchedSinceMs = clockMs.getAsLong();
            return;
        }

        TGetWarehousesRequest request = new TGetWarehousesRequest().setCngroup_loads_only(true);
        try {
            long fetchStartMs = clockMs.getAsLong();
            TGetWarehousesResponse response = fetcher.fetch(request);
            if (response != null
                    && response.isSetStatus()
                    && response.getStatus() != null
                    && response.getStatus().getStatus_code() == TStatusCode.OK) {
                latestSnapshot = CNGroupLoadSnapshot.fromResponse(response, fetchStartMs);
                lastWarnLogMs = -1L;
            } else {
                String statusSummary = (response == null || response.getStatus() == null)
                        ? "null"
                        : String.valueOf(response.getStatus().getStatus_code());
                logFetchFailure(clockMs.getAsLong(), "non-OK response status=" + statusSummary, null);
            }
        } catch (Exception e) {
            logFetchFailure(clockMs.getAsLong(), e.getMessage(), e);
        }
    }

    private boolean hasAnyMultiCNGroupWarehouse(WarehouseManager warehouseMgr) {
        List<Warehouse> warehouses = warehouseMgr.getAllWarehouses();
        if (warehouses == null || warehouses.isEmpty()) {
            return false;
        }
        for (Warehouse warehouse : warehouses) {
            if (warehouse == null) {
                continue;
            }
            if (warehouse instanceof ManagedWarehouse && ((ManagedWarehouse) warehouse).hasMultipleCNGroups()) {
                return true;
            }
            if (warehouseMgr.hasMultipleCNGroups(warehouse.getId())) {
                return true;
            }
        }
        return false;
    }

    private void logFetchFailure(long nowMs, String reason, Throwable cause) {
        if (lastWarnLogMs < 0L || nowMs - lastWarnLogMs >= WARN_LOG_INTERVAL_MS) {
            lastWarnLogMs = nowMs;
            if (cause != null) {
                LOG.warn("Failed to sync CNGroup load snapshot from Leader FE: {}", reason, cause);
            } else {
                LOG.warn("Failed to sync CNGroup load snapshot from Leader FE: {}", reason);
            }
        } else if (LOG.isDebugEnabled()) {
            LOG.debug("Suppressed CNGroup load sync failure from Leader FE: {}", reason, cause);
        }
    }

    public CNGroupLoadSnapshot getLatestSnapshot() {
        return latestSnapshot;
    }

    public long getSyncAgeMs() {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        if (globalStateMgr != null && globalStateMgr.isLeader()) {
            return 0L;
        }
        long nowMs = clockMs.getAsLong();
        CNGroupLoadSnapshot snapshot = latestSnapshot;
        if (snapshot.getFetchedAtMs() <= 0L) {
            return Math.max(0L, nowMs - unfetchedSinceMs);
        }
        return snapshot.getAgeMs(nowMs);
    }
}
