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

import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TWarehouseInfo;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable snapshot of per-(warehouse, workerGroup) CNGroup load metrics synced from the Leader FE.
 */
public final class CNGroupLoadSnapshot {
    private static final CNGroupLoadSnapshot EMPTY = new CNGroupLoadSnapshot(Collections.emptyMap(), 0L);

    private final Map<Long, Map<Long, TCNGroupLoadInfo>> loadsByWarehouseAndWg;
    private final long fetchedAtMs;

    private CNGroupLoadSnapshot(Map<Long, Map<Long, TCNGroupLoadInfo>> loadsByWarehouseAndWg, long fetchedAtMs) {
        this.loadsByWarehouseAndWg = loadsByWarehouseAndWg;
        this.fetchedAtMs = fetchedAtMs;
    }

    public static CNGroupLoadSnapshot empty() {
        return EMPTY;
    }

    /**
     * Builds an immutable snapshot from a Leader {@link TGetWarehousesResponse}.
     * Returns {@link #empty()} if {@code response} is {@code null}.
     */
    public static CNGroupLoadSnapshot fromResponse(TGetWarehousesResponse response, long fetchedAtMs) {
        if (response == null) {
            return EMPTY;
        }
        List<TWarehouseInfo> warehouseInfos = response.getWarehouse_infos();
        if (warehouseInfos == null || warehouseInfos.isEmpty()) {
            return new CNGroupLoadSnapshot(Collections.emptyMap(), fetchedAtMs);
        }

        Map<Long, Map<Long, TCNGroupLoadInfo>> mutableOuter = new HashMap<>();
        for (TWarehouseInfo whInfo : warehouseInfos) {
            if (whInfo == null || !whInfo.isSetId()) {
                continue;
            }
            List<TCNGroupLoadInfo> loads = whInfo.getCngroup_loads();
            if (loads == null || loads.isEmpty()) {
                continue;
            }
            Map<Long, TCNGroupLoadInfo> byWg = mutableOuter.computeIfAbsent(whInfo.getId(), ignored -> new HashMap<>());
            for (TCNGroupLoadInfo loadInfo : loads) {
                if (loadInfo == null || !loadInfo.isSetWorker_group_id()) {
                    continue;
                }
                byWg.put(loadInfo.getWorker_group_id(), new TCNGroupLoadInfo(loadInfo));
            }
        }

        if (mutableOuter.isEmpty()) {
            return new CNGroupLoadSnapshot(Collections.emptyMap(), fetchedAtMs);
        }

        Map<Long, Map<Long, TCNGroupLoadInfo>> frozenOuter = new HashMap<>(mutableOuter.size());
        for (Map.Entry<Long, Map<Long, TCNGroupLoadInfo>> entry : mutableOuter.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                frozenOuter.put(entry.getKey(), Collections.unmodifiableMap(entry.getValue()));
            }
        }
        return new CNGroupLoadSnapshot(Collections.unmodifiableMap(frozenOuter), fetchedAtMs);
    }

    public TCNGroupLoadInfo getLoad(long warehouseId, long workerGroupId) {
        Map<Long, TCNGroupLoadInfo> byWg = loadsByWarehouseAndWg.get(warehouseId);
        if (byWg == null) {
            return null;
        }
        return byWg.get(workerGroupId);
    }

    public Map<Long, TCNGroupLoadInfo> getWarehouseLoads(long warehouseId) {
        return loadsByWarehouseAndWg.getOrDefault(warehouseId, Collections.emptyMap());
    }

    public boolean isEmpty() {
        return loadsByWarehouseAndWg.isEmpty();
    }

    public long getFetchedAtMs() {
        return fetchedAtMs;
    }

    public long getAgeMs(long nowMs) {
        return fetchedAtMs <= 0L ? Long.MAX_VALUE : Math.max(0L, nowMs - fetchedAtMs);
    }

    public boolean isStale(long nowMs, long staleMs) {
        return fetchedAtMs <= 0L || nowMs - fetchedAtMs > staleMs;
    }
}
