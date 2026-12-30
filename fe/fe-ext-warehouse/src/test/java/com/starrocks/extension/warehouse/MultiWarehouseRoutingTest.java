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

import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MultiWarehouseRoutingTest {
    private String prevCompactionWh;
    private String prevBackgroundWh;
    private String prevFallbackPolicy;
    private long prevCacheTtlMs;

    private MultiWarehouseManager manager;
    private SystemInfoService systemInfoService;
    private StarOSAgent starOSAgent;
    private Map<Long, List<Long>> wgToNodeIds;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeEach
    public void setUp() throws Exception {
        prevCompactionWh = Config.lake_compaction_warehouse;
        prevBackgroundWh = Config.lake_background_warehouse;
        prevFallbackPolicy = Config.warehouse_background_fallback_policy;
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;

        Config.lake_compaction_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.lake_background_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.warehouse_background_fallback_policy = "PREFER_CONFIGURED";
        Config.warehouse_compute_node_cache_ttl_ms = 0L;

        manager = new MultiWarehouseManager();
        manager.initDefaultWarehouse();

        wgToNodeIds = new HashMap<>();
        systemInfoService = new SystemInfoService();
        starOSAgent = Mockito.mock(StarOSAgent.class);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(Mockito.anyLong()))
                .thenAnswer(inv -> wgToNodeIds.getOrDefault((Long) inv.getArgument(0), Collections.emptyList()));

        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        GlobalStateMgr gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(manager);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
        gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);

        runModeStatic = Mockito.mockStatic(RunMode.class);
        runModeStatic.when(RunMode::isSharedDataMode).thenReturn(true);
    }

    @AfterEach
    public void tearDown() {
        if (runModeStatic != null) {
            runModeStatic.close();
        }
        if (gsmStatic != null) {
            gsmStatic.close();
        }
        Config.lake_compaction_warehouse = prevCompactionWh;
        Config.lake_background_warehouse = prevBackgroundWh;
        Config.warehouse_background_fallback_policy = prevFallbackPolicy;
        Config.warehouse_compute_node_cache_ttl_ms = prevCacheTtlMs;
    }

    private ManagedWarehouse registerWarehouse(long id, String name, long wgId) {
        ManagedWarehouse wh = ManagedWarehouse.create(
                id, name, "", id * 10L, wgId, Map.of(), 1_700_000_000_000L);
        manager.replayCreateWarehouse(wh);
        return wh;
    }

    private void attachAliveNode(long nodeId, long warehouseId, long workerGroupId) {
        ComputeNode cn = new ComputeNode(nodeId, "10.0.0." + nodeId, 9050);
        cn.setWarehouseId(warehouseId);
        cn.setWorkerGroupId(workerGroupId);
        cn.setAlive(true);
        systemInfoService.addComputeNode(cn);
        wgToNodeIds.computeIfAbsent(workerGroupId, k -> new java.util.ArrayList<>()).add(nodeId);
    }

    @Test
    public void testPerTable3TierRoutingPauseRuleAndStaleAffinityReset() {
        ManagedWarehouse whEtl = registerWarehouse(10L, "wh_etl", 1001L);
        ManagedWarehouse whCompact = registerWarehouse(20L, "wh_compact", 2001L);
        ManagedWarehouse whBg = registerWarehouse(30L, "wh_bg", 3001L);

        attachAliveNode(1L, WarehouseManager.DEFAULT_WAREHOUSE_ID, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        attachAliveNode(2L, whEtl.getId(), whEtl.getPrimaryWorkerGroupId());
        attachAliveNode(3L, whCompact.getId(), whCompact.getPrimaryWorkerGroupId());
        attachAliveNode(4L, whBg.getId(), whBg.getPrimaryWorkerGroupId());

        long tableId = 777L;

        // Tier 3: no config, no recorded affinity -> default_warehouse
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // Tier 2: recorded affinity routes compaction and background to wh_etl
        manager.recordWarehouseInfoForTable(tableId, WarehouseComputeResource.of(whEtl.getId()));
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());

        // Tier 1: explicit lake_compaction_warehouse / lake_background_warehouse overrides Tier 2
        Config.lake_compaction_warehouse = "wh_compact";
        Config.lake_background_warehouse = "wh_bg";
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whCompact.getId());
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId()).isEqualTo(whBg.getId());

        // Reset Tier 1 back to default_warehouse -> Tier 2 takes over again
        Config.lake_compaction_warehouse = WarehouseManager.DEFAULT_WAREHOUSE_NAME;
        Config.lake_background_warehouse = "";

        // Pause-on-suspended: even with default_warehouse alive, suspended Tier 2 MUST throw ERR_WAREHOUSE_SUSPENDED
        ManagedWarehouse suspendedEtl = whEtl.withState(WarehouseState.SUSPENDED, 1_700_000_005_000L);
        manager.replayAlterWarehouse(suspendedEtl);
        assertThatThrownBy(() -> manager.getCompactionComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));
        assertThatThrownBy(() -> manager.getBackgroundComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));

        // Pause-on-0-CNs: running warehouse with 0 alive CNs MUST throw ERR_WAREHOUSE_UNAVAILABLE
        manager.replayAlterWarehouse(whEtl);
        wgToNodeIds.put(whEtl.getPrimaryWorkerGroupId(), Collections.emptyList());
        assertThatThrownBy(() -> manager.getCompactionComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));
        assertThatThrownBy(() -> manager.getBackgroundComputeResource(tableId))
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));

        // Re-attach CN, then test Stale Affinity Reset (Review Focus #5)
        wgToNodeIds.put(whEtl.getPrimaryWorkerGroupId(), List.of(2L));
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId()).isEqualTo(whEtl.getId());

        manager.recordWarehouseInfoForTable(tableId, WarehouseManager.DEFAULT_RESOURCE);
        assertThat(manager.getTableIdToWarehouseIdForTesting()).doesNotContainKey(tableId);
        assertThat(manager.getCompactionComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(tableId).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // Dropped warehouse fallback: if recorded warehouse is dropped, fall back to default_warehouse & evict
        long table2 = 888L;
        manager.recordWarehouseInfoForTable(table2, WarehouseComputeResource.of(whEtl.getId()));
        manager.replayDropWarehouse(new DropWarehouseLog("wh_etl"));
        assertThat(manager.getCompactionComputeResource(table2).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getBackgroundComputeResource(table2).getWarehouseId())
                .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        assertThat(manager.getTableIdToWarehouseIdForTesting()).doesNotContainKey(table2);
    }

    @Test
    public void testTablelessBackgroundWarehouseFallbackPolicies() {
        ManagedWarehouse whBg = registerWarehouse(30L, "wh_bg", 3001L);
        ManagedWarehouse whBi = registerWarehouse(40L, "wh_bi", 4001L);

        attachAliveNode(1L, WarehouseManager.DEFAULT_WAREHOUSE_ID, StarOSAgent.DEFAULT_WORKER_GROUP_ID);
        attachAliveNode(4L, whBg.getId(), whBg.getPrimaryWorkerGroupId());
        attachAliveNode(5L, whBi.getId(), whBi.getPrimaryWorkerGroupId());

        // 1. PIN_DEFAULT always returns default_warehouse regardless of lake_background_warehouse
        Config.lake_background_warehouse = "wh_bg";
        Config.warehouse_background_fallback_policy = "PIN_DEFAULT";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // 2. PREFER_CONFIGURED uses lake_background_warehouse when usable
        Config.warehouse_background_fallback_policy = "PREFER_CONFIGURED";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBg.getId());

        // If configured wh_bg is suspended, PREFER_CONFIGURED prefers default_warehouse when alive
        manager.replayAlterWarehouse(whBg.withState(WarehouseState.SUSPENDED, 1_700_000_005_000L));
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // If default_warehouse is scaled to 0 CNs too, PREFER_CONFIGURED floats to any RUNNING warehouse (wh_bi)
        wgToNodeIds.put(StarOSAgent.DEFAULT_WORKER_GROUP_ID, Collections.emptyList());
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBi.getId());

        // 3. STRICT returns only lake_background_warehouse and pauses when suspended/0-CN
        Config.warehouse_background_fallback_policy = "STRICT";
        assertThat(manager.getBackgroundWarehouse().getId()).isEqualTo(whBg.getId());
        assertThatThrownBy(() -> manager.getBackgroundComputeResource())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_SUSPENDED));

        // Under STRICT with 0 CNs on running wh_bg -> ERR_WAREHOUSE_UNAVAILABLE
        manager.replayAlterWarehouse(whBg);
        wgToNodeIds.put(whBg.getPrimaryWorkerGroupId(), Collections.emptyList());
        assertThatThrownBy(() -> manager.getBackgroundComputeResource())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE));

        // Under STRICT with missing configured warehouse -> ERR_UNKNOWN_WAREHOUSE
        Config.lake_background_warehouse = "wh_missing";
        assertThatThrownBy(() -> manager.getBackgroundWarehouse())
                .isInstanceOf(ErrorReportException.class)
                .satisfies(t -> assertThat(((ErrorReportException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));
        ComputeResource defaultCr = WarehouseManager.DEFAULT_RESOURCE;
        assertThat(defaultCr.getWarehouseId()).isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
    }
}
