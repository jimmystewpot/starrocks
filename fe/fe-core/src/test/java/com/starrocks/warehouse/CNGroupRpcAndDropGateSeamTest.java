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

package com.starrocks.warehouse;

import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.http.rest.WarehouseInfosBuilder;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.load.streamload.StreamLoadMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.metric.WarehouseMetricMgr;
import com.starrocks.persist.DropBackendInfo;
import com.starrocks.persist.DropComputeNodeLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TGetWarehousesRequest;
import com.starrocks.thrift.TGetWarehousesResponse;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TWarehouseInfo;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CNGroupRpcAndDropGateSeamTest {
    private static final long WH_ID = 10001L;
    private static final String WH_NAME = "wh_bi";

    private boolean savedTraceHistoricalNode;

    @BeforeEach
    public void setUp() {
        savedTraceHistoricalNode = Config.enable_trace_historical_node;
        Config.enable_trace_historical_node = false;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_trace_historical_node = savedTraceHistoricalNode;
    }

    private static List<TCNGroupLoadInfo> buildCNGroupLoads(int count) {
        List<TCNGroupLoadInfo> loads = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            TCNGroupLoadInfo info = new TCNGroupLoadInfo()
                    .setCngroup_id(2000L + i)
                    .setWorker_group_id(3000L + i)
                    .setRunning_queries(i)
                    .setPending_queries(i % 3)
                    .setConcurrency_limit(20)
                    .setMax_mem_used_pct(0.25 + (i * 0.01))
                    .setMax_cpu_used_permille(100 + i * 10)
                    .setMemory_gate_blocked(false)
                    .setAlive_nodes(4)
                    .setAllocated_slots(i * 2)
                    .setMax_slots(64);
            loads.add(info);
        }
        return loads;
    }

    private static final class RecordingWarehouse extends DefaultWarehouse {
        private final List<ComputeNode> validatedNodes = new ArrayList<>();
        private final List<String> validatedCNGroupNames = new ArrayList<>();
        private String rejectMessage;

        private RecordingWarehouse(long id, String name) {
            super(id, name);
        }

        private void setRejectMessage(String rejectMessage) {
            this.rejectMessage = rejectMessage;
        }

        @Override
        public void validateRemoveNodeFromCNGroup(ComputeNode node, String cnGroupName) throws DdlException {
            validatedNodes.add(node);
            validatedCNGroupNames.add(cnGroupName);
            if (rejectMessage != null) {
                throw new DdlException(rejectMessage);
            }
        }
    }

    @Test
    public void testWarehouseInfoToThriftIncludesCNGroupLoadsOnlyWhenNonEmpty() {
        WarehouseInfo emptyInfo = new WarehouseInfo(WH_ID, WH_NAME);
        assertThat(emptyInfo.getCNGroupLoads()).isNull();
        assertThat(emptyInfo.toThrift().isSetCngroup_loads()).isFalse();

        emptyInfo.setCNGroupLoads(Collections.emptyList());
        assertThat(emptyInfo.toThrift().isSetCngroup_loads()).isFalse();

        List<TCNGroupLoadInfo> loads = buildCNGroupLoads(2);
        WarehouseInfo populatedInfo = new WarehouseInfo(WH_ID, WH_NAME);
        populatedInfo.setCNGroupLoads(loads);
        assertThat(populatedInfo.getCNGroupLoads()).isEqualTo(loads);

        TWarehouseInfo thrift = populatedInfo.toThrift();
        assertThat(thrift.isSetCngroup_loads()).isTrue();
        assertThat(thrift.getCngroup_loads()).hasSize(2);
        assertThat(thrift.getCngroup_loads().get(0).getCngroup_id()).isEqualTo(2000L);
        assertThat(thrift.getCngroup_loads().get(1).getWorker_group_id()).isEqualTo(3001L);
    }

    @Test
    public void testGetWarehousesCNGroupLoadsOnlySkipsJobMgrsAndMetricsAndMeetsLatencyBudget() throws Exception {
        Warehouse wh = new DefaultWarehouse(WH_ID, WH_NAME);
        List<TCNGroupLoadInfo> expectedLoads = buildCNGroupLoads(16);

        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.getAllWarehouses()).thenReturn(Collections.singletonList(wh));

        BaseSlotManager slotManager = mock(BaseSlotManager.class);
        when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(expectedLoads);

        LoadMgr loadMgr = mock(LoadMgr.class);
        when(loadMgr.getWarehouseLoadInfo()).thenThrow(new AssertionError("LoadMgr must not be touched"));
        RoutineLoadMgr routineLoadMgr = mock(RoutineLoadMgr.class);
        when(routineLoadMgr.getWarehouseLoadInfo()).thenThrow(new AssertionError("RoutineLoadMgr must not be touched"));
        StreamLoadMgr streamLoadMgr = mock(StreamLoadMgr.class);
        when(streamLoadMgr.getWarehouseLoadInfo()).thenThrow(new AssertionError("StreamLoadMgr must not be touched"));

        GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
        when(mockGlobalState.getWarehouseMgr()).thenReturn(warehouseManager);
        when(mockGlobalState.getSlotManager()).thenReturn(slotManager);
        when(mockGlobalState.getLoadMgr()).thenThrow(new AssertionError("getLoadMgr must not be called"));
        when(mockGlobalState.getRoutineLoadMgr()).thenThrow(new AssertionError("getRoutineLoadMgr must not be called"));
        when(mockGlobalState.getStreamLoadMgr()).thenThrow(new AssertionError("getStreamLoadMgr must not be called"));

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return mockGlobalState;
            }
        };
        new MockUp<WarehouseMetricMgr>() {
            @Mock
            public Map<Long, Long> getUnfinishedQueries() {
                throw new AssertionError("WarehouseMetricMgr.getUnfinishedQueries must not be called");
            }

            @Mock
            public Map<Long, Long> getUnfinishedBackupJobs() {
                throw new AssertionError("WarehouseMetricMgr.getUnfinishedBackupJobs must not be called");
            }

            @Mock
            public Map<Long, Long> getUnfinishedRestoreJobs() {
                throw new AssertionError("WarehouseMetricMgr.getUnfinishedRestoreJobs must not be called");
            }

            @Mock
            public Map<Long, Long> getLastFinishedJobTimestampMs() {
                throw new AssertionError("WarehouseMetricMgr.getLastFinishedJobTimestampMs must not be called");
            }
        };

        FrontendServiceImpl service = new FrontendServiceImpl(null);
        TGetWarehousesRequest request = new TGetWarehousesRequest().setCngroup_loads_only(true);

        TGetWarehousesResponse response = service.getWarehouses(request);
        assertThat(response.getStatus().getStatus_code()).isEqualTo(TStatusCode.OK);
        assertThat(response.getWarehouse_infos()).hasSize(1);
        TWarehouseInfo tw = response.getWarehouse_infos().get(0);
        assertThat(tw.getId()).isEqualTo(WH_ID);
        assertThat(tw.getWarehouse()).isEqualTo(WH_NAME);
        assertThat(tw.isSetCngroup_loads()).isTrue();
        assertThat(tw.getCngroup_loads()).hasSize(16);
        assertThat(tw.getCngroup_loads().get(15).getWorker_group_id()).isEqualTo(3015L);

        // Warmup before micro-benchmark.
        for (int i = 0; i < 20; i++) {
            service.getWarehouses(request);
        }

        int iterations = 200;
        long startNs = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            TGetWarehousesResponse iterResp = service.getWarehouses(request);
            assertThat(iterResp.getWarehouse_infos().get(0).getCngroup_loads()).hasSize(16);
        }
        long elapsedNs = System.nanoTime() - startNs;
        double meanMs = (elapsedNs / (double) iterations) / 1_000_000.0;
        assertThat(meanMs).isLessThan(1.0);
    }

    @Test
    public void testGetWarehousesFullPopulatesJobMetricsAndCNGroupLoads() throws Exception {
        Warehouse wh = new DefaultWarehouse(WH_ID, WH_NAME);
        List<TCNGroupLoadInfo> expectedLoads = buildCNGroupLoads(2);

        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.getAllWarehouses()).thenReturn(Collections.singletonList(wh));

        BaseSlotManager slotManager = mock(BaseSlotManager.class);
        when(slotManager.getCNGroupLoadInfos(WH_ID)).thenReturn(expectedLoads);

        LoadMgr loadMgr = mock(LoadMgr.class);
        when(loadMgr.getWarehouseLoadInfo()).thenReturn(Map.of(WH_ID, new WarehouseLoadStatusInfo(3L, 1000L)));
        RoutineLoadMgr routineLoadMgr = mock(RoutineLoadMgr.class);
        when(routineLoadMgr.getWarehouseLoadInfo()).thenReturn(Map.of(WH_ID, new WarehouseLoadStatusInfo(2L, 2000L)));
        StreamLoadMgr streamLoadMgr = mock(StreamLoadMgr.class);
        when(streamLoadMgr.getWarehouseLoadInfo()).thenReturn(Map.of(WH_ID, new WarehouseLoadStatusInfo(5L, 1500L)));

        GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
        when(mockGlobalState.getWarehouseMgr()).thenReturn(warehouseManager);
        when(mockGlobalState.getSlotManager()).thenReturn(slotManager);
        when(mockGlobalState.getLoadMgr()).thenReturn(loadMgr);
        when(mockGlobalState.getRoutineLoadMgr()).thenReturn(routineLoadMgr);
        when(mockGlobalState.getStreamLoadMgr()).thenReturn(streamLoadMgr);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return mockGlobalState;
            }
        };
        new MockUp<WarehouseMetricMgr>() {
            @Mock
            public Map<Long, Long> getUnfinishedQueries() {
                return Map.of(WH_ID, 7L);
            }

            @Mock
            public Map<Long, Long> getUnfinishedBackupJobs() {
                return Map.of(WH_ID, 1L);
            }

            @Mock
            public Map<Long, Long> getUnfinishedRestoreJobs() {
                return Map.of(WH_ID, 2L);
            }

            @Mock
            public Map<Long, Long> getLastFinishedJobTimestampMs() {
                return Map.of(WH_ID, 1200L);
            }
        };

        FrontendServiceImpl service = new FrontendServiceImpl(null);
        List<TGetWarehousesRequest> fullRequests = List.of(
                new TGetWarehousesRequest(),
                new TGetWarehousesRequest().setCngroup_loads_only(false));
        for (TGetWarehousesRequest req : fullRequests) {
            TGetWarehousesResponse response = service.getWarehouses(req);
            assertThat(response.getStatus().getStatus_code()).isEqualTo(TStatusCode.OK);
            assertThat(response.getWarehouse_infos()).hasSize(1);
            TWarehouseInfo tw = response.getWarehouse_infos().get(0);
            assertThat(tw.getId()).isEqualTo(WH_ID);
            assertThat(tw.getWarehouse()).isEqualTo(WH_NAME);
            assertThat(tw.getNum_unfinished_query_jobs()).isEqualTo(7L);
            assertThat(tw.getNum_unfinished_load_jobs()).isEqualTo(10L);
            assertThat(tw.getNum_unfinished_backup_jobs()).isEqualTo(1L);
            assertThat(tw.getNum_unfinished_restore_jobs()).isEqualTo(2L);
            assertThat(tw.getLast_finished_job_timestamp_ms()).isEqualTo(2000L);
            assertThat(tw.isSetCngroup_loads()).isTrue();
            assertThat(tw.getCngroup_loads()).isEqualTo(expectedLoads);
        }

        // Null request also falls back to full metrics + cngroup_loads.
        TGetWarehousesResponse nullReqResponse = service.getWarehouses(null);
        assertThat(nullReqResponse.getWarehouse_infos()).hasSize(1);
        assertThat(nullReqResponse.getWarehouse_infos().get(0).getNum_unfinished_load_jobs()).isEqualTo(10L);
        assertThat(nullReqResponse.getWarehouse_infos().get(0).getCngroup_loads()).isEqualTo(expectedLoads);
    }

    @Test
    public void testWarehouseInfosBuilderHandlesNullSlotManager() {
        Warehouse wh = new DefaultWarehouse(WH_ID, WH_NAME);

        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.getAllWarehouses()).thenReturn(Collections.singletonList(wh));

        GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
        when(mockGlobalState.getWarehouseMgr()).thenReturn(warehouseManager);
        when(mockGlobalState.getSlotManager()).thenReturn(null);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return mockGlobalState;
            }
        };

        Map<Long, WarehouseInfo> result = WarehouseInfosBuilder.makeBuilderForCNGroupLoadsOnly().build();
        assertThat(result).containsKey(WH_ID);
        assertThat(result.get(WH_ID).getWarehouse()).isEqualTo(WH_NAME);
        assertThat(result.get(WH_ID).toThrift().isSetCngroup_loads()).isFalse();
    }

    private void mockSystemInfoDropDeps(RecordingWarehouse wh) {
        WarehouseManager warehouseManager = mock(WarehouseManager.class);
        when(warehouseManager.getWarehouseAllowNull(WH_ID)).thenReturn(wh);
        when(warehouseManager.getWarehouseAllowNull(WH_NAME)).thenReturn(wh);

        LocalMetastore localMetastore = mock(LocalMetastore.class);
        when(localMetastore.getDbIds()).thenReturn(Collections.emptyList());

        TabletInvertedIndex invertedIndex = mock(TabletInvertedIndex.class);
        when(invertedIndex.getTabletIdsByBackendId(anyLong()))
                .thenReturn(Collections.emptyList());

        EditLog editLog = mock(EditLog.class);
        doAnswer(inv -> {
            DropComputeNodeLog log = inv.getArgument(0);
            WALApplier applier = inv.getArgument(1);
            applier.apply(log);
            return null;
        }).when(editLog).logDropComputeNode(any(), any());
        doAnswer(inv -> {
            DropBackendInfo info = inv.getArgument(0);
            WALApplier applier = inv.getArgument(1);
            applier.apply(info);
            return null;
        }).when(editLog).logDropBackend(any(), any());

        GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
        when(mockGlobalState.getWarehouseMgr()).thenReturn(warehouseManager);
        when(mockGlobalState.getLocalMetastore()).thenReturn(localMetastore);
        when(mockGlobalState.getTabletInvertedIndex()).thenReturn(invertedIndex);
        when(mockGlobalState.getEditLog()).thenReturn(editLog);

        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return mockGlobalState;
            }
        };
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return false;
            }
        };
        new MockUp<MetricRepo>() {
            @Mock
            public void generateBackendsTabletMetrics() {
            }
        };
    }

    @Test
    public void testDropComputeNodeValidatesCNGroupUnconditionally() throws Exception {
        RecordingWarehouse wh = new RecordingWarehouse(WH_ID, WH_NAME);
        mockSystemInfoDropDeps(wh);

        SystemInfoService service = new SystemInfoService();

        // (a) warehouse given, cnGroupName empty
        ComputeNode cn1 = new ComputeNode(101L, "cn-host-1", 9050);
        cn1.setWarehouseId(WH_ID);
        service.addComputeNode(cn1);
        service.dropComputeNode("cn-host-1", 9050, WH_NAME, "");
        assertThat(service.getComputeNodeWithHeartbeatPort("cn-host-1", 9050)).isNull();

        // (b) both warehouse and cnGroupName null
        ComputeNode cn2 = new ComputeNode(102L, "cn-host-2", 9050);
        cn2.setWarehouseId(WH_ID);
        service.addComputeNode(cn2);
        service.dropComputeNode("cn-host-2", 9050, null, null);
        assertThat(service.getComputeNodeWithHeartbeatPort("cn-host-2", 9050)).isNull();

        // (c) both warehouse and cnGroupName empty
        ComputeNode cn3 = new ComputeNode(103L, "cn-host-3", 9050);
        cn3.setWarehouseId(WH_ID);
        service.addComputeNode(cn3);
        service.dropComputeNode("cn-host-3", 9050, "", "");
        assertThat(service.getComputeNodeWithHeartbeatPort("cn-host-3", 9050)).isNull();

        assertThat(wh.validatedNodes).containsExactly(cn1, cn2, cn3);
        assertThat(wh.validatedCNGroupNames).containsExactly("", "", "");

        // (d) drain gate rejection blocks drop even without warehouse/cngroup clauses
        wh.setRejectMessage("cngroup is still active");
        ComputeNode cn4 = new ComputeNode(104L, "cn-host-4", 9050);
        cn4.setWarehouseId(WH_ID);
        service.addComputeNode(cn4);
        assertThatThrownBy(() -> service.dropComputeNode("cn-host-4", 9050, null, null))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("cngroup is still active");
        assertThat(service.getComputeNodeWithHeartbeatPort("cn-host-4", 9050)).isSameAs(cn4);
    }

    @Test
    public void testDropBackendDrainGateRespectsForceAndExplicitCNGroup() throws Exception {
        RecordingWarehouse wh = new RecordingWarehouse(WH_ID, WH_NAME);
        mockSystemInfoDropDeps(wh);

        SystemInfoService service = new SystemInfoService();

        // Non-force drop without warehouse or cngroup must invoke validateRemoveNodeFromCNGroup(be, "").
        Backend be1 = new Backend(201L, "be-host-1", 9050);
        be1.setWarehouseId(WH_ID);
        service.addBackend(be1);
        service.dropBackend("be-host-1", 9050, null, null, true);
        assertThat(service.getBackendWithHeartbeatPort("be-host-1", 9050)).isNull();

        // Non-force drop with warehouse and empty cngroup must invoke validateRemoveNodeFromCNGroup(be, "").
        Backend be2 = new Backend(202L, "be-host-2", 9050);
        be2.setWarehouseId(WH_ID);
        service.addBackend(be2);
        service.dropBackend("be-host-2", 9050, WH_NAME, "", true);
        assertThat(service.getBackendWithHeartbeatPort("be-host-2", 9050)).isNull();

        // Force drop with explicit cngroup still validates the explicit cngroup.
        Backend be3 = new Backend(203L, "be-host-3", 9050);
        be3.setWarehouseId(WH_ID);
        service.addBackend(be3);
        service.dropBackend("be-host-3", 9050, WH_NAME, "cg_burst_1", false);
        assertThat(service.getBackendWithHeartbeatPort("be-host-3", 9050)).isNull();

        assertThat(wh.validatedNodes).containsExactly(be1, be2, be3);
        assertThat(wh.validatedCNGroupNames).containsExactly("", "", "cg_burst_1");

        // Force drop without cngroup skips validateRemoveNodeFromCNGroup even if drain gate would reject.
        wh.setRejectMessage("drain gate must be skipped for FORCE without CNGROUP");
        Backend be4 = new Backend(204L, "be-host-4", 9050);
        be4.setWarehouseId(WH_ID);
        service.addBackend(be4);
        service.dropBackend("be-host-4", 9050, null, null, false);
        assertThat(service.getBackendWithHeartbeatPort("be-host-4", 9050)).isNull();

        Backend be5 = new Backend(205L, "be-host-5", 9050);
        be5.setWarehouseId(WH_ID);
        service.addBackend(be5);
        service.dropBackend("be-host-5", 9050, WH_NAME, "", false);
        assertThat(service.getBackendWithHeartbeatPort("be-host-5", 9050)).isNull();

        // No additional validation calls happened for be4 / be5.
        assertThat(wh.validatedNodes).containsExactly(be1, be2, be3);

        // Non-force drop with rejection propagates DdlException and keeps backend registered.
        Backend be6 = new Backend(206L, "be-host-6", 9050);
        be6.setWarehouseId(WH_ID);
        service.addBackend(be6);
        assertThatThrownBy(() -> service.dropBackend("be-host-6", 9050, null, null, true))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("drain gate");
        assertThat(service.getBackendWithHeartbeatPort("be-host-6", 9050)).isSameAs(be6);
    }
}
