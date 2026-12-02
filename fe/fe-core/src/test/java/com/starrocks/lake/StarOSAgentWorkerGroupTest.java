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

package com.starrocks.lake;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.staros.client.StarClient;
import com.staros.client.StarClientException;
import com.staros.proto.StatusCode;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerInfo;
import com.starrocks.common.Config;
import com.starrocks.common.ConfigBase;
import com.starrocks.common.DdlException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import mockit.Expectations;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class StarOSAgentWorkerGroupTest {
    private StarOSAgent starosAgent;
    private StarClient client;

    @BeforeEach
    public void setUp() {
        starosAgent = new StarOSAgent();
        client = starosAgent.initForTest();
        Deencapsulation.setField(starosAgent, "serviceId", "1");
    }

    @AfterEach
    public void tearDown() {
        if (client != null) {
            client.stop();
        }
    }

    @Test
    public void testMultiWarehouseConfigFieldsParseCleanly() throws Exception {
        boolean savedEnable = Config.enable_multi_warehouse;
        String savedFallbackPolicy = Config.warehouse_background_fallback_policy;
        String savedCleanupMode = Config.warehouse_orphan_worker_group_cleanup_mode;
        long savedCleanDelay = Config.warehouse_orphan_worker_group_clean_delay_sec;
        long savedCacheTtl = Config.warehouse_compute_node_cache_ttl_ms;

        try {
            Assertions.assertFalse(Config.enable_multi_warehouse);
            Assertions.assertEquals("PREFER_CONFIGURED", Config.warehouse_background_fallback_policy);
            Assertions.assertEquals("LOG", Config.warehouse_orphan_worker_group_cleanup_mode);
            Assertions.assertEquals(300L, Config.warehouse_orphan_worker_group_clean_delay_sec);
            Assertions.assertEquals(1000L, Config.warehouse_compute_node_cache_ttl_ms);

            Field enableField = Config.class.getField("enable_multi_warehouse");
            Field fallbackField = Config.class.getField("warehouse_background_fallback_policy");
            Field cleanupModeField = Config.class.getField("warehouse_orphan_worker_group_cleanup_mode");
            Field cleanDelayField = Config.class.getField("warehouse_orphan_worker_group_clean_delay_sec");
            Field cacheTtlField = Config.class.getField("warehouse_compute_node_cache_ttl_ms");

            Assertions.assertFalse(enableField.getAnnotation(ConfigBase.ConfField.class).mutable());
            Assertions.assertTrue(fallbackField.getAnnotation(ConfigBase.ConfField.class).mutable());
            Assertions.assertTrue(cleanupModeField.getAnnotation(ConfigBase.ConfField.class).mutable());
            Assertions.assertTrue(cleanDelayField.getAnnotation(ConfigBase.ConfField.class).mutable());
            Assertions.assertTrue(cacheTtlField.getAnnotation(ConfigBase.ConfField.class).mutable());

            ConfigBase.setConfigField(enableField, "true");
            ConfigBase.setConfigField(fallbackField, "STRICT");
            ConfigBase.setConfigField(cleanupModeField, "DELETE");
            ConfigBase.setConfigField(cleanDelayField, "600");
            ConfigBase.setConfigField(cacheTtlField, "2500");

            Assertions.assertTrue(Config.enable_multi_warehouse);
            Assertions.assertEquals("STRICT", Config.warehouse_background_fallback_policy);
            Assertions.assertEquals("DELETE", Config.warehouse_orphan_worker_group_cleanup_mode);
            Assertions.assertEquals(600L, Config.warehouse_orphan_worker_group_clean_delay_sec);
            Assertions.assertEquals(2500L, Config.warehouse_compute_node_cache_ttl_ms);
        } finally {
            Config.enable_multi_warehouse = savedEnable;
            Config.warehouse_background_fallback_policy = savedFallbackPolicy;
            Config.warehouse_orphan_worker_group_cleanup_mode = savedCleanupMode;
            Config.warehouse_orphan_worker_group_clean_delay_sec = savedCleanDelay;
            Config.warehouse_compute_node_cache_ttl_ms = savedCacheTtl;
        }
    }

    @Test
    public void testListAllWorkerGroups() throws Exception {
        WorkerGroupDetailInfo wg0 = WorkerGroupDetailInfo.newBuilder().setGroupId(0L).build();
        WorkerGroupDetailInfo wg1 = WorkerGroupDetailInfo.newBuilder().setGroupId(101L).build();

        new Expectations(client) {
            {
                client.listWorkerGroup("1", Collections.emptyList(), false);
                times = 1;
                result = Lists.newArrayList(wg0, wg1);
            }
        };

        List<WorkerGroupDetailInfo> groups = starosAgent.listAllWorkerGroups();
        Assertions.assertEquals(2, groups.size());
        Assertions.assertEquals(0L, groups.get(0).getGroupId());
        Assertions.assertEquals(101L, groups.get(1).getGroupId());

        new Expectations(client) {
            {
                client.listWorkerGroup("1", Collections.emptyList(), false);
                times = 1;
                result = new StarClientException(StatusCode.INTERNAL, "list failed");
            }
        };

        Assertions.assertThrows(StarRocksException.class, () -> starosAgent.listAllWorkerGroups());
    }

    @Test
    public void testListWorkerGroupWorkers() throws Exception {
        long wgId = 101L;
        WorkerInfo w1 = WorkerInfo.newBuilder().setWorkerId(11L).setIpPort("10.0.1.5:9070").build();
        WorkerInfo w2 = WorkerInfo.newBuilder().setWorkerId(12L).setIpPort("10.0.1.6:9070").build();
        WorkerGroupDetailInfo detail = WorkerGroupDetailInfo.newBuilder()
                .setGroupId(wgId)
                .addWorkersInfo(w1)
                .addWorkersInfo(w2)
                .build();

        new Expectations(client) {
            {
                client.listWorkerGroup("1", Collections.singletonList(wgId), true);
                times = 1;
                result = Lists.newArrayList(detail);
            }
        };

        List<WorkerInfo> workers = starosAgent.listWorkerGroupWorkers(wgId);
        Assertions.assertEquals(2, workers.size());
        Assertions.assertEquals(11L, workers.get(0).getWorkerId());
        Assertions.assertEquals("10.0.1.5:9070", workers.get(0).getIpPort());
        Assertions.assertEquals(12L, workers.get(1).getWorkerId());
        Assertions.assertEquals("10.0.1.6:9070", workers.get(1).getIpPort());

        new Expectations(client) {
            {
                client.listWorkerGroup("1", Collections.singletonList(wgId), true);
                times = 1;
                result = new StarClientException(StatusCode.INTERNAL, "list workers failed");
            }
        };

        Assertions.assertThrows(StarRocksException.class, () -> starosAgent.listWorkerGroupWorkers(wgId));
    }

    @Test
    public void testRemoveWorkerByIdPreservesLiveIpMappingOnMismatch() throws Exception {
        long staleWorkerId = 100L;
        long liveWorkerId = 200L;
        long wg1 = 101L;
        String ipPort = "10.0.1.5:9070";

        Map<String, Long> workerToId = Maps.newHashMap();
        workerToId.put(ipPort, liveWorkerId);
        Map<Long, Long> workerToNode = Maps.newHashMap();
        workerToNode.put(staleWorkerId, 1001L);
        workerToNode.put(liveWorkerId, 1002L);
        Deencapsulation.setField(starosAgent, "workerToId", workerToId);
        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);

        new Expectations(client) {
            {
                client.removeWorker("1", staleWorkerId, wg1);
                times = 1;
                result = null;
            }
        };

        starosAgent.removeWorkerById(staleWorkerId, wg1, ipPort);
        Assertions.assertFalse(workerToNode.containsKey(staleWorkerId));
        Assertions.assertEquals(1002L, workerToNode.get(liveWorkerId));
        Assertions.assertEquals(liveWorkerId, workerToId.get(ipPort));
    }

    @Test
    public void testRemoveWorkerByIdRemovesMatchingMappingAndIgnoresNotExist() throws Exception {
        long staleWorkerId = 100L;
        long wg1 = 101L;
        String ipPort = "10.0.1.5:9070";

        Map<String, Long> workerToId = Maps.newHashMap();
        workerToId.put(ipPort, staleWorkerId);
        Map<Long, Long> workerToNode = Maps.newHashMap();
        workerToNode.put(staleWorkerId, 1001L);
        Deencapsulation.setField(starosAgent, "workerToId", workerToId);
        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);

        new Expectations(client) {
            {
                client.removeWorker("1", staleWorkerId, wg1);
                times = 1;
                result = new StarClientException(StatusCode.NOT_EXIST, "worker not exist");
            }
        };

        starosAgent.removeWorkerById(staleWorkerId, wg1, ipPort);
        Assertions.assertFalse(workerToNode.containsKey(staleWorkerId));
        Assertions.assertFalse(workerToId.containsKey(ipPort));
    }

    @Test
    public void testRemoveWorkerByIdThrowsDdlExceptionOnNonNotExistError() throws Exception {
        long staleWorkerId = 100L;
        long wg1 = 101L;
        String ipPort = "10.0.1.5:9070";

        Map<String, Long> workerToId = Maps.newHashMap();
        workerToId.put(ipPort, staleWorkerId);
        Map<Long, Long> workerToNode = Maps.newHashMap();
        workerToNode.put(staleWorkerId, 1001L);
        Deencapsulation.setField(starosAgent, "workerToId", workerToId);
        Deencapsulation.setField(starosAgent, "workerToNode", workerToNode);

        new Expectations(client) {
            {
                client.removeWorker("1", staleWorkerId, wg1);
                times = 1;
                result = new StarClientException(StatusCode.INTERNAL, "internal failure");
            }
        };

        Assertions.assertThrows(DdlException.class, () -> starosAgent.removeWorkerById(staleWorkerId, wg1, ipPort));
        Assertions.assertTrue(workerToNode.containsKey(staleWorkerId));
        Assertions.assertEquals(staleWorkerId, workerToId.get(ipPort));
    }
}
