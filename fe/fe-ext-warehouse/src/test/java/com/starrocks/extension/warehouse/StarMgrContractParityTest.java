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

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.staros.client.StarClient;
import com.staros.exception.AlreadyExistsStarException;
import com.staros.exception.NotExistStarException;
import com.staros.journal.Journal;
import com.staros.journal.JournalApplier;
import com.staros.journal.JournalSystem;
import com.staros.manager.StarManager;
import com.staros.proto.CreateShardInfo;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.HDFSFileStoreInfo;
import com.staros.proto.ReplicaInfo;
import com.staros.proto.ReplicationType;
import com.staros.proto.ShardInfo;
import com.staros.proto.WarmupLevel;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerGroupSpec;
import com.staros.proto.WorkerInfo;
import com.staros.proto.WorkerState;
import com.staros.starlet.StarletAgentFactory;
import com.staros.util.IdGenerator;
import com.staros.worker.DummyResourceManager;
import com.staros.worker.WorkerManager;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contract parity gate against the embedded {@code starmanager} and {@code starclient} JARs.
 *
 * <p>Designed to fail fast during unit tests whenever an upstream StarMgr/StarClient upgrade
 * changes ABI signatures, supported {@code default_worker_group_spec.json} sizes, or core
 * {@link WorkerManager} runtime semantics relied upon by multi-warehouse lifecycle and
 * recycled-IP self-healing.
 */
public class StarMgrContractParityTest {

    @Test
    public void testStarClientAndStarManagerAbiParity() throws Exception {
        // StarClient methods invoked by StarOSAgent for multi-warehouse operations
        assertPublicMethod(StarClient.class, "createWorkerGroup", WorkerGroupDetailInfo.class,
                String.class, String.class, WorkerGroupSpec.class, Map.class, Map.class,
                int.class, ReplicationType.class, WarmupLevel.class, int.class);
        assertPublicMethod(StarClient.class, "listWorkerGroup", List.class,
                String.class, List.class, boolean.class);
        assertPublicMethod(StarClient.class, "updateWorkerGroup", WorkerGroupDetailInfo.class,
                String.class, long.class, Map.class, Map.class,
                int.class, ReplicationType.class, WarmupLevel.class);
        assertPublicMethod(StarClient.class, "deleteWorkerGroup", void.class,
                String.class, long.class);
        assertPublicMethod(StarClient.class, "addWorker", long.class,
                String.class, String.class, long.class);
        assertPublicMethod(StarClient.class, "removeWorker", void.class,
                String.class, long.class, long.class);
        assertPublicMethod(StarClient.class, "getWorkerInfo", WorkerInfo.class,
                String.class, String.class);

        // StarManager server-side equivalents backing StarClient RPCs
        assertPublicMethod(StarManager.class, "createWorkerGroup", long.class,
                String.class, String.class, WorkerGroupSpec.class, Map.class, Map.class,
                int.class, ReplicationType.class, WarmupLevel.class, int.class);
        assertPublicMethod(StarManager.class, "listWorkerGroups", List.class,
                String.class, List.class, Map.class, boolean.class);
        assertPublicMethod(StarManager.class, "updateWorkerGroup", void.class,
                String.class, long.class, WorkerGroupSpec.class, Map.class, Map.class,
                int.class, ReplicationType.class, WarmupLevel.class, OptionalInt.class);
        assertPublicMethod(StarManager.class, "deleteWorkerGroup", void.class,
                String.class, long.class);
        assertPublicMethod(StarManager.class, "addWorker", long.class,
                String.class, long.class, String.class);
        assertPublicMethod(StarManager.class, "removeWorker", void.class,
                String.class, long.class, long.class);
    }

    @Test
    public void testDefaultWorkerGroupSpecJsonMatchesValidSizes() throws Exception {
        InputStream stream = WorkerManager.class.getClassLoader()
                .getResourceAsStream("default_worker_group_spec.json");
        assertThat(stream)
                .as("starmanager JAR must contain default_worker_group_spec.json")
                .isNotNull();

        JsonObject root;
        try (InputStream in = stream;
                InputStreamReader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
            JsonElement parsed = JsonParser.parseReader(reader);
            assertThat(parsed.isJsonObject()).isTrue();
            root = parsed.getAsJsonObject();
        }

        Set<String> starMgrSizes = root.keySet();
        // Every size allowed by WarehousePropertyValidator must exist in StarMgr's bundled spec JSON
        // and be accepted by DummyResourceManager.isValidSpec().
        assertThat(starMgrSizes).containsAll(WarehousePropertyValidator.VALID_SIZES);
        assertThat(starMgrSizes).doesNotContain("x0");

        DummyResourceManager resourceManager = new DummyResourceManager();
        for (String size : WarehousePropertyValidator.VALID_SIZES) {
            WorkerGroupSpec spec = WorkerGroupSpec.newBuilder().setSize(size).build();
            assertThat(resourceManager.isValidSpec(spec))
                    .as("DummyResourceManager should accept size %s", size)
                    .isTrue();
        }
    }

    @Test
    public void testWorkerManagerLiveBehavioralContract() throws Exception {
        InMemoryJournalSystem journalSystem = new InMemoryJournalSystem();
        IdGenerator idGenerator = new IdGenerator(journalSystem);
        WorkerManager workerManager = new WorkerManager(journalSystem, idGenerator);

        String serviceId = "starrocks-contract-svc";
        workerManager.bootstrapService(serviceId);

        WorkerGroupSpec spec = WorkerGroupSpec.newBuilder().setSize("x1").build();
        long wgA = workerManager.createWorkerGroup(
                serviceId, "wh_a", spec, Collections.emptyMap(), Collections.emptyMap(),
                1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);
        long wgB = workerManager.createWorkerGroup(
                serviceId, "wh_b", spec, Collections.emptyMap(), Collections.emptyMap(),
                1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);
        assertThat(wgA).isGreaterThan(0L);
        assertThat(wgB).isGreaterThan(0L).isNotEqualTo(wgA);

        // 1. Listing all groups returns both created worker groups.
        List<WorkerGroupDetailInfo> allGroups = workerManager.listWorkerGroups(
                serviceId, Collections.emptyMap(), false);
        assertThat(allGroups)
                .extracting(WorkerGroupDetailInfo::getGroupId)
                .containsExactlyInAnyOrder(wgA, wgB);

        // 2. Global ip:port uniqueness across worker groups (drives recycled-IP self-healing).
        String recycledIpPort = "10.10.0.42:9070";
        long oldWorkerId = workerManager.addWorker(serviceId, wgA, recycledIpPort);
        assertThat(oldWorkerId).isGreaterThan(0L);
        assertThatThrownBy(() -> workerManager.addWorker(serviceId, wgB, recycledIpPort))
                .isInstanceOf(AlreadyExistsStarException.class);

        // 3. Removing misplaced worker by ID from wgA allows clean registration into wgB.
        // Note: WorkerManager.removeWorker takes (serviceId, groupId, workerId), whereas StarClient takes (serviceId, workerId, groupId).
        workerManager.removeWorker(serviceId, wgA, oldWorkerId);
        long newWorkerId = workerManager.addWorker(serviceId, wgB, recycledIpPort);
        assertThat(newWorkerId).isGreaterThan(oldWorkerId);

        List<WorkerGroupDetailInfo> wgBDetails = workerManager.listWorkerGroupsById(
                serviceId, List.of(wgB), true);
        assertThat(wgBDetails).hasSize(1);
        assertThat(wgBDetails.get(0).getWorkersInfoList())
                .extracting(WorkerInfo::getIpPort)
                .containsExactly(recycledIpPort);

        // 4. Updating replica_num preserves worker membership and updates group replication count.
        workerManager.updateWorkerGroup(serviceId, wgB, null, null, null,
                2, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, OptionalInt.empty());
        List<WorkerGroupDetailInfo> updatedB = workerManager.listWorkerGroupsById(
                serviceId, List.of(wgB), true);
        assertThat(updatedB.get(0).getReplicaNumber()).isEqualTo(2);
        assertThat(updatedB.get(0).getWorkersInfoList())
                .extracting(WorkerInfo::getIpPort)
                .containsExactly(recycledIpPort);

        // 5. Deleting a worker group succeeds even while workers are attached and rejects double delete.
        workerManager.deleteWorkerGroup(serviceId, wgB);
        assertThat(workerManager.listWorkerGroups(serviceId, Collections.emptyMap(), false))
                .extracting(WorkerGroupDetailInfo::getGroupId)
                .containsExactly(wgA);
        assertThatThrownBy(() -> workerManager.deleteWorkerGroup(serviceId, wgB))
                .isInstanceOf(NotExistStarException.class);
    }

    @Test
    public void testMultiWorkerGroupShardPlacementIsolationAndScaleToZero() throws Exception {
        StarletAgentFactory.AgentType prevAgentType = StarletAgentFactory.AGENT_TYPE;
        StarletAgentFactory.AGENT_TYPE = StarletAgentFactory.AgentType.MOCK_STARLET_AGENT;
        StarManager starManager = null;
        try {
            starManager = new StarManager(new InMemoryJournalSystem());
            starManager.becomeLeader();
            starManager.registerService("starrocks", Collections.emptyList());
            String serviceId = starManager.bootstrapService("starrocks", "multi-wg-isolation-svc");

            FileStoreInfo fsInfo = addDefaultHdfsFileStore(starManager, serviceId, "hdfs://localhost:9000/isolation");
            WorkerGroupSpec spec = WorkerGroupSpec.newBuilder().setSize("x1").build();
            long wgBase = starManager.createWorkerGroup(
                    serviceId, "cg_base", spec, Collections.emptyMap(), Collections.emptyMap(),
                    1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);
            long wgBurst = starManager.createWorkerGroup(
                    serviceId, "cg_burst_1", spec, Collections.emptyMap(), Collections.emptyMap(),
                    1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);

            addOnlineWorker(starManager, serviceId, wgBase, "10.0.0.1:9070");
            addOnlineWorker(starManager, serviceId, wgBase, "10.0.0.2:9070");

            int numShards = 120;
            List<Long> shardIds = createShardsOnGroup(
                    starManager, serviceId, fsInfo, "hdfs://localhost:9000/isolation/t1", wgBase, numShards, 1_000_000L);

            // S1: base placement stays strictly on base group workers.
            List<ShardInfo> baseBefore = starManager.getShardInfo(serviceId, shardIds, wgBase);
            assertThat(baseBefore).hasSize(numShards);
            assertThat(countTotalReplicas(baseBefore)).isEqualTo(numShards);
            assertThat(collectWorkerIpPorts(baseBefore))
                    .containsExactlyInAnyOrder("10.0.0.1:9070", "10.0.0.2:9070");
            Map<Long, Set<String>> basePlacementSnapshot = snapshotPlacementByShard(baseBefore);

            // S2: getShardInfo for a 0-worker group returns shards with 0 replicas and does NOT throw.
            List<ShardInfo> burstEmpty = starManager.getShardInfo(serviceId, shardIds, wgBurst);
            assertThat(burstEmpty).hasSize(numShards);
            assertThat(countTotalReplicas(burstEmpty)).isEqualTo(0);
            assertThat(collectWorkerIpPorts(burstEmpty)).isEmpty();

            // S4: scaling up burst group never disturbs base group placement or leaks burst workers into base.
            long[] burstWorkerIds = new long[] {
                    addOnlineWorker(starManager, serviceId, wgBurst, "10.0.1.1:9070"),
                    addOnlineWorker(starManager, serviceId, wgBurst, "10.0.1.2:9070"),
                    addOnlineWorker(starManager, serviceId, wgBurst, "10.0.1.3:9070"),
                    addOnlineWorker(starManager, serviceId, wgBurst, "10.0.1.4:9070")
            };
            List<ShardInfo> burstScaledUp = starManager.getShardInfo(serviceId, shardIds, wgBurst);
            assertThat(burstScaledUp).hasSize(numShards);
            assertThat(countTotalReplicas(burstScaledUp)).isEqualTo(numShards);
            assertThat(collectWorkerIpPorts(burstScaledUp))
                    .containsExactlyInAnyOrder("10.0.1.1:9070", "10.0.1.2:9070", "10.0.1.3:9070", "10.0.1.4:9070");

            List<ShardInfo> baseAfterScaleUp = starManager.getShardInfo(serviceId, shardIds, wgBase);
            assertThat(countTotalReplicas(baseAfterScaleUp)).isEqualTo(numShards);
            assertThat(snapshotPlacementByShard(baseAfterScaleUp)).isEqualTo(basePlacementSnapshot);
            assertThat(collectWorkerIpPorts(baseAfterScaleUp))
                    .containsExactlyInAnyOrder("10.0.0.1:9070", "10.0.0.2:9070");

            // S5: removing all burst workers drops burst replicas to 0 without throwing; base remains untouched.
            for (long burstWorkerId : burstWorkerIds) {
                starManager.removeWorker(serviceId, wgBurst, burstWorkerId);
            }
            List<ShardInfo> burstScaledDown = starManager.getShardInfo(serviceId, shardIds, wgBurst);
            assertThat(burstScaledDown).hasSize(numShards);
            assertThat(countTotalReplicas(burstScaledDown)).isEqualTo(0);
            assertThat(collectWorkerIpPorts(burstScaledDown)).isEmpty();

            List<ShardInfo> baseAfterScaleDown = starManager.getShardInfo(serviceId, shardIds, wgBase);
            assertThat(countTotalReplicas(baseAfterScaleDown)).isEqualTo(numShards);
            assertThat(snapshotPlacementByShard(baseAfterScaleDown)).isEqualTo(basePlacementSnapshot);

            // S6 (pod IP churn): scaling burst back up in one batch with new IPs spreads across all 4 new workers
            // and leaves base placement completely untouched.
            addOnlineWorker(starManager, serviceId, wgBurst, "10.0.2.1:9070");
            addOnlineWorker(starManager, serviceId, wgBurst, "10.0.2.2:9070");
            addOnlineWorker(starManager, serviceId, wgBurst, "10.0.2.3:9070");
            addOnlineWorker(starManager, serviceId, wgBurst, "10.0.2.4:9070");
            List<ShardInfo> burstRescaled = starManager.getShardInfo(serviceId, shardIds, wgBurst);
            assertThat(countTotalReplicas(burstRescaled)).isEqualTo(numShards);
            assertThat(collectWorkerIpPorts(burstRescaled))
                    .containsExactlyInAnyOrder("10.0.2.1:9070", "10.0.2.2:9070", "10.0.2.3:9070", "10.0.2.4:9070");

            List<ShardInfo> baseAfterRescale = starManager.getShardInfo(serviceId, shardIds, wgBase);
            assertThat(snapshotPlacementByShard(baseAfterRescale)).isEqualTo(basePlacementSnapshot);
        } finally {
            try {
                if (starManager != null) {
                    starManager.stopBackgroundThreads();
                }
            } finally {
                StarletAgentFactory.AGENT_TYPE = prevAgentType;
            }
        }
    }

    @Test
    public void testMultiWorkerGroupLazyStickyVsBatchRegistrationSpread() throws Exception {
        StarletAgentFactory.AgentType prevAgentType = StarletAgentFactory.AGENT_TYPE;
        StarletAgentFactory.AGENT_TYPE = StarletAgentFactory.AgentType.MOCK_STARLET_AGENT;
        StarManager starManager = null;
        try {
            starManager = new StarManager(new InMemoryJournalSystem());
            starManager.becomeLeader();
            starManager.registerService("starrocks", Collections.emptyList());
            String serviceId = starManager.bootstrapService("starrocks", "multi-wg-placement-svc");

            FileStoreInfo fsInfo = addDefaultHdfsFileStore(starManager, serviceId, "hdfs://localhost:9000/placement");
            WorkerGroupSpec spec = WorkerGroupSpec.newBuilder().setSize("x1").build();
            long wgBase = starManager.createWorkerGroup(
                    serviceId, "cg_base", spec, Collections.emptyMap(), Collections.emptyMap(),
                    1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);
            long wgStaggered = starManager.createWorkerGroup(
                    serviceId, "cg_burst_staggered", spec, Collections.emptyMap(), Collections.emptyMap(),
                    1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);
            long wgBatch = starManager.createWorkerGroup(
                    serviceId, "cg_burst_batch", spec, Collections.emptyMap(), Collections.emptyMap(),
                    1, ReplicationType.NO_SET, WarmupLevel.WARMUP_NOTHING, 0);

            addOnlineWorker(starManager, serviceId, wgBase, "10.1.0.1:9070");
            addOnlineWorker(starManager, serviceId, wgBase, "10.1.0.2:9070");

            int numShards = 120;
            List<Long> shardIds = createShardsOnGroup(
                    starManager, serviceId, fsInfo, "hdfs://localhost:9000/placement/t1", wgBase, numShards, 2_000_000L);

            // S3: staggered worker registration before first query triggers lazy-sticky single-worker placement.
            addOnlineWorker(starManager, serviceId, wgStaggered, "10.1.1.1:9070");
            List<ShardInfo> afterFirstWorker = starManager.getShardInfo(serviceId, shardIds, wgStaggered);
            assertThat(countTotalReplicas(afterFirstWorker)).isEqualTo(numShards);
            assertThat(collectWorkerIpPorts(afterFirstWorker)).containsExactly("10.1.1.1:9070");

            // Adding workers #2..#4 after initial lazy placement leaves all replicas sticky on worker #1.
            addOnlineWorker(starManager, serviceId, wgStaggered, "10.1.1.2:9070");
            addOnlineWorker(starManager, serviceId, wgStaggered, "10.1.1.3:9070");
            addOnlineWorker(starManager, serviceId, wgStaggered, "10.1.1.4:9070");
            List<ShardInfo> afterStaggeredRest = starManager.getShardInfo(serviceId, shardIds, wgStaggered);
            assertThat(countTotalReplicas(afterStaggeredRest)).isEqualTo(numShards);
            assertThat(collectWorkerIpPorts(afterStaggeredRest)).containsExactly("10.1.1.1:9070");

            // S6: registering all 4 workers BEFORE the first getShardInfo spreads replicas evenly across all 4.
            addOnlineWorker(starManager, serviceId, wgBatch, "10.1.2.1:9070");
            addOnlineWorker(starManager, serviceId, wgBatch, "10.1.2.2:9070");
            addOnlineWorker(starManager, serviceId, wgBatch, "10.1.2.3:9070");
            addOnlineWorker(starManager, serviceId, wgBatch, "10.1.2.4:9070");
            List<ShardInfo> batchPlacement = starManager.getShardInfo(serviceId, shardIds, wgBatch);
            assertThat(countTotalReplicas(batchPlacement)).isEqualTo(numShards);
            Map<String, Integer> countsByWorker = countReplicasByWorker(batchPlacement);
            assertThat(countsByWorker.keySet())
                    .containsExactlyInAnyOrder("10.1.2.1:9070", "10.1.2.2:9070", "10.1.2.3:9070", "10.1.2.4:9070");
            for (int count : countsByWorker.values()) {
                assertThat(count).isGreaterThan(0);
            }
        } finally {
            try {
                if (starManager != null) {
                    starManager.stopBackgroundThreads();
                }
            } finally {
                StarletAgentFactory.AGENT_TYPE = prevAgentType;
            }
        }
    }

    private static FileStoreInfo addDefaultHdfsFileStore(StarManager starManager, String serviceId, String url)
            throws Exception {
        FileStoreInfo fsInfo = FileStoreInfo.newBuilder()
                .setFsType(FileStoreType.HDFS)
                .setFsKey("fs1")
                .setFsName("fs1")
                .setEnabled(true)
                .setIsDefault(true)
                .setHdfsFsInfo(HDFSFileStoreInfo.newBuilder().setUrl(url))
                .build();
        starManager.addFileStore(serviceId, fsInfo);
        return fsInfo;
    }

    private static long addOnlineWorker(StarManager starManager, String serviceId, long workerGroupId, String ipPort)
            throws Exception {
        long workerId = starManager.addWorker(serviceId, workerGroupId, ipPort);
        starManager.getWorkerManager().getWorker(workerId).setState(WorkerState.ON);
        return workerId;
    }

    private static List<Long> createShardsOnGroup(StarManager starManager, String serviceId, FileStoreInfo fsInfo,
                                                  String fullPath, long workerGroupId, int numShards, long startShardId)
            throws Exception {
        FilePathInfo path = FilePathInfo.newBuilder()
                .setFsInfo(fsInfo)
                .setFullPath(fullPath)
                .build();
        List<CreateShardInfo> creates = new ArrayList<>(numShards);
        List<Long> shardIds = new ArrayList<>(numShards);
        for (int i = 0; i < numShards; i++) {
            long shardId = startShardId + i;
            shardIds.add(shardId);
            creates.add(CreateShardInfo.newBuilder()
                    .setShardId(shardId)
                    .setReplicaCount(1)
                    .setPathInfo(path)
                    .setScheduleToWorkerGroup(workerGroupId)
                    .build());
        }
        List<ShardInfo> created = starManager.createShard(serviceId, creates);
        assertThat(created).hasSize(numShards);
        return shardIds;
    }

    private static int countTotalReplicas(List<ShardInfo> shardInfos) {
        int total = 0;
        for (ShardInfo shardInfo : shardInfos) {
            total += shardInfo.getReplicaInfoCount();
        }
        return total;
    }

    private static Set<String> collectWorkerIpPorts(List<ShardInfo> shardInfos) {
        Set<String> workers = new HashSet<>();
        for (ShardInfo shardInfo : shardInfos) {
            for (ReplicaInfo replica : shardInfo.getReplicaInfoList()) {
                workers.add(replica.getWorkerInfo().getIpPort());
            }
        }
        return workers;
    }

    private static Map<String, Integer> countReplicasByWorker(List<ShardInfo> shardInfos) {
        Map<String, Integer> counts = new HashMap<>();
        for (ShardInfo shardInfo : shardInfos) {
            for (ReplicaInfo replica : shardInfo.getReplicaInfoList()) {
                String ipPort = replica.getWorkerInfo().getIpPort();
                counts.put(ipPort, counts.getOrDefault(ipPort, 0) + 1);
            }
        }
        return counts;
    }

    private static Map<Long, Set<String>> snapshotPlacementByShard(List<ShardInfo> shardInfos) {
        Map<Long, Set<String>> placement = new HashMap<>();
        for (ShardInfo shardInfo : shardInfos) {
            Set<String> workers = new HashSet<>();
            for (ReplicaInfo replica : shardInfo.getReplicaInfoList()) {
                workers.add(replica.getWorkerInfo().getIpPort());
            }
            placement.put(shardInfo.getShardId(), workers);
        }
        return placement;
    }

    private static void assertPublicMethod(Class<?> owner,
                                           String name,
                                           Class<?> expectedReturnType,
                                           Class<?>... paramTypes) throws Exception {
        Method method = owner.getMethod(name, paramTypes);
        assertThat(Modifier.isPublic(method.getModifiers()))
                .as("%s.%s must be public", owner.getSimpleName(), name)
                .isTrue();
        assertThat(method.getReturnType())
                .as("%s.%s return type", owner.getSimpleName(), name)
                .isEqualTo(expectedReturnType);
    }

    private static final class InMemoryJournalSystem implements JournalSystem {
        private long replayId = 0L;

        @Override
        public void write(Journal journal) {
            replayId++;
        }

        @Override
        public void write(Journal journal, JournalApplier applier) {
            replayId++;
            if (applier != null) {
                applier.apply(journal);
            }
        }

        @Override
        public Future<Boolean> writeAsync(Journal journal) {
            replayId++;
            return CompletableFuture.completedFuture(Boolean.TRUE);
        }

        @Override
        public void replayTo(long journalId) {
            this.replayId = Math.max(this.replayId, journalId);
        }

        @Override
        public void setReplayId(long journalId) {
            this.replayId = journalId;
        }

        @Override
        public long getReplayId() {
            return replayId;
        }

        @Override
        public void onBecomeLeader() {
        }

        @Override
        public void onBecomeFollower() {
        }
    }
}
