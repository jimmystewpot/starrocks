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
import com.staros.proto.ReplicationType;
import com.staros.proto.WarmupLevel;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerGroupSpec;
import com.staros.proto.WorkerInfo;
import com.staros.util.IdGenerator;
import com.staros.worker.DummyResourceManager;
import com.staros.worker.WorkerManager;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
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
