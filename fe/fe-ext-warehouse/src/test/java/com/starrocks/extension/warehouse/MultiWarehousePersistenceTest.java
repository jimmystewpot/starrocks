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

import com.google.gson.JsonParser;
import com.google.gson.stream.JsonReader;
import com.starrocks.common.Config;
import com.starrocks.common.io.DataOutputBuffer;
import com.starrocks.common.io.Text;
import com.starrocks.common.io.Writable;
import com.starrocks.journal.JournalCursor;
import com.starrocks.journal.JournalEntity;
import com.starrocks.journal.JournalTask;
import com.starrocks.journal.JournalWriter;
import com.starrocks.journal.bdbje.BDBEnvironment;
import com.starrocks.journal.bdbje.BDBJEJournal;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.EditLogDeserializer;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.WarehouseInternalOpLog;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.metablock.SRMetaBlockHeader;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.warehouse.AlterWarehouseStmt;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.sql.ast.warehouse.ResumeWarehouseStmt;
import com.starrocks.sql.ast.warehouse.SuspendWarehouseStmt;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

public class MultiWarehousePersistenceTest {
    private boolean prevEnableMultiWarehouse;
    private int prevMaxReplica;

    private AtomicBoolean isCheckpointThread;
    private StarOSAgent starOSAgent;
    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;
    private GlobalStateMgr gsm;

    @BeforeAll
    public static void beforeAll() {
        MetricRepo.init();
        // Ensure ManagedWarehouse polymorphic subtype is registered on GsonUtils.GSON
        new MultiWarehouseGsonBuilderFactory().create();
    }

    @BeforeEach
    public void setUp() {
        prevEnableMultiWarehouse = Config.enable_multi_warehouse;
        prevMaxReplica = Config.lake_warehouse_max_compute_replica;
        Config.enable_multi_warehouse = true;
        Config.lake_warehouse_max_compute_replica = 8;

        isCheckpointThread = new AtomicBoolean(false);
        starOSAgent = Mockito.mock(StarOSAgent.class);
        gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
        gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenAnswer(inv -> isCheckpointThread.get());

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
        Config.enable_multi_warehouse = prevEnableMultiWarehouse;
        Config.lake_warehouse_max_compute_replica = prevMaxReplica;
    }

    @Test
    public void testBdbjeEditLogRoundTripAndFollowerReplay(@TempDir Path tempDir) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Path bdbDir = tempDir.resolve("bdb");
        Files.createDirectories(bdbDir);
        String hostPort = "127.0.0.1:" + port;

        TestableBDBEnvironment bdbEnv = new TestableBDBEnvironment(
                bdbDir.toFile(), "fe_test_node", hostPort, hostPort, true);
        bdbEnv.setupEnv(true);
        BDBJEJournal journal = new BDBJEJournal(bdbEnv);
        journal.open();
        BlockingQueue<JournalTask> journalQueue = new ArrayBlockingQueue<>(1024);
        JournalWriter writer = new JournalWriter(journal, journalQueue);
        writer.init(0L);
        writer.startDaemon();

        try {
            EditLog editLog = new EditLog(journalQueue);
            MultiWarehouseManager leaderMgr = new MultiWarehouseManager();
            leaderMgr.initDefaultWarehouse();

            AtomicLong nextId = new AtomicLong(1000L);
            AtomicLong nextWgId = new AtomicLong(8000L);
            Mockito.when(gsm.getEditLog()).thenReturn(editLog);
            Mockito.when(gsm.getWarehouseMgr()).thenReturn(leaderMgr);
            Mockito.when(gsm.getNextId()).thenAnswer(inv -> nextId.incrementAndGet());
            Mockito.when(starOSAgent.createWorkerGroup(Mockito.anyString(), Mockito.anyInt()))
                    .thenAnswer(inv -> nextWgId.incrementAndGet());

            // Leader executes CREATE, ALTER, SUSPEND, RESUME, DROP
            leaderMgr.createWarehouse(new CreateWarehouseStmt(
                    false, "wh_ha", Map.of("size", "x4", "replica_num", "2"), "HA test"));
            ManagedWarehouse created = (ManagedWarehouse) leaderMgr.getWarehouse("wh_ha");

            leaderMgr.alterWarehouse(new AlterWarehouseStmt(
                    "wh_ha", Map.of("replica_num", "3", "session.query_timeout", "90", "comment", "altered")));
            leaderMgr.suspendWarehouse(new SuspendWarehouseStmt("wh_ha"));
            leaderMgr.resumeWarehouse(new ResumeWarehouseStmt("wh_ha"));

            leaderMgr.createWarehouse(new CreateWarehouseStmt(false, "wh_temp", Map.of(), null));
            leaderMgr.dropWarehouse(new DropWarehouseStmt(false, "wh_temp"));

            long maxJournalId = journal.getMaxJournalId();
            assertThat(maxJournalId).isGreaterThanOrEqualTo(6L);

            // Inspect raw BDBJE serialized JSON for "clazz":"ManagedWarehouse" and replay onto follower
            MultiWarehouseManager followerMgr = new MultiWarehouseManager();
            followerMgr.initDefaultWarehouse();
            List<String> followerEvents = new ArrayList<>();
            followerMgr.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
                @Override
                public void onCreateWarehouse(Warehouse wh) {
                    followerEvents.add("create:" + wh.getName());
                }

                @Override
                public void onDropWarehouse(Warehouse wh) {
                    followerEvents.add("drop:" + wh.getName());
                }

                @Override
                public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
                }

                @Override
                public void onDropCNGroup(Warehouse wh, long workerGroupId) {
                }

                @Override
                public void onSuspendWarehouse(Warehouse wh) {
                    followerEvents.add("suspend:" + wh.getName());
                }

                @Override
                public void onResumeWarehouse(Warehouse wh) {
                    followerEvents.add("resume:" + wh.getName());
                }
            });

            GlobalStateMgr followerGsm = Mockito.mock(GlobalStateMgr.class);
            Mockito.when(followerGsm.getWarehouseMgr()).thenReturn(followerMgr);
            EditLog replayLog = new EditLog(null);

            int createCount = 0;
            int alterCount = 0;
            int dropCount = 0;
            JournalCursor cursor = journal.read(1L, maxJournalId);
            try {
                JournalEntity entity;
                while ((entity = cursor.next()) != null) {
                    short op = entity.opCode();
                    if (op == OperationType.OP_CREATE_WAREHOUSE) {
                        createCount++;
                        assertThat(entity.data()).isInstanceOf(ManagedWarehouse.class);
                        // Verify EditLog JSON wire payload carries "clazz":"ManagedWarehouse" and
                        // round-trips cleanly through EditLogDeserializer
                        String rawJson = GsonUtils.GSON.toJson(entity.data());
                        assertThat(JsonParser.parseString(rawJson).getAsJsonObject().get("clazz").getAsString())
                                .isEqualTo("ManagedWarehouse");
                        DataOutputBuffer buf = new DataOutputBuffer();
                        Text.writeString(buf, rawJson);
                        Writable deser = EditLogDeserializer.deserialize(op,
                                new DataInputStream(new ByteArrayInputStream(buf.getData(), 0, buf.getLength())));
                        assertThat(deser).isInstanceOf(ManagedWarehouse.class);
                    } else if (op == OperationType.OP_ALTER_WAREHOUSE) {
                        alterCount++;
                        assertThat(entity.data()).isInstanceOf(ManagedWarehouse.class);
                    } else if (op == OperationType.OP_DROP_WAREHOUSE) {
                        dropCount++;
                        assertThat(entity.data()).isInstanceOf(DropWarehouseLog.class);
                    }
                    replayLog.loadJournal(followerGsm, entity);
                }
            } finally {
                cursor.close();
            }

            assertThat(createCount).isEqualTo(2);
            assertThat(alterCount).isEqualTo(3);
            assertThat(dropCount).isEqualTo(1);
            assertThat(followerMgr.getWarehouse("wh_ha")).isEqualTo(leaderMgr.getWarehouse("wh_ha"));
            assertThat(followerMgr.warehouseExists("wh_temp")).isFalse();
            assertThat(((ManagedWarehouse) followerMgr.getWarehouse("wh_ha")).getId()).isEqualTo(created.getId());
            assertThat(followerEvents).containsExactly(
                    "create:wh_ha", "suspend:wh_ha", "resume:wh_ha", "create:wh_temp", "drop:wh_temp");
        } finally {
            writer.close(5000L);
            journal.close();
            bdbEnv.closeEnv();
        }
    }

    @Test
    public void testCheckpointSaveLoadRoundTripAndCleanRollback(@TempDir Path tempDir) throws Exception {
        MultiWarehouseManager sourceMgr = new MultiWarehouseManager();
        sourceMgr.initDefaultWarehouse();

        ManagedWarehouse whBi = ManagedWarehouse.create(
                101L, "wh_bi", "BI", 1001L, 5001L, Map.of("size", "x4", "replica_num", "2"), 1_700_000_000_000L);
        ManagedWarehouse whEtl = ManagedWarehouse.create(
                102L, "wh_etl", "ETL", 1002L, 5002L, Map.of("size", "x2", "replica_num", "1"), 1_700_000_001_000L)
                .withState(WarehouseState.SUSPENDED, 1_700_000_002_000L);
        sourceMgr.replayCreateWarehouse(whBi);
        sourceMgr.replayCreateWarehouse(whEtl);
        sourceMgr.recordWarehouseInfoForTable(9001L, WarehouseComputeResource.of(101L));
        sourceMgr.recordWarehouseInfoForTable(9002L, WarehouseComputeResource.of(102L));
        // Affinity pointing to nonexistent warehouse must be omitted on save
        sourceMgr.recordWarehouseInfoForTable(9003L, WarehouseComputeResource.of(9999L));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ImageWriter imageWriter = new ImageWriter(tempDir.toString(), 1L);
        imageWriter.setOutputStream(out);
        sourceMgr.save(imageWriter);
        imageWriter.getDataOutputStream().flush();

        // Check exact wire format: 1 header + 1 count + 2 warehouses + 1 affinity map
        byte[] imageBytes = out.toByteArray();
        assertThat(imageBytes.length).isGreaterThan(0);

        try (JsonReader jsonReader = new JsonReader(
                new InputStreamReader(new ByteArrayInputStream(imageBytes), StandardCharsets.UTF_8))) {
            SRMetaBlockReader reader = new SRMetaBlockReaderV2(jsonReader);
            SRMetaBlockHeader header = reader.getHeader();
            assertThat(header.getSrMetaBlockID()).isEqualTo(SRMetaBlockID.WAREHOUSE_MGR);
            assertThat(header.getNumJson()).isEqualTo(1 + 2 + 1);

            MultiWarehouseManager targetMgr = new MultiWarehouseManager();
            targetMgr.load(reader);
            reader.close();

            assertThat(targetMgr.warehouseExists(WarehouseManager.DEFAULT_WAREHOUSE_ID)).isTrue();
            assertThat(targetMgr.getWarehouse("wh_bi")).isEqualTo(whBi);
            assertThat(targetMgr.getWarehouse("wh_etl")).isEqualTo(whEtl);
            assertThat(targetMgr.getBackgroundWarehouse(9001L).getId()).isEqualTo(101L);
            assertThat(targetMgr.getBackgroundWarehouse(9002L).getId()).isEqualTo(102L);
            assertThat(targetMgr.getBackgroundWarehouse(9003L).getId())
                    .isEqualTo(WarehouseManager.DEFAULT_WAREHOUSE_ID);
        }

        // Clean rollback: drop all non-default warehouses and move/clear affinity -> save writes ZERO WAREHOUSE_MGR blocks
        sourceMgr.replayDropWarehouse(new DropWarehouseLog("wh_bi"));
        sourceMgr.replayDropWarehouse(new DropWarehouseLog("wh_etl"));
        sourceMgr.recordWarehouseInfoForTable(9003L, WarehouseManager.DEFAULT_RESOURCE);

        ByteArrayOutputStream rollbackOut = new ByteArrayOutputStream();
        ImageWriter rollbackWriter = new ImageWriter(tempDir.toString(), 2L);
        rollbackWriter.setOutputStream(rollbackOut);
        sourceMgr.save(rollbackWriter);
        rollbackWriter.getDataOutputStream().flush();
        assertThat(rollbackOut.toByteArray()).isEmpty();
    }

    @Test
    public void testCheckpointThreadIsolationAndApplierResilience(@TempDir Path tempDir) throws Exception {
        MultiWarehouseManager servingMgr = new MultiWarehouseManager();
        servingMgr.initDefaultWarehouse();

        // 1. Under isCheckpointThread() == true: load() and replay*() fire ZERO listeners and ZERO StarMgr calls
        isCheckpointThread.set(true);
        MultiWarehouseManager ckptMgr = new MultiWarehouseManager();
        ckptMgr.initDefaultWarehouse();

        List<String> ckptEvents = new ArrayList<>();
        ckptMgr.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
                ckptEvents.add("create");
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
                ckptEvents.add("drop");
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onSuspendWarehouse(Warehouse wh) {
                ckptEvents.add("suspend");
            }

            @Override
            public void onResumeWarehouse(Warehouse wh) {
                ckptEvents.add("resume");
            }
        });

        ManagedWarehouse wh1 = ManagedWarehouse.create(
                201L, "wh_ckpt", "", 2001L, 6001L, Map.of(), 1_700_000_000_000L);
        ckptMgr.replayCreateWarehouse(wh1);
        ckptMgr.replayAlterWarehouse(wh1.withState(WarehouseState.SUSPENDED, 1_700_000_001_000L));
        ckptMgr.replayAlterWarehouse(wh1.withState(WarehouseState.RUNNING, 1_700_000_002_000L));

        ByteArrayOutputStream ckptOut = new ByteArrayOutputStream();
        ImageWriter writer = new ImageWriter(tempDir.toString(), 3L);
        writer.setOutputStream(ckptOut);
        ckptMgr.save(writer);
        writer.getDataOutputStream().flush();

        MultiWarehouseManager loadedCkptMgr = new MultiWarehouseManager();
        loadedCkptMgr.getWarehouseListeners().addAll(ckptMgr.getWarehouseListeners());
        try (JsonReader jsonReader = new JsonReader(
                new InputStreamReader(new ByteArrayInputStream(ckptOut.toByteArray()), StandardCharsets.UTF_8))) {
            SRMetaBlockReader reader = new SRMetaBlockReaderV2(jsonReader);
            loadedCkptMgr.load(reader);
            reader.close();
        }
        ckptMgr.replayDropWarehouse(new DropWarehouseLog("wh_ckpt"));

        assertThat(ckptEvents).isEmpty();
        Mockito.verifyNoInteractions(starOSAgent);
        // Zero static mutable state: servingMgr remained isolated from ckptMgr/loadedCkptMgr
        assertThat(servingMgr.warehouseExists("wh_ckpt")).isFalse();

        // 2. Applier resilience on normal serving thread: throwing listener must NOT abort replay* or skip later listeners
        isCheckpointThread.set(false);
        List<String> survivorEvents = new ArrayList<>();
        servingMgr.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
                throw new RuntimeException("boom on create");
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
                throw new RuntimeException("boom on drop");
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onSuspendWarehouse(Warehouse wh) {
                throw new RuntimeException("boom on suspend");
            }

            @Override
            public void onResumeWarehouse(Warehouse wh) {
                throw new RuntimeException("boom on resume");
            }
        });
        servingMgr.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
                survivorEvents.add("create");
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
                survivorEvents.add("drop");
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onSuspendWarehouse(Warehouse wh) {
                survivorEvents.add("suspend");
            }

            @Override
            public void onResumeWarehouse(Warehouse wh) {
                survivorEvents.add("resume");
            }
        });

        ManagedWarehouse wh2 = ManagedWarehouse.create(
                202L, "wh_resilient", "", 2002L, 6002L, Map.of(), 1_700_000_000_000L);
        servingMgr.replayCreateWarehouse(wh2);
        ManagedWarehouse wh2Susp = wh2.withState(WarehouseState.SUSPENDED, 1_700_000_001_000L);
        servingMgr.replayAlterWarehouse(wh2Susp);
        servingMgr.replayAlterWarehouse(wh2Susp.withState(WarehouseState.RUNNING, 1_700_000_002_000L));
        servingMgr.replayInternalOpLog(new WarehouseInternalOpLog("wh_resilient", "{}"));
        servingMgr.replayDropWarehouse(new DropWarehouseLog("wh_resilient"));

        assertThat(survivorEvents).containsExactly("create", "suspend", "resume", "drop");
        assertThat(servingMgr.warehouseExists("wh_resilient")).isFalse();
    }

    private static class TestableBDBEnvironment extends BDBEnvironment {
        TestableBDBEnvironment(File envHome, String selfNodeName, String selfNodeHostPort,
                               String helperHostPort, boolean isElectable) {
            super(envHome, selfNodeName, selfNodeHostPort, helperHostPort, isElectable);
        }

        void setupEnv(boolean firstStartup) throws Exception {
            setup(firstStartup);
        }

        void closeEnv() {
            close();
        }
    }
}
