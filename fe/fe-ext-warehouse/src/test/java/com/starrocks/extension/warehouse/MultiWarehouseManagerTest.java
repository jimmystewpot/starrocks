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

import com.starrocks.catalog.CatalogRecycleBin;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.load.pipe.FilePipeSource;
import com.starrocks.load.pipe.Pipe;
import com.starrocks.load.pipe.PipeId;
import com.starrocks.load.pipe.PipeManager;
import com.starrocks.load.routineload.KafkaRoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadMgr;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.EditLogException;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.WALApplier;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.VariableMgr;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.scheduler.Constants;
import com.starrocks.scheduler.ExecuteOption;
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskManager;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.scheduler.persist.TaskRunStatus;
import com.starrocks.scheduler.persist.TaskSchedule;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.AddBackendClause;
import com.starrocks.sql.ast.HostPort;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.warehouse.AlterWarehouseStmt;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.sql.ast.warehouse.ResumeWarehouseStmt;
import com.starrocks.sql.ast.warehouse.SuspendWarehouseStmt;
import com.starrocks.sql.ast.warehouse.cngroup.AlterCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.CreateCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.DropCnGroupStmt;
import com.starrocks.sql.ast.warehouse.cngroup.EnableDisableCnGroupStmt;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TxnStateCallbackFactory;
import com.starrocks.type.IntegerType;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.CRAcquireStrategy;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class MultiWarehouseManagerTest {
    private boolean prevEnableQueryQueueV2;
    private int prevMaxReplica;
    private long prevCacheTtlMs;

    private MultiWarehouseManager manager;
    private GlobalStateMgr gsm;
    private EditLog editLog;
    private StarOSAgent starOSAgent;
    private SystemInfoService systemInfoService;
    private RoutineLoadMgr routineLoadMgr;
    private PipeManager pipeManager;
    private LocalMetastore localMetastore;
    private TaskManager taskManager;
    private LockManager lockManager;
    private AtomicLong nextId;
    private AtomicBoolean sharedDataMode;

    private MockedStatic<GlobalStateMgr> gsmStatic;
    private MockedStatic<RunMode> runModeStatic;

    @BeforeEach
    public void setUp() throws Exception {
        prevEnableQueryQueueV2 = Config.enable_query_queue_v2;
        prevMaxReplica = Config.lake_warehouse_max_compute_replica;
        prevCacheTtlMs = Config.warehouse_compute_node_cache_ttl_ms;

        Config.enable_query_queue_v2 = true;
        Config.lake_warehouse_max_compute_replica = 8;
        Config.warehouse_compute_node_cache_ttl_ms = 0L;

        manager = new MultiWarehouseManager();
        manager.initDefaultWarehouse();

        nextId = new AtomicLong(100L);
        sharedDataMode = new AtomicBoolean(true);

        editLog = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doNothing().when(editLog).logJsonObject(Mockito.anyShort(), Mockito.any());
        Mockito.doAnswer(inv -> {
            Object obj = inv.getArgument(1);
            WALApplier applier = inv.getArgument(2);
            if (applier != null) {
                applier.apply(obj);
            }
            return null;
        }).when(editLog).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any(WALApplier.class));

        starOSAgent = Mockito.mock(StarOSAgent.class);
        AtomicLong nextWgId = new AtomicLong(5000L);
        Mockito.when(starOSAgent.createWorkerGroup(Mockito.anyString(), Mockito.anyInt()))
                .thenAnswer(inv -> nextWgId.incrementAndGet());

        systemInfoService = new SystemInfoService();
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(systemInfoService);

        routineLoadMgr = new RoutineLoadMgr();
        pipeManager = new PipeManager();
        taskManager = new TaskManager();
        lockManager = new LockManager();

        GlobalTransactionMgr txnMgr = Mockito.mock(GlobalTransactionMgr.class);
        Mockito.when(txnMgr.getCallbackFactory()).thenReturn(new TxnStateCallbackFactory());

        gsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(gsm.getWarehouseMgr()).thenReturn(manager);
        Mockito.when(gsm.getEditLog()).thenReturn(editLog);
        Mockito.when(gsm.getStarOSAgent()).thenReturn(starOSAgent);
        Mockito.when(gsm.getNodeMgr()).thenReturn(nodeMgr);
        Mockito.when(gsm.getRoutineLoadMgr()).thenReturn(routineLoadMgr);
        Mockito.when(gsm.getPipeManager()).thenReturn(pipeManager);
        Mockito.when(gsm.getTaskManager()).thenReturn(taskManager);
        Mockito.when(gsm.getLockManager()).thenReturn(lockManager);
        Mockito.when(gsm.getGlobalTransactionMgr()).thenReturn(txnMgr);
        Mockito.when(gsm.getVariableMgr()).thenReturn(new VariableMgr());
        Mockito.when(gsm.getSlotManager()).thenReturn(Mockito.mock(BaseSlotManager.class));
        Mockito.when(gsm.getNextId()).thenAnswer(inv -> nextId.incrementAndGet());

        localMetastore = new LocalMetastore(gsm, new CatalogRecycleBin(), new ColocateTableIndex());
        Mockito.when(gsm.getLocalMetastore()).thenReturn(localMetastore);

        gsmStatic = Mockito.mockStatic(GlobalStateMgr.class);
        gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
        gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);

        runModeStatic = Mockito.mockStatic(RunMode.class);
        runModeStatic.when(RunMode::isSharedDataMode).thenAnswer(inv -> sharedDataMode.get());
        runModeStatic.when(RunMode::getCurrentRunMode)
                .thenAnswer(inv -> sharedDataMode.get() ? RunMode.SHARED_DATA : RunMode.SHARED_NOTHING);
    }

    @AfterEach
    public void tearDown() {
        taskManager.stop();
        if (runModeStatic != null) {
            runModeStatic.close();
        }
        if (gsmStatic != null) {
            gsmStatic.close();
        }
        Config.enable_query_queue_v2 = prevEnableQueryQueueV2;
        Config.lake_warehouse_max_compute_replica = prevMaxReplica;
        Config.warehouse_compute_node_cache_ttl_ms = prevCacheTtlMs;
    }

    @Test
    public void testCreateWarehouseLifecycleAndRollbackOnEditLogFailure() throws Exception {
        List<Warehouse> createdEvents = new ArrayList<>();
        manager.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
                createdEvents.add(wh);
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }
        });

        // 1. Shared-nothing mode must reject CREATE WAREHOUSE
        sharedDataMode.set(false);
        assertThatThrownBy(() -> manager.createWarehouse(
                new CreateWarehouseStmt(false, "wh_sn", Map.of(), null)))
                .isInstanceOf(DdlException.class)
                .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_NOT_SUPPORTED_STATEMENT_IN_SHARED_NOTHING_MODE));
        sharedDataMode.set(true);

        // 2. Normal create with explicit comment & properties (including "comment" ignored in prop map)
        CreateWarehouseStmt createBi = new CreateWarehouseStmt(
                false,
                "wh_bi",
                Map.of("size", "x4", "replica_num", "2", "session.query_timeout", "120", "comment", "ignored"),
                "BI cluster");
        manager.createWarehouse(createBi);

        Warehouse whBiBase = manager.getWarehouse("wh_bi");
        assertThat(whBiBase).isInstanceOf(ManagedWarehouse.class);
        ManagedWarehouse whBi = (ManagedWarehouse) whBiBase;
        assertThat(whBi.getName()).isEqualTo("wh_bi");
        assertThat(whBi.getComment()).isEqualTo("BI cluster");
        assertThat(whBi.getState()).isEqualTo(WarehouseState.RUNNING);
        assertThat(whBi.getProperties())
                .containsEntry("size", "x4")
                .containsEntry("replica_num", "2")
                .containsEntry("session.query_timeout", "120")
                .doesNotContainKey("comment");
        assertThat(whBi.getPrimaryWorkerGroupId()).isEqualTo(5001L);
        assertThat(createdEvents).containsExactly(whBi);
        Mockito.verify(starOSAgent).createWorkerGroup("x4", 2);

        // Comment via properties("comment"="...") when stmt.getComment() is null
        manager.createWarehouse(new CreateWarehouseStmt(
                false, "wh_prop_comment", Map.of("comment", "From properties"), null));
        assertThat(manager.getWarehouse("wh_prop_comment").getComment()).isEqualTo("From properties");

        // 3. IF NOT EXISTS succeeds idempotently without calling StarMgr again
        manager.createWarehouse(new CreateWarehouseStmt(true, "wh_bi", Map.of("size", "x8"), null));
        Mockito.verify(starOSAgent, Mockito.times(2)).createWorkerGroup(Mockito.anyString(), Mockito.anyInt());

        // 4. Duplicate without IF NOT EXISTS throws ERR_WAREHOUSE_EXISTS
        assertThatThrownBy(() -> manager.createWarehouse(
                new CreateWarehouseStmt(false, "wh_bi", Map.of(), null)))
                .isInstanceOf(DdlException.class)
                .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_WAREHOUSE_EXISTS));

        // 5. EditLogException triggers best-effort deleteWorkerGroup and leaves FE clean
        Mockito.doThrow(new EditLogException("bdbje write failed"))
                .when(editLog).logJsonObject(Mockito.eq(OperationType.OP_CREATE_WAREHOUSE),
                        Mockito.argThat(w -> w instanceof Warehouse wh && "wh_fail".equals(wh.getName())),
                        Mockito.any(WALApplier.class));
        assertThatThrownBy(() -> manager.createWarehouse(
                new CreateWarehouseStmt(false, "wh_fail", Map.of("size", "x2"), null)))
                .isInstanceOf(EditLogException.class);
        assertThat(manager.warehouseExists("wh_fail")).isFalse();
        Mockito.verify(starOSAgent).deleteWorkerGroup(5003L);
    }

    @Test
    public void testAlterSuspendResumeAndNamesAndComputeNodeIds() throws Exception {
        List<String> lifecycleEvents = new ArrayList<>();
        manager.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
                lifecycleEvents.add("create:" + wh.getName());
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
                lifecycleEvents.add("drop:" + wh.getName());
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onSuspendWarehouse(Warehouse wh) {
                lifecycleEvents.add("suspend:" + wh.getName());
            }

            @Override
            public void onResumeWarehouse(Warehouse wh) {
                lifecycleEvents.add("resume:" + wh.getName());
            }
        });

        manager.createWarehouse(new CreateWarehouseStmt(
                false, "wh_etl",
                Map.of("size", "x2", "replica_num", "1", "session.query_timeout", "60",
                        "query_queue_concurrency_limit", "4"),
                "initial"));
        ManagedWarehouse initial = (ManagedWarehouse) manager.getWarehouse("wh_etl");

        // Reject altering default_warehouse
        assertThatThrownBy(() -> manager.alterWarehouse(
                new AlterWarehouseStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME, Map.of("replica_num", "2"))))
                .isInstanceOf(DdlException.class);

        // Reject unknown / immutable property without calling StarMgr
        assertThatThrownBy(() -> manager.alterWarehouse(
                new AlterWarehouseStmt("wh_etl", Map.of("size", "x8"))))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> manager.alterWarehouse(
                new AlterWarehouseStmt("wh_etl", Map.of("unknown_key", "val"))))
                .isInstanceOf(DdlException.class);
        Mockito.verify(starOSAgent, Mockito.never()).updateWorkerGroup(Mockito.anyLong(), Mockito.anyInt());

        // Merge properties, unset with "", update replica_num (calls StarMgr), update comment
        manager.alterWarehouse(new AlterWarehouseStmt("wh_etl", Map.of(
                "replica_num", "3",
                "session.query_timeout", "",
                "query_queue_concurrency_limit", "",
                "session.exec_mem_limit", "4294967296",
                "comment", "updated comment")));
        Mockito.verify(starOSAgent).updateWorkerGroup(initial.getPrimaryWorkerGroupId(), 3);

        ManagedWarehouse altered = (ManagedWarehouse) manager.getWarehouse("wh_etl");
        assertThat(altered.getComment()).isEqualTo("updated comment");
        assertThat(altered.getProperties())
                .containsEntry("size", "x2")
                .containsEntry("replica_num", "3")
                .containsEntry("session.exec_mem_limit", "4294967296")
                .doesNotContainKey("session.query_timeout")
                .doesNotContainKey("query_queue_concurrency_limit")
                .doesNotContainKey("comment");

        // Suspend & idempotency
        manager.suspendWarehouse(new SuspendWarehouseStmt("wh_etl"));
        ManagedWarehouse suspended = (ManagedWarehouse) manager.getWarehouse("wh_etl");
        assertThat(suspended.getState()).isEqualTo(WarehouseState.SUSPENDED);
        assertThat(suspended.isAvailable()).isFalse();

        // Idempotent second suspend does not emit duplicate EditLog or event
        Mockito.clearInvocations(editLog);
        manager.suspendWarehouse(new SuspendWarehouseStmt("wh_etl"));
        Mockito.verify(editLog, Mockito.never()).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any());

        // getAllComputeNodeIds(long) must delegate and NEVER throw while SUSPENDED
        ComputeNode cn = new ComputeNode(2001L, "10.0.0.10", 9050);
        cn.setWarehouseId(suspended.getId());
        cn.setWorkerGroupId(suspended.getPrimaryWorkerGroupId());
        systemInfoService.addComputeNode(cn);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(suspended.getPrimaryWorkerGroupId()))
                .thenReturn(List.of(2001L));
        assertThat(manager.getAllComputeNodeIds(suspended.getId())).containsExactly(2001L);

        // Resume updates resumeTime and transitions back to RUNNING
        Thread.sleep(5L);
        manager.resumeWarehouse(new ResumeWarehouseStmt("wh_etl"));
        ManagedWarehouse resumed = (ManagedWarehouse) manager.getWarehouse("wh_etl");
        assertThat(resumed.getState()).isEqualTo(WarehouseState.RUNNING);
        assertThat(resumed.isAvailable()).isTrue();
        assertThat(resumed.getResumeTime()).isGreaterThan(initial.getResumeTime());

        // Idempotent second resume is a no-op
        Mockito.clearInvocations(editLog);
        manager.resumeWarehouse(new ResumeWarehouseStmt("wh_etl"));
        Mockito.verify(editLog, Mockito.never()).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any());

        // Reject suspend/resume on default_warehouse
        assertThatThrownBy(() -> manager.suspendWarehouse(
                new SuspendWarehouseStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME)))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> manager.resumeWarehouse(
                new ResumeWarehouseStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME)))
                .isInstanceOf(DdlException.class);

        // getAllWarehouseNames includes default + created
        assertThat(manager.getAllWarehouseNames())
                .containsExactlyInAnyOrder(WarehouseManager.DEFAULT_WAREHOUSE_NAME, "wh_etl");
        assertThat(lifecycleEvents).containsExactly("create:wh_etl", "suspend:wh_etl", "resume:wh_etl");
    }

    @Test
    public void testDropWarehouse5WayDependencyGateAndTerminalJobsAllowed() throws Exception {
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_drop", Map.of(), null));
        ManagedWarehouse whDrop = (ManagedWarehouse) manager.getWarehouse("wh_drop");
        long whId = whDrop.getId();

        // Reject dropping default_warehouse (with or without IF EXISTS)
        assertThatThrownBy(() -> manager.dropWarehouse(
                new DropWarehouseStmt(false, WarehouseManager.DEFAULT_WAREHOUSE_NAME)))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> manager.dropWarehouse(
                new DropWarehouseStmt(true, WarehouseManager.DEFAULT_WAREHOUSE_NAME)))
                .isInstanceOf(DdlException.class);

        // IF EXISTS succeeds for missing warehouse; without IF EXISTS throws ERR_UNKNOWN_WAREHOUSE
        manager.dropWarehouse(new DropWarehouseStmt(true, "wh_nonexistent"));
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_nonexistent")))
                .isInstanceOf(DdlException.class)
                .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                        .isEqualTo(ErrorCode.ERR_UNKNOWN_WAREHOUSE));

        // Gate 1a: ComputeNode attached blocks DROP
        ComputeNode cn = new ComputeNode(3001L, "10.0.1.1", 9050);
        cn.setWarehouseId(whId);
        systemInfoService.addComputeNode(cn);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("compute node");
        systemInfoService.dropComputeNode(cn);

        // Gate 1b: Backend attached blocks DROP
        Backend be = new Backend(3002L, "10.0.1.2", 9050);
        be.setWarehouseId(whId);
        systemInfoService.addBackend(be);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("backend");
        systemInfoService.dropBackend(be);

        // Gate 2: Non-terminal RoutineLoadJob blocks DROP; terminal STOPPED/CANCELLED allow DROP
        TestRoutineLoadJob rlJob = new TestRoutineLoadJob(4001L, "rl_job", 1L, 2L, whId,
                RoutineLoadJob.JobState.RUNNING);
        routineLoadMgr.replayCreateRoutineLoadJob(rlJob);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("routine load");

        rlJob.setJobState(RoutineLoadJob.JobState.PAUSED);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class);

        // Terminal RoutineLoad jobs (STOPPED and CANCELLED) must NOT block DROP
        rlJob.setJobState(RoutineLoadJob.JobState.STOPPED);
        TestRoutineLoadJob cancelledRlJob = new TestRoutineLoadJob(4002L, "rl_job_cancelled", 1L, 2L, whId,
                RoutineLoadJob.JobState.CANCELLED);
        routineLoadMgr.replayCreateRoutineLoadJob(cancelledRlJob);

        // Gate 3: Active Pipe referencing wh_drop (case-insensitive) blocks DROP; FINISHED allows DROP
        Pipe activePipe = new TestPipe(new PipeId(10L, 5001L), "pipe_active", "WH_DROP", Pipe.State.RUNNING);
        pipeManager.putPipe(activePipe);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("pipe");

        activePipe.setState(Pipe.State.SUSPEND);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class);

        activePipe.setState(Pipe.State.FINISHED);

        // Gate 4: MaterializedView in LocalMetastore blocks DROP, and checks Locker IS discipline
        Database db = new Database(10L, "test_db");
        localMetastore.unprotectCreateDb(db);
        MaterializedView mv = new MaterializedView(
                6001L, 10L, "mv1", List.of(new Column("k1", IntegerType.INT)),
                KeysType.DUP_KEYS, new SinglePartitionInfo(),
                new HashDistributionInfo(1, List.of(new Column("k1", IntegerType.INT))),
                null);
        mv.setWarehouseId(whId);
        db.registerTableUnlocked(mv);

        // Hold DB INTENTION_EXCLUSIVE (as ALTER TABLE on another table would): IS in DROP gate must NOT block on IX!
        Locker otherTableAlterLocker = new Locker();
        otherTableAlterLocker.lockTablesWithIntensiveDbLock(db.getId(), List.of(9999L), LockType.WRITE);
        try {
            Locker isLocker = new Locker();
            lockManager.lock(db.getId(), isLocker, LockType.INTENTION_SHARED, 100L);
            try {
                assertThat(lockManager.isOwner(db.getId(), isLocker, LockType.INTENTION_SHARED)).isTrue();
            } finally {
                lockManager.release(db.getId(), isLocker, LockType.INTENTION_SHARED);
            }
            // Confirm DROP gate finds the MV without deadlocking or failing under IX
            assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("materialized view");
        } finally {
            otherTableAlterLocker.unLockTablesWithIntensiveDbLock(db.getId(), List.of(9999L), LockType.WRITE);
        }
        // Detach MV from wh_drop
        mv.setWarehouseId(WarehouseManager.DEFAULT_WAREHOUSE_ID);

        // Gate 5: Non-terminal Task blocks DROP; terminal/finished MANUAL task allows DROP
        Task periodicalTask = new Task("task_periodical");
        periodicalTask.setType(Constants.TaskType.PERIODICAL);
        periodicalTask.setState(Constants.TaskState.ACTIVE);
        periodicalTask.setSchedule(new TaskSchedule(0L, 60L, TimeUnit.SECONDS));
        periodicalTask.setProperties(Map.of("warehouse", "wh_drop"));
        taskManager.createTask(periodicalTask);
        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("task");
        taskManager.dropTasks(List.of(periodicalTask.getId()));

        // MANUAL task with pending TaskRun blocks DROP; once TaskRun finishes (removed from scheduler), DROP succeeds
        Task manualTask = new Task("task_manual");
        manualTask.setType(Constants.TaskType.MANUAL);
        manualTask.setState(Constants.TaskState.UNKNOWN);
        manualTask.setProperties(Map.of("warehouse", "WH_DROP"));
        taskManager.createTask(manualTask);

        TaskRun pendingRun = new TaskRun();
        pendingRun.setTask(manualTask);
        pendingRun.setTaskId(manualTask.getId());
        pendingRun.setExecuteOption(new ExecuteOption(manualTask));
        TaskRunStatus status = pendingRun.initStatus("query-1", System.currentTimeMillis());
        status.setState(Constants.TaskRunState.PENDING);
        status.setProperties(Map.of("warehouse", "WH_DROP"));
        taskManager.getTaskRunScheduler().addPendingTaskRun(pendingRun);

        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("task");

        taskManager.getTaskRunScheduler().removePendingTaskRun(pendingRun, Constants.TaskRunState.SUCCESS);

        // Expired MANUAL task with an active TaskRun whose status.properties is null still blocks DROP via run.getTask()
        Task expiredManualTask = new Task("task_expired_manual");
        expiredManualTask.setType(Constants.TaskType.MANUAL);
        expiredManualTask.setState(Constants.TaskState.UNKNOWN);
        expiredManualTask.setExpireTime(1L);
        expiredManualTask.setProperties(Map.of("warehouse", "WH_DROP"));
        taskManager.createTask(expiredManualTask);

        TaskRun nullPropsRun = new TaskRun();
        nullPropsRun.setTask(expiredManualTask);
        nullPropsRun.setTaskId(expiredManualTask.getId());
        nullPropsRun.setExecuteOption(new ExecuteOption(expiredManualTask));
        TaskRunStatus nullPropsStatus = nullPropsRun.initStatus("query-2", System.currentTimeMillis());
        nullPropsStatus.setState(Constants.TaskRunState.PENDING);
        nullPropsStatus.setProperties(null);
        taskManager.getTaskRunScheduler().addPendingTaskRun(nullPropsRun);

        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("task");

        taskManager.getTaskRunScheduler().removePendingTaskRun(nullPropsRun, Constants.TaskRunState.SUCCESS);

        // All 5 gates clear (only terminal RL STOPPED/CANCELLED, FINISHED Pipe, and finished MANUAL Task remain) -> DROP succeeds
        manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop"));
        assertThat(manager.warehouseExists("wh_drop")).isFalse();
        assertThat(manager.getWarehouseAllowNull(whId)).isNull();
        assertThat(manager.getAllWarehouseNames()).containsExactly(WarehouseManager.DEFAULT_WAREHOUSE_NAME);
        Mockito.verify(starOSAgent).deleteWorkerGroup(whDrop.getPrimaryWorkerGroupId());
    }

    @Test
    public void testAlterReplicaRollbackNoOpSkipAlterNotificationAndActiveSlotDropGate() throws Exception {
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_alt", Map.of("replica_num", "1"), null));
        ManagedWarehouse initial = (ManagedWarehouse) manager.getWarehouse("wh_alt");
        long wgId = initial.getPrimaryWorkerGroupId();

        ExtendedWarehouseEventListener alterListener = Mockito.mock(ExtendedWarehouseEventListener.class);
        manager.getWarehouseListeners().add(alterListener);

        // 1. Altering replica_num to the same value skips StarMgr RPC while still notifying onAlterWarehouse.
        manager.alterWarehouse(new AlterWarehouseStmt("wh_alt", Map.of("replica_num", "1")));
        Mockito.verify(starOSAgent, Mockito.never()).updateWorkerGroup(Mockito.anyLong(), Mockito.anyInt());
        Mockito.verify(alterListener, Mockito.times(1)).onAlterWarehouse(Mockito.any(Warehouse.class));

        // 2. Altering replica_num 1 -> 2 when EditLog fails reverts StarMgr back to 1 and keeps FE at 1.
        Mockito.doThrow(new RuntimeException("simulated BDBJE failure"))
                .when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ALTER_WAREHOUSE), Mockito.any(),
                        Mockito.any(WALApplier.class));
        assertThatThrownBy(() -> manager.alterWarehouse(new AlterWarehouseStmt("wh_alt", Map.of("replica_num", "2"))))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("simulated BDBJE failure");
        Mockito.verify(starOSAgent).updateWorkerGroup(wgId, 2);
        Mockito.verify(starOSAgent).updateWorkerGroup(wgId, 1);
        assertThat(((ManagedWarehouse) manager.getWarehouse("wh_alt")).getProperty("replica_num")).contains("1");

        // Restore normal EditLog behavior for drop test.
        Mockito.doAnswer(inv -> {
            Object obj = inv.getArgument(1);
            WALApplier applier = inv.getArgument(2);
            if (applier != null) {
                applier.apply(obj);
            }
            return null;
        }).when(editLog).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any(WALApplier.class));

        // 3. Active query slot on SlotManager blocks DROP WAREHOUSE even with 0 CNs attached.
        BaseSlotManager slotManager = GlobalStateMgr.getCurrentState().getSlotManager();
        com.starrocks.qe.scheduler.slot.BaseSlotTracker activeTracker =
                Mockito.mock(com.starrocks.qe.scheduler.slot.BaseSlotTracker.class);
        Mockito.when(activeTracker.getCurrentCurrency()).thenReturn(1);
        Mockito.when(activeTracker.getQueuePendingLength()).thenReturn(0L);
        Mockito.when(slotManager.getSlotTracker(initial.getId())).thenReturn(activeTracker);

        assertThatThrownBy(() -> manager.dropWarehouse(new DropWarehouseStmt(false, "wh_alt")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("query slot");

        Mockito.when(activeTracker.getCurrentCurrency()).thenReturn(0);
        manager.dropWarehouse(new DropWarehouseStmt(false, "wh_alt"));
        assertThat(manager.warehouseExists("wh_alt")).isFalse();
    }

    @Test
    public void testCreateWarehouseMarksCreationInProgressDuringStarMgrAndEditLogWindow() throws Exception {
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();

        boolean[] observedInProgressDuringEditLog = new boolean[] {false};
        Mockito.doAnswer(inv -> {
            observedInProgressDuringEditLog[0] = manager.isWarehouseCreationInProgress();
            Object obj = inv.getArgument(1);
            WALApplier applier = inv.getArgument(2);
            if (applier != null) {
                applier.apply(obj);
            }
            return null;
        }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_CREATE_WAREHOUSE),
                Mockito.any(), Mockito.any(WALApplier.class));

        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_inflight", Map.of(), null));
        assertThat(observedInProgressDuringEditLog[0]).isTrue();
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();

        // Also resets cleanly to false if EditLog fails.
        Mockito.doThrow(new RuntimeException("editlog failure"))
                .when(editLog).logJsonObject(Mockito.eq(OperationType.OP_CREATE_WAREHOUSE),
                        Mockito.any(), Mockito.any(WALApplier.class));
        assertThatThrownBy(() -> manager.createWarehouse(
                new CreateWarehouseStmt(false, "wh_inflight_fail", Map.of(), null)))
                .isInstanceOf(RuntimeException.class);
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();
    }

    @Test
    public void testDropWarehouseSerializesWithInFlightAddComputeNodeAndAddBackend() throws Exception {
        boolean prevTraceHistorical = Config.enable_trace_historical_node;
        Config.enable_trace_historical_node = false;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            manager.createWarehouse(new CreateWarehouseStmt(false, "wh_race_cn", Map.of(), null));
            ManagedWarehouse whCn = (ManagedWarehouse) manager.getWarehouse("wh_race_cn");
            long cnWgId = whCn.getPrimaryWorkerGroupId();

            CountDownLatch addCnInEditLog = new CountDownLatch(1);
            CountDownLatch allowAddCnCommit = new CountDownLatch(1);
            Mockito.doAnswer(inv -> {
                addCnInEditLog.countDown();
                assertThat(allowAddCnCommit.await(5, TimeUnit.SECONDS)).isTrue();
                Object obj = inv.getArgument(1);
                WALApplier applier = inv.getArgument(2);
                if (applier != null) {
                    applier.apply(obj);
                }
                return null;
            }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ADD_COMPUTE_NODE),
                    Mockito.any(), Mockito.any(WALApplier.class));

            Future<?> addCnFuture = executor.submit(() -> runWithThreadStatics(() ->
                    systemInfoService.addComputeNode("10.10.0.1", 9050, "wh_race_cn", "")));
            assertThat(addCnInEditLog.await(5, TimeUnit.SECONDS)).isTrue();

            Future<?> dropCnFuture = executor.submit(() -> runWithThreadStatics(() ->
                    manager.dropWarehouse(new DropWarehouseStmt(false, "wh_race_cn"))));
            assertThatThrownBy(() -> dropCnFuture.get(150, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);

            allowAddCnCommit.countDown();
            addCnFuture.get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> dropCnFuture.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(DdlException.class)
                    .hasRootCauseMessage("Cannot drop warehouse 'wh_race_cn' because it is still referenced by: "
                            + "1 compute node(s)");
            assertThat(manager.warehouseExists("wh_race_cn")).isTrue();
            Mockito.verify(starOSAgent, Mockito.never()).deleteWorkerGroup(cnWgId);

            // Same serialization for ADD BACKEND.
            manager.createWarehouse(new CreateWarehouseStmt(false, "wh_race_be", Map.of(), null));
            ManagedWarehouse whBe = (ManagedWarehouse) manager.getWarehouse("wh_race_be");
            long beWgId = whBe.getPrimaryWorkerGroupId();

            CountDownLatch addBeInEditLog = new CountDownLatch(1);
            CountDownLatch allowAddBeCommit = new CountDownLatch(1);
            Mockito.doAnswer(inv -> {
                addBeInEditLog.countDown();
                assertThat(allowAddBeCommit.await(5, TimeUnit.SECONDS)).isTrue();
                Object obj = inv.getArgument(1);
                WALApplier applier = inv.getArgument(2);
                if (applier != null) {
                    applier.apply(obj);
                }
                return null;
            }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ADD_BACKEND_V2),
                    Mockito.any(), Mockito.any(WALApplier.class));

            AddBackendClause beClause = new AddBackendClause(List.of("10.10.0.2:9050"), "wh_race_be");
            beClause.getHostPortPairs().add(new HostPort("10.10.0.2", 9050));
            Future<?> addBeFuture = executor.submit(() -> runWithThreadStatics(() ->
                    systemInfoService.addBackends(beClause)));
            assertThat(addBeInEditLog.await(5, TimeUnit.SECONDS)).isTrue();

            Future<?> dropBeFuture = executor.submit(() -> runWithThreadStatics(() ->
                    manager.dropWarehouse(new DropWarehouseStmt(false, "wh_race_be"))));
            assertThatThrownBy(() -> dropBeFuture.get(150, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);

            allowAddBeCommit.countDown();
            addBeFuture.get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> dropBeFuture.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(DdlException.class)
                    .hasRootCauseMessage("Cannot drop warehouse 'wh_race_be' because it is still referenced by: "
                            + "1 backend(s)");
            assertThat(manager.warehouseExists("wh_race_be")).isTrue();
            Mockito.verify(starOSAgent, Mockito.never()).deleteWorkerGroup(beWgId);
        } finally {
            executor.shutdownNow();
            Config.enable_trace_historical_node = prevTraceHistorical;
        }
    }

    @Test
    public void testAddComputeNodeSerializesWithInFlightDropWarehouse() throws Exception {
        boolean prevTraceHistorical = Config.enable_trace_historical_node;
        Config.enable_trace_historical_node = false;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            manager.createWarehouse(new CreateWarehouseStmt(false, "wh_drop_first", Map.of(), null));
            long droppedWhId = manager.getWarehouse("wh_drop_first").getId();

            CountDownLatch dropInEditLog = new CountDownLatch(1);
            CountDownLatch allowDropCommit = new CountDownLatch(1);
            Mockito.doAnswer(inv -> {
                dropInEditLog.countDown();
                assertThat(allowDropCommit.await(5, TimeUnit.SECONDS)).isTrue();
                Object obj = inv.getArgument(1);
                WALApplier applier = inv.getArgument(2);
                if (applier != null) {
                    applier.apply(obj);
                }
                return null;
            }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_DROP_WAREHOUSE),
                    Mockito.any(), Mockito.any(WALApplier.class));

            Future<?> dropFuture = executor.submit(() -> runWithThreadStatics(() ->
                    manager.dropWarehouse(new DropWarehouseStmt(false, "wh_drop_first"))));
            assertThat(dropInEditLog.await(5, TimeUnit.SECONDS)).isTrue();

            Future<?> addFuture = executor.submit(() -> runWithThreadStatics(() ->
                    systemInfoService.addComputeNode("10.10.0.3", 9050, "wh_drop_first", "")));
            assertThatThrownBy(() -> addFuture.get(150, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);

            allowDropCommit.countDown();
            dropFuture.get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> addFuture.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(DdlException.class)
                    .satisfies(t -> assertThat(t.getCause().getMessage())
                            .contains("wh_drop_first")
                            .contains("not exist"));
            assertThat(manager.warehouseExists("wh_drop_first")).isFalse();
            assertThat(systemInfoService.getComputeNodes().stream()
                    .filter(cn -> cn.getWarehouseId() == droppedWhId)
                    .count()).isZero();
        } finally {
            executor.shutdownNow();
            Config.enable_trace_historical_node = prevTraceHistorical;
        }
    }

    @Test
    public void testCNGroupDdlLifecycleValidationAndFlags() throws Exception {
        int prevMaxCNGroups = Config.warehouse_max_cngroups_per_warehouse;
        try {
            Config.warehouse_max_cngroups_per_warehouse = 2;
            manager.createWarehouse(new CreateWarehouseStmt(
                    false, "wh_cg", Map.of("size", "x4", "replica_num", "2"), "main"));
            ManagedWarehouse initial = (ManagedWarehouse) manager.getWarehouse("wh_cg");
            long whId = initial.getId();
            assertThat(manager.hasMultipleCNGroups(whId)).isFalse();
            assertThat(manager.hasMultipleCNGroups(WarehouseManager.DEFAULT_WAREHOUSE_ID)).isFalse();

            List<String> events = new ArrayList<>();
            manager.getWarehouseListeners().add(new ExtendedWarehouseEventListener() {
                @Override
                public void onCreateWarehouse(Warehouse wh) {
                }

                @Override
                public void onDropWarehouse(Warehouse wh) {
                }

                @Override
                public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
                }

                @Override
                public void onDropCNGroup(Warehouse wh, long workerGroupId) {
                }

                @Override
                public void onAlterWarehouse(Warehouse wh) {
                    events.add("alter:" + wh.getName());
                }

                @Override
                public void onCreateCNGroup(Warehouse wh, CNGroupMeta cg) {
                    events.add("createCG:" + cg.getName());
                }

                @Override
                public void onDropCNGroup(Warehouse wh, CNGroupMeta cg) {
                    events.add("dropCG:" + cg.getName());
                }

                @Override
                public void onEnableCNGroup(Warehouse wh, CNGroupMeta cg) {
                    events.add("enableCG:" + cg.getName());
                }

                @Override
                public void onDisableCNGroup(Warehouse wh, CNGroupMeta cg) {
                    events.add("disableCG:" + cg.getName());
                }
            });

            // Shared-nothing mode rejects all CNGroup DDLs
            sharedDataMode.set(false);
            assertThatThrownBy(() -> manager.createCnGroup(
                    new CreateCnGroupStmt(false, "wh_cg", "cg_burst_1", "", Map.of())))
                    .isInstanceOf(DdlException.class)
                    .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                            .isEqualTo(ErrorCode.ERR_NOT_SUPPORTED_STATEMENT_IN_SHARED_NOTHING_MODE));
            assertThatThrownBy(() -> manager.dropCnGroup(
                    new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", false)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.enableCnGroup(
                    new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", true)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.disableCnGroup(
                    new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", false)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.alterCnGroup(
                    new AlterCnGroupStmt("wh_cg", "cg_burst_1", Map.of("priority", "10"))))
                    .isInstanceOf(DdlException.class);
            sharedDataMode.set(true);

            // Reject default_warehouse for all CNGroup DDLs
            assertThatThrownBy(() -> manager.createCnGroup(
                    new CreateCnGroupStmt(false, WarehouseManager.DEFAULT_WAREHOUSE_NAME, "cg_1", "", Map.of())))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.dropCnGroup(
                    new DropCnGroupStmt(false, WarehouseManager.DEFAULT_WAREHOUSE_NAME, "cg_1", false)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.enableCnGroup(
                    new EnableDisableCnGroupStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME, "cg_1", true)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.disableCnGroup(
                    new EnableDisableCnGroupStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME, "cg_1", false)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.alterCnGroup(
                    new AlterCnGroupStmt(WarehouseManager.DEFAULT_WAREHOUSE_NAME, "cg_1", Map.of("priority", "10"))))
                    .isInstanceOf(DdlException.class);

            // Reject default_cngroup create/drop/disable and replica_num alter
            assertThatThrownBy(() -> manager.createCnGroup(
                    new CreateCnGroupStmt(true, "wh_cg", CNGroupMeta.DEFAULT_CNGROUP_NAME, "", Map.of())))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.dropCnGroup(
                    new DropCnGroupStmt(true, "wh_cg", CNGroupMeta.DEFAULT_CNGROUP_NAME, true)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.disableCnGroup(
                    new EnableDisableCnGroupStmt("wh_cg", CNGroupMeta.DEFAULT_CNGROUP_NAME, false)))
                    .isInstanceOf(DdlException.class);
            assertThatThrownBy(() -> manager.alterCnGroup(
                    new AlterCnGroupStmt("wh_cg", CNGroupMeta.DEFAULT_CNGROUP_NAME, Map.of("replica_num", "3"))))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("ALTER WAREHOUSE");

            // Valid property alter on default_cngroup (comment + concurrency limit) succeeds
            manager.alterCnGroup(new AlterCnGroupStmt(
                    "wh_cg", CNGroupMeta.DEFAULT_CNGROUP_NAME,
                    Map.of("comment", "primary group", "query_queue_concurrency_limit", "16")));
            CNGroupMeta alteredPrimary = ((ManagedWarehouse) manager.getWarehouse("wh_cg"))
                    .getCNGroupByName(CNGroupMeta.DEFAULT_CNGROUP_NAME);
            assertThat(alteredPrimary.getComment()).isEqualTo("primary group");
            assertThat(alteredPrimary.getProperty("query_queue_concurrency_limit")).contains("16");
            events.clear();

            // ADD CNGROUP inherits warehouse size/replica_num and extracts comment from properties
            manager.createCnGroup(new CreateCnGroupStmt(
                    false, "wh_cg", "cg_burst_1", "",
                    Map.of("priority", "50", "min_routable_nodes", "2", "comment", "burst pool")));
            ManagedWarehouse afterAdd = (ManagedWarehouse) manager.getWarehouse("wh_cg");
            assertThat(manager.hasMultipleCNGroups(whId)).isTrue();
            CNGroupMeta burst = afterAdd.getCNGroupByName("cg_burst_1");
            assertThat(burst).isNotNull();
            assertThat(burst.isEnabled()).isTrue();
            assertThat(burst.getComment()).isEqualTo("burst pool");
            assertThat(burst.getPriority()).isEqualTo(50);
            assertThat(burst.getMinRoutableNodes()).isEqualTo(2);
            assertThat(burst.getProperties())
                    .containsEntry("size", "x4")
                    .containsEntry("replica_num", "2")
                    .doesNotContainKey("comment");
            Mockito.verify(starOSAgent, Mockito.times(2)).createWorkerGroup("x4", 2);

            // IF NOT EXISTS succeeds idempotently without StarMgr or EditLog call
            Mockito.clearInvocations(editLog, starOSAgent);
            manager.createCnGroup(new CreateCnGroupStmt(true, "wh_cg", "cg_burst_1", "", Map.of()));
            Mockito.verifyNoInteractions(editLog, starOSAgent);

            // Duplicate without IF NOT EXISTS throws ERR_CNGROUP_EXISTS
            assertThatThrownBy(() -> manager.createCnGroup(
                    new CreateCnGroupStmt(false, "wh_cg", "cg_burst_1", "", Map.of())))
                    .isInstanceOf(DdlException.class)
                    .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                            .isEqualTo(ErrorCode.ERR_CNGROUP_EXISTS));

            // Exceeding warehouse_max_cngroups_per_warehouse (2) rejected
            assertThatThrownBy(() -> manager.createCnGroup(
                    new CreateCnGroupStmt(false, "wh_cg", "cg_burst_2", "", Map.of())))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("maximum");

            // ALTER WAREHOUSE replica_num syncs default_cngroup without mutating secondary cg_burst_1
            manager.alterWarehouse(new AlterWarehouseStmt("wh_cg", Map.of("replica_num", "3")));
            ManagedWarehouse afterWhAlter = (ManagedWarehouse) manager.getWarehouse("wh_cg");
            assertThat(afterWhAlter.getProperty("replica_num")).contains("3");
            assertThat(afterWhAlter.getCNGroupByName(CNGroupMeta.DEFAULT_CNGROUP_NAME).getProperty("replica_num"))
                    .contains("3");
            assertThat(afterWhAlter.getCNGroupByName("cg_burst_1").getProperty("replica_num"))
                    .contains("2");

            // DISABLE sets disabledTimeMs; second DISABLE is idempotent and preserves disabledTimeMs
            manager.disableCnGroup(new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", false));
            CNGroupMeta disabled = ((ManagedWarehouse) manager.getWarehouse("wh_cg")).getCNGroupByName("cg_burst_1");
            assertThat(disabled.isEnabled()).isFalse();
            long firstDisabledTime = disabled.getDisabledTimeMs();
            assertThat(firstDisabledTime).isGreaterThan(0L);

            Thread.sleep(5L);
            Mockito.clearInvocations(editLog);
            manager.disableCnGroup(new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", false));
            Mockito.verify(editLog, Mockito.never()).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any());
            assertThat(((ManagedWarehouse) manager.getWarehouse("wh_cg")).getCNGroupByName("cg_burst_1")
                    .getDisabledTimeMs()).isEqualTo(firstDisabledTime);

            // MODIFY CNGROUP while disabled preserves disabledTimeMs and updates StarMgr replica_num
            manager.alterCnGroup(new AlterCnGroupStmt(
                    "wh_cg", "cg_burst_1", Map.of("replica_num", "4", "priority", "20", "comment", "updated burst")));
            Mockito.verify(starOSAgent).updateWorkerGroup(burst.getWorkerGroupId(), 4);
            CNGroupMeta alteredBurst = ((ManagedWarehouse) manager.getWarehouse("wh_cg")).getCNGroupByName("cg_burst_1");
            assertThat(alteredBurst.isEnabled()).isFalse();
            assertThat(alteredBurst.getDisabledTimeMs()).isEqualTo(firstDisabledTime);
            assertThat(alteredBurst.getPriority()).isEqualTo(20);
            assertThat(alteredBurst.getComment()).isEqualTo("updated burst");
            assertThat(alteredBurst.getProperty("replica_num")).contains("4");

            // ENABLE clears disabledTimeMs = 0; second ENABLE is idempotent
            manager.enableCnGroup(new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", true));
            CNGroupMeta reEnabled = ((ManagedWarehouse) manager.getWarehouse("wh_cg")).getCNGroupByName("cg_burst_1");
            assertThat(reEnabled.isEnabled()).isTrue();
            assertThat(reEnabled.getDisabledTimeMs()).isZero();

            Mockito.clearInvocations(editLog);
            manager.enableCnGroup(new EnableDisableCnGroupStmt("wh_cg", "cg_burst_1", true));
            Mockito.verify(editLog, Mockito.never()).logJsonObject(Mockito.anyShort(), Mockito.any(), Mockito.any());

            // DROP CNGROUP: IF EXISTS succeeds for missing; missing without IF EXISTS throws ERR_UNKNOWN_CNGROUP
            manager.dropCnGroup(new DropCnGroupStmt(true, "wh_cg", "cg_missing", false));
            assertThatThrownBy(() -> manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_missing", false)))
                    .isInstanceOf(DdlException.class)
                    .satisfies(t -> assertThat(((DdlException) t).getErrorCode())
                            .isEqualTo(ErrorCode.ERR_UNKNOWN_CNGROUP));

            // Attached CN blocks DROP CNGROUP even with FORCE
            ComputeNode cn = new ComputeNode(7101L, "10.0.5.1", 9050);
            cn.setWarehouseId(whId);
            cn.setWorkerGroupId(burst.getWorkerGroupId());
            systemInfoService.addComputeNode(cn);
            assertThatThrownBy(() -> manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", true)))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("compute node");
            systemInfoService.dropComputeNode(cn);

            // Attached BE blocks DROP CNGROUP even with FORCE
            Backend be = new Backend(7102L, "10.0.5.2", 9050);
            be.setWarehouseId(whId);
            be.setWorkerGroupId(burst.getWorkerGroupId());
            systemInfoService.addBackend(be);
            assertThatThrownBy(() -> manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", true)))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("backend");
            systemInfoService.dropBackend(be);

            // Active/pending slots block non-FORCE DROP CNGROUP; FORCE bypasses slot check
            BaseSlotManager slotManager = GlobalStateMgr.getCurrentState().getSlotManager();
            TCNGroupLoadInfo burstLoad = new TCNGroupLoadInfo()
                    .setCngroup_id(burst.getId())
                    .setWorker_group_id(burst.getWorkerGroupId())
                    .setRunning_queries(1)
                    .setPending_queries(0);
            Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(burstLoad));
            assertThatThrownBy(() -> manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", false)))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("slot");

            TCNGroupLoadInfo pendingOnlyLoad = new TCNGroupLoadInfo()
                    .setCngroup_id(burst.getId())
                    .setWorker_group_id(burst.getWorkerGroupId())
                    .setRunning_queries(0)
                    .setPending_queries(2);
            Mockito.when(slotManager.getCNGroupLoadInfos(whId)).thenReturn(List.of(pendingOnlyLoad));
            assertThatThrownBy(() -> manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", false)))
                    .isInstanceOf(DdlException.class)
                    .hasMessageContaining("slot");

            // FORCE drops despite active slot and deletes StarMgr worker group
            manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg", "cg_burst_1", true));
            assertThat(((ManagedWarehouse) manager.getWarehouse("wh_cg")).getCNGroupByName("cg_burst_1")).isNull();
            assertThat(manager.hasMultipleCNGroups(whId)).isFalse();
            Mockito.verify(starOSAgent).deleteWorkerGroup(burst.getWorkerGroupId());

            assertThat(events).containsExactly(
                    "createCG:cg_burst_1", "alter:wh_cg",
                    "alter:wh_cg",
                    "disableCG:cg_burst_1", "alter:wh_cg",
                    "alter:wh_cg",
                    "enableCG:cg_burst_1", "alter:wh_cg",
                    "dropCG:cg_burst_1", "alter:wh_cg");
        } finally {
            Config.warehouse_max_cngroups_per_warehouse = prevMaxCNGroups;
        }
    }

    @Test
    public void testCNGroupStarMgrRollbackAndCreationInProgressGuard() throws Exception {
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_rb", Map.of("size", "x2", "replica_num", "1"), null));
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();

        // 1. activeCreateCount marks creation in progress during ADD CNGROUP EditLog
        boolean[] observedInProgress = new boolean[] {false};
        Mockito.doAnswer(inv -> {
            observedInProgress[0] = manager.isWarehouseCreationInProgress();
            Object obj = inv.getArgument(1);
            WALApplier applier = inv.getArgument(2);
            if (applier != null) {
                applier.apply(obj);
            }
            return null;
        }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ALTER_WAREHOUSE),
                Mockito.any(), Mockito.any(WALApplier.class));

        manager.createCnGroup(new CreateCnGroupStmt(false, "wh_rb", "cg_ok", "", Map.of("replica_num", "2")));
        assertThat(observedInProgress[0]).isTrue();
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();
        long okWgId = ((ManagedWarehouse) manager.getWarehouse("wh_rb")).getCNGroupByName("cg_ok").getWorkerGroupId();

        // 2. EditLog failure during ADD CNGROUP cleans up StarMgr worker group and resets activeCreateCount
        Mockito.doThrow(new EditLogException("bdbje add cngroup failed"))
                .when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ALTER_WAREHOUSE),
                        Mockito.any(), Mockito.any(WALApplier.class));
        assertThatThrownBy(() -> manager.createCnGroup(
                new CreateCnGroupStmt(false, "wh_rb", "cg_fail", "", Map.of())))
                .isInstanceOf(EditLogException.class);
        assertThat(manager.isWarehouseCreationInProgress()).isFalse();
        assertThat(((ManagedWarehouse) manager.getWarehouse("wh_rb")).getCNGroupByName("cg_fail")).isNull();
        // Primary was 5001, cg_ok was 5002, cg_fail was 5003
        Mockito.verify(starOSAgent).deleteWorkerGroup(5003L);

        // 3. EditLog failure during MODIFY CNGROUP replica_num reverts StarMgr back to old replica (2)
        assertThatThrownBy(() -> manager.alterCnGroup(
                new AlterCnGroupStmt("wh_rb", "cg_ok", Map.of("replica_num", "4"))))
                .isInstanceOf(EditLogException.class);
        Mockito.verify(starOSAgent).updateWorkerGroup(okWgId, 4);
        Mockito.verify(starOSAgent).updateWorkerGroup(okWgId, 2);
        assertThat(((ManagedWarehouse) manager.getWarehouse("wh_rb")).getCNGroupByName("cg_ok")
                .getProperty("replica_num")).contains("2");
    }

    @Test
    public void testDropCNGroupSerializesWithInFlightAddComputeNode() throws Exception {
        boolean prevTraceHistorical = Config.enable_trace_historical_node;
        Config.enable_trace_historical_node = false;
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            manager.createWarehouse(new CreateWarehouseStmt(false, "wh_cg_race", Map.of(), null));
            manager.createCnGroup(new CreateCnGroupStmt(false, "wh_cg_race", "cg_race", "", Map.of()));
            long cgWgId = ((ManagedWarehouse) manager.getWarehouse("wh_cg_race"))
                    .getCNGroupByName("cg_race").getWorkerGroupId();

            CountDownLatch addCnInEditLog = new CountDownLatch(1);
            CountDownLatch allowAddCnCommit = new CountDownLatch(1);
            Mockito.doAnswer(inv -> {
                addCnInEditLog.countDown();
                assertThat(allowAddCnCommit.await(5, TimeUnit.SECONDS)).isTrue();
                Object obj = inv.getArgument(1);
                WALApplier applier = inv.getArgument(2);
                if (applier != null) {
                    applier.apply(obj);
                }
                return null;
            }).when(editLog).logJsonObject(Mockito.eq(OperationType.OP_ADD_COMPUTE_NODE),
                    Mockito.any(), Mockito.any(WALApplier.class));

            Future<?> addCnFuture = executor.submit(() -> runWithThreadStatics(() ->
                    systemInfoService.addComputeNode("10.20.0.1", 9050, "wh_cg_race", "cg_race")));
            assertThat(addCnInEditLog.await(5, TimeUnit.SECONDS)).isTrue();

            Future<?> dropCgFuture = executor.submit(() -> runWithThreadStatics(() ->
                    manager.dropCnGroup(new DropCnGroupStmt(false, "wh_cg_race", "cg_race", true))));
            assertThatThrownBy(() -> dropCgFuture.get(150, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);

            allowAddCnCommit.countDown();
            addCnFuture.get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> dropCgFuture.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(DdlException.class)
                    .satisfies(t -> assertThat(t.getCause().getMessage()).contains("compute node"));
            assertThat(((ManagedWarehouse) manager.getWarehouse("wh_cg_race")).getCNGroupByName("cg_race"))
                    .isNotNull();
            Mockito.verify(starOSAgent, Mockito.never()).deleteWorkerGroup(cgWgId);
        } finally {
            executor.shutdownNow();
            Config.enable_trace_historical_node = prevTraceHistorical;
        }
    }

    @Test
    public void testLazyComputeResourceNameUnwrappingWithoutMaterialization() throws Exception {
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_bi", Map.of(), null));
        long whBiId = manager.getWarehouse("wh_bi").getId();

        CNGroupComputeResource burstRes = CNGroupComputeResource.of(whBiId, 5002L, 2002L, "cg_burst_1");
        AtomicInteger supplierCalls = new AtomicInteger(0);
        LazyComputeResource lazyBurst = LazyComputeResource.of(whBiId, () -> {
            supplierCalls.incrementAndGet();
            return burstRes;
        });

        // Uninitialized LazyComputeResource must NOT materialize
        assertThat(manager.getComputeResourceName(lazyBurst)).isEmpty();
        assertThat(manager.getWarehouseComputeResourceName(lazyBurst)).isEqualTo("wh_bi");
        assertThat(supplierCalls.get()).isZero();
        assertThat(lazyBurst.isInitialized()).isFalse();

        // After materialization, unwraps to CNGroup name
        ComputeResource materialized = lazyBurst.get();
        assertThat(materialized).isEqualTo(burstRes);
        assertThat(supplierCalls.get()).isEqualTo(1);
        assertThat(manager.getComputeResourceName(lazyBurst)).isEqualTo("cg_burst_1");
        assertThat(manager.getWarehouseComputeResourceName(lazyBurst)).isEqualTo("wh_bi(cg_burst_1)");

        // Direct CNGroupComputeResource and stock WarehouseComputeResource
        assertThat(manager.getComputeResourceName(burstRes)).isEqualTo("cg_burst_1");
        assertThat(manager.getWarehouseComputeResourceName(burstRes)).isEqualTo("wh_bi(cg_burst_1)");

        WarehouseComputeResource stockRes = WarehouseComputeResource.of(whBiId);
        assertThat(manager.getComputeResourceName(stockRes)).isEmpty();
        assertThat(manager.getWarehouseComputeResourceName(stockRes)).isEqualTo("wh_bi");

        // Null and shared-nothing mode safety
        assertThat(manager.getComputeResourceName(null)).isEmpty();
        assertThat(manager.getWarehouseComputeResourceName(null)).isEmpty();
        sharedDataMode.set(false);
        assertThat(manager.getWarehouseComputeResourceName(burstRes)).isEmpty();
        sharedDataMode.set(true);
    }

    @Test
    public void testPerFeInFlightCounterIdempotencyAndConcurrency() throws Exception {
        ConnectContext ctx1 = new ConnectContext();
        ConnectContext ctx2 = new ConnectContext();

        // Null / negative guards
        manager.recordInFlightComputeResource(null, 5001L);
        manager.recordInFlightComputeResource(ctx1, -1L);
        manager.releaseInFlightComputeResource(null);
        assertThat(manager.getInFlightCount(5001L)).isZero();
        assertThat(manager.getInFlightCount(-1L)).isZero();

        // Record, re-bind to another worker group, and idempotent double release
        manager.recordInFlightComputeResource(ctx1, 5001L);
        assertThat(manager.getInFlightCount(5001L)).isEqualTo(1);

        manager.recordInFlightComputeResource(ctx1, 5002L);
        assertThat(manager.getInFlightCount(5001L)).isZero();
        assertThat(manager.getInFlightCount(5002L)).isEqualTo(1);

        manager.releaseInFlightComputeResource(ctx1);
        manager.releaseInFlightComputeResource(ctx1);
        manager.releaseInFlightComputeResource(ctx2);
        assertThat(manager.getInFlightCount(5001L)).isZero();
        assertThat(manager.getInFlightCount(5002L)).isZero();

        // 50-thread concurrent increment + release (including double releases) returns cleanly to 0
        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);
        try {
            for (int i = 0; i < threads; i++) {
                final long wgId = (i % 2 == 0) ? 6001L : 6002L;
                futures.add(pool.submit(() -> {
                    ConnectContext ctx = new ConnectContext();
                    try {
                        start.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    manager.recordInFlightComputeResource(ctx, wgId);
                    manager.releaseInFlightComputeResource(ctx);
                    manager.releaseInFlightComputeResource(ctx);
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            assertThat(manager.getInFlightCount(6001L)).isZero();
            assertThat(manager.getInFlightCount(6002L)).isZero();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void testDropWarehouseInvalidatesProviderPerWarehouseMaps() throws Exception {
        manager.createWarehouse(new CreateWarehouseStmt(false, "wh_inval_drop", Map.of(), null));
        manager.createCnGroup(new CreateCnGroupStmt(false, "wh_inval_drop", "cg_burst_1", "", Map.of()));
        ManagedWarehouse wh = (ManagedWarehouse) manager.getWarehouse("wh_inval_drop");
        long whId = wh.getId();
        long primaryWg = wh.getPrimaryWorkerGroupId();
        long burstWg = wh.getCNGroupByName("cg_burst_1").getWorkerGroupId();

        ComputeNode cn1 = new ComputeNode(8101L, "10.0.8.1", 9050);
        cn1.setWarehouseId(whId);
        cn1.setWorkerGroupId(primaryWg);
        cn1.setAlive(true);
        systemInfoService.addComputeNode(cn1);

        ComputeNode cn2 = new ComputeNode(8102L, "10.0.8.2", 9050);
        cn2.setWarehouseId(whId);
        cn2.setWorkerGroupId(burstWg);
        cn2.setAlive(true);
        systemInfoService.addComputeNode(cn2);

        Mockito.when(gsm.isLeader()).thenReturn(true);
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(primaryWg)).thenReturn(List.of(8101L));
        Mockito.when(starOSAgent.getWorkersByWorkerGroup(burstWg)).thenReturn(List.of(8102L));

        MultiWarehouseComputeResourceProvider provider =
                (MultiWarehouseComputeResourceProvider) manager.getComputeResourceProvider();
        CRAcquireContext randomCtx = CRAcquireContext.of(whId, CRAcquireStrategy.RANDOM, null,
                CRAcquireContext.Intent.READ_QUERY, null);
        assertThat(provider.acquireComputeResource(wh, randomCtx)).isPresent();
        assertThat(provider.hasRoundRobinCursorForTesting(whId)).isTrue();
        assertThat(provider.hasSelectionLockForTesting(whId)).isTrue();

        systemInfoService.dropComputeNode(cn1);
        systemInfoService.dropComputeNode(cn2);
        manager.dropWarehouse(new DropWarehouseStmt(false, "wh_inval_drop"));

        assertThat(provider.hasRoundRobinCursorForTesting(whId)).isFalse();
        assertThat(provider.hasSelectionLockForTesting(whId)).isFalse();
    }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    private Void runWithThreadStatics(ThrowingAction action) throws Exception {
        try (MockedStatic<GlobalStateMgr> tGsm = Mockito.mockStatic(GlobalStateMgr.class);
                MockedStatic<RunMode> tRunMode = Mockito.mockStatic(RunMode.class)) {
            tGsm.when(GlobalStateMgr::getCurrentState).thenReturn(gsm);
            tGsm.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);
            tRunMode.when(RunMode::isSharedDataMode).thenAnswer(inv -> sharedDataMode.get());
            tRunMode.when(RunMode::getCurrentRunMode)
                    .thenAnswer(inv -> sharedDataMode.get() ? RunMode.SHARED_DATA : RunMode.SHARED_NOTHING);
            action.run();
            return null;
        }
    }

    private static class TestRoutineLoadJob extends KafkaRoutineLoadJob {
        TestRoutineLoadJob(long id, String name, long dbId, long tableId, long warehouseId, JobState state) {
            super(id, name, dbId, tableId, "127.0.0.1:9092", "topic");
            setWarehouseId(warehouseId);
            this.state = state;
        }

        void setJobState(JobState state) {
            this.state = state;
        }
    }

    private static class TestPipe extends Pipe {
        TestPipe(PipeId id, String name, String warehouseName, State state) {
            super(id, name, new TableName("test_db", "t1"),
                    new FilePipeSource("s3://bucket/path", "parquet", Map.of()), "INSERT INTO t1 SELECT 1");
            processProperties(Map.of("warehouse", warehouseName));
            setState(state);
        }
    }
}
