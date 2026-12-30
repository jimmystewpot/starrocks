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

package com.starrocks.qe;

import com.google.common.collect.Lists;
import com.starrocks.common.Status;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ScanNode;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.txn.BeginStmt;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TDescriptorTable;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ComputeResourceStatementScopeTest {

    private static final long TEST_WH_ID = 100L;
    private static final String TEST_WH_NAME = "wh_bi";
    private static final long BURST_WG_ID = 1002L;

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private static final class StatementScopedResource implements ComputeResource {
        private final long warehouseId;
        private final long workerGroupId;
        private final String cnGroupName;

        StatementScopedResource(long warehouseId, long workerGroupId, String cnGroupName) {
            this.warehouseId = warehouseId;
            this.workerGroupId = workerGroupId;
            this.cnGroupName = cnGroupName;
        }

        @Override
        public long getWarehouseId() {
            return warehouseId;
        }

        @Override
        public long getWorkerGroupId() {
            return workerGroupId;
        }

        @Override
        public boolean isStatementScoped() {
            return true;
        }

        String getCnGroupName() {
            return cnGroupName;
        }
    }

    private static final class RecordingWarehouseManager extends WarehouseManager {
        private final Warehouse warehouse = new DefaultWarehouse(TEST_WH_ID, TEST_WH_NAME);
        private boolean multipleCNGroups;
        private boolean resourceAvailable = true;
        private ComputeResource resourceToReturn = new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1");
        private final List<CRAcquireContext> acquireContexts = new CopyOnWriteArrayList<>();
        private final List<ConnectContext> releasedContexts = new CopyOnWriteArrayList<>();
        private final AtomicInteger acquireCount = new AtomicInteger(0);

        void setMultipleCNGroups(boolean multipleCNGroups) {
            this.multipleCNGroups = multipleCNGroups;
        }

        void setResourceAvailable(boolean resourceAvailable) {
            this.resourceAvailable = resourceAvailable;
        }

        void setResourceToReturn(ComputeResource resourceToReturn) {
            this.resourceToReturn = resourceToReturn;
        }

        List<CRAcquireContext> getAcquireContexts() {
            return acquireContexts;
        }

        List<ConnectContext> getReleasedContexts() {
            return releasedContexts;
        }

        int getAcquireCount() {
            return acquireCount.get();
        }

        @Override
        public Warehouse getWarehouse(String warehouseName) {
            return warehouse;
        }

        @Override
        public Warehouse getWarehouse(long warehouseId) {
            return warehouse;
        }

        @Override
        public Warehouse getWarehouseAllowNull(String warehouseName) {
            return warehouse;
        }

        @Override
        public Warehouse getWarehouseAllowNull(long warehouseId) {
            return warehouse;
        }

        @Override
        public boolean warehouseExists(String warehouseName) {
            return TEST_WH_NAME.equals(warehouseName);
        }

        @Override
        public boolean warehouseExists(long warehouseId) {
            return TEST_WH_ID == warehouseId;
        }

        @Override
        public boolean isResourceAvailable(ComputeResource computeResource) {
            return resourceAvailable;
        }

        @Override
        public boolean hasMultipleCNGroups(long warehouseId) {
            return multipleCNGroups && warehouseId == TEST_WH_ID;
        }

        @Override
        public ComputeResource acquireComputeResource(CRAcquireContext acquireContext) {
            acquireCount.incrementAndGet();
            acquireContexts.add(acquireContext);
            return resourceToReturn;
        }

        @Override
        public void releaseInFlightComputeResource(ConnectContext context) {
            releasedContexts.add(context);
        }

        @Override
        public String getComputeResourceName(ComputeResource computeResource) {
            if (computeResource instanceof LazyComputeResource lcr) {
                if (!lcr.isInitialized()) {
                    return "";
                }
                computeResource = lcr.get();
            }
            if (computeResource instanceof StatementScopedResource ssr) {
                return ssr.getCnGroupName();
            }
            return "";
        }

        @Override
        public String getWarehouseComputeResourceName(ComputeResource computeResource) {
            String cgName = getComputeResourceName(computeResource);
            if (!cgName.isEmpty()) {
                return TEST_WH_NAME + "(" + cgName + ")";
            }
            return TEST_WH_NAME;
        }
    }

    private ConnectContext createContext(RecordingWarehouseManager whMgr) {
        ConnectContext ctx = new ConnectContext();
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.getSessionVariable().setWarehouseName(TEST_WH_NAME);
        UUID queryId = UUIDUtil.genUUID();
        ctx.setQueryId(queryId);
        ctx.setExecutionId(UUIDUtil.toTUniqueId(queryId));
        return ctx;
    }

    private QueryStatement newQueryStmt() {
        QueryStatement stmt = new QueryStatement(ValuesRelation.newDualRelation());
        stmt.setOrigStmt(new OriginStatement("SELECT 1", 0));
        return stmt;
    }

    private InsertStmt newInsertStmt() {
        InsertStmt stmt = new InsertStmt(
                new TableRef(QualifiedName.of(Lists.newArrayList("db", "tbl")), null, NodePosition.ZERO),
                new QueryStatement(ValuesRelation.newDualRelation()));
        stmt.setOrigStmt(new OriginStatement("INSERT INTO db.tbl VALUES (1)", 0));
        return stmt;
    }

    private SetStmt newSetStmt() {
        SetStmt stmt = new SetStmt(Collections.emptyList());
        stmt.setOrigStmt(new OriginStatement("SET query_timeout = 100", 0));
        return stmt;
    }

    private BeginStmt newBeginStmt() {
        BeginStmt stmt = new BeginStmt(NodePosition.ZERO);
        stmt.setOrigStmt(new OriginStatement("BEGIN", 0));
        return stmt;
    }

    private void mockSharedDataMode(boolean sharedData) {
        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return sharedData;
            }
        };
    }

    private void mockWarehouseManager(RecordingWarehouseManager whMgr) {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return whMgr;
            }

            @Mock
            public boolean isLeader() {
                return true;
            }
        };
    }

    @Test
    public void testPrepareComputeResourceForStatementResetsStatementScopedResource() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        mockWarehouseManager(whMgr);

        // (a) Initialized statement-scoped LazyComputeResource is reset for both isReadQuery=false and isReadQuery=true.
        for (boolean isReadQuery : new boolean[] {false, true}) {
            ConnectContext ctx = createContext(whMgr);
            LazyComputeResource lazy = LazyComputeResource.of(
                    TEST_WH_ID, () -> new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1"));
            assertEquals(BURST_WG_ID, lazy.getWorkerGroupId());
            assertTrue(lazy.isInitialized());
            assertTrue(lazy.isStatementScoped());

            ctx.setCurrentComputeResource(lazy);
            ctx.prepareComputeResourceForStatement(isReadQuery);
            assertNull(ctx.getCurrentComputeResourceNoAcquire(),
                    "Statement-scoped LazyComputeResource must be reset for isReadQuery=" + isReadQuery);
        }
    }

    @Test
    public void testPrepareComputeResourceForStatementStockMultiAndSingleCNGroup() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        mockWarehouseManager(whMgr);

        // (b) Stock LazyComputeResource is reset when isReadQuery=true && hasMultipleCNGroups=true.
        whMgr.setMultipleCNGroups(true);
        ConnectContext multiReadCtx = createContext(whMgr);
        LazyComputeResource stockForMultiRead =
                LazyComputeResource.of(TEST_WH_ID, () -> WarehouseComputeResource.of(TEST_WH_ID));
        stockForMultiRead.get();
        multiReadCtx.setCurrentComputeResource(stockForMultiRead);
        multiReadCtx.prepareComputeResourceForStatement(true);
        assertNull(multiReadCtx.getCurrentComputeResourceNoAcquire());

        // Stock LazyComputeResource is preserved when isReadQuery=false even if hasMultipleCNGroups=true.
        ConnectContext multiWriteCtx = createContext(whMgr);
        LazyComputeResource stockForMultiWrite =
                LazyComputeResource.of(TEST_WH_ID, () -> WarehouseComputeResource.of(TEST_WH_ID));
        stockForMultiWrite.get();
        multiWriteCtx.setCurrentComputeResource(stockForMultiWrite);
        multiWriteCtx.prepareComputeResourceForStatement(false);
        assertSame(stockForMultiWrite, multiWriteCtx.getCurrentComputeResourceNoAcquire());

        // (c) Stock LazyComputeResource is preserved when hasMultipleCNGroups=false (both read and non-read).
        whMgr.setMultipleCNGroups(false);
        for (boolean isReadQuery : new boolean[] {false, true}) {
            ConnectContext singleCtx = createContext(whMgr);
            LazyComputeResource stockForSingle =
                    LazyComputeResource.of(TEST_WH_ID, () -> WarehouseComputeResource.of(TEST_WH_ID));
            stockForSingle.get();
            singleCtx.setCurrentComputeResource(stockForSingle);
            singleCtx.prepareComputeResourceForStatement(isReadQuery);
            assertSame(stockForSingle, singleCtx.getCurrentComputeResourceNoAcquire(),
                    "Single-CNGroup stock LazyComputeResource must stay cached for isReadQuery=" + isReadQuery);
        }
    }

    @Test
    public void testPrepareComputeResourceForStatementPreservesRawAndUninitializedResources() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        // (d1) Raw non-LazyComputeResource (stock and statement-scoped) must never be reset.
        ComputeResource rawStock = WarehouseComputeResource.of(TEST_WH_ID);
        ComputeResource rawScoped = new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1");
        for (ComputeResource raw : new ComputeResource[] {rawStock, rawScoped}) {
            for (boolean isReadQuery : new boolean[] {false, true}) {
                ConnectContext ctx = createContext(whMgr);
                ctx.setCurrentComputeResource(raw);
                ctx.prepareComputeResourceForStatement(isReadQuery);
                assertSame(raw, ctx.getCurrentComputeResourceNoAcquire());
            }
        }

        // (d2) Manual uninitialized LazyComputeResource (set via setCurrentComputeResource, so
        // computeResourceOwnerExecutor == null) must never be reset or materialized even when
        // the context moves to a new executor.
        AtomicInteger supplierInvocations = new AtomicInteger(0);
        for (boolean isReadQuery : new boolean[] {false, true}) {
            ConnectContext ctx = createContext(whMgr);
            ctx.setExecutor(new StmtExecutor(ctx, newBeginStmt()));
            // Seed an acquired resource first to ensure setCurrentComputeResource clears owner executor.
            ctx.getCurrentComputeResource();
            LazyComputeResource uninit = LazyComputeResource.of(TEST_WH_ID, () -> {
                supplierInvocations.incrementAndGet();
                return new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1");
            });
            ctx.setCurrentComputeResource(uninit);
            ctx.setExecutor(new StmtExecutor(ctx, newQueryStmt()));
            ctx.prepareComputeResourceForStatement(isReadQuery);
            assertSame(uninit, ctx.getCurrentComputeResourceNoAcquire());
            assertFalse(uninit.isInitialized());
        }
        assertEquals(0, supplierInvocations.get());
    }

    @Test
    public void testPrepareComputeResourceForStatementNoOpInSharedNothingMode() {
        mockSharedDataMode(false);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);
        LazyComputeResource lazy = LazyComputeResource.of(
                TEST_WH_ID, () -> new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1"));
        lazy.get();
        ctx.setCurrentComputeResource(lazy);
        ctx.prepareComputeResourceForStatement(true);
        assertSame(lazy, Deencapsulation.getField(ctx, "computeResource"));
    }

    @Test
    public void testLazySupplierReadsContextExecutorOnWorkerThreadAndSetsIntent() throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        mockWarehouseManager(whMgr);

        ExecutorService workerPool = Executors.newSingleThreadExecutor();
        try {
            // 1. User QueryStatement -> Intent.READ_QUERY + explicit ConnectContext on worker thread
            ConnectContext userCtx = createContext(whMgr);
            StmtExecutor userExec = new StmtExecutor(userCtx, newQueryStmt());
            assertFalse(userExec.isInternalStmt());
            userCtx.setExecutor(userExec);
            CRAcquireContext userAcquire = materializeOnWorkerThread(workerPool, userCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.READ_QUERY, userAcquire.getIntent());
            assertSame(userCtx, userAcquire.getConnectContext());

            // 2. Internal executor -> Intent.DEFAULT + null ConnectContext
            ConnectContext internalCtx = createContext(whMgr);
            StmtExecutor internalExec = StmtExecutor.newInternalExecutor(internalCtx, newQueryStmt());
            assertTrue(internalExec.isInternalStmt());
            internalCtx.setExecutor(internalExec);
            CRAcquireContext internalAcquire = materializeOnWorkerThread(workerPool, internalCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, internalAcquire.getIntent());
            assertNull(internalAcquire.getConnectContext());

            // 3. isStatisticsJob and isStatisticsContext -> Intent.DEFAULT + null ConnectContext
            ConnectContext statsJobCtx = createContext(whMgr);
            statsJobCtx.setStatisticsJob(true);
            statsJobCtx.setExecutor(new StmtExecutor(statsJobCtx, newQueryStmt()));
            CRAcquireContext statsJobAcquire = materializeOnWorkerThread(workerPool, statsJobCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, statsJobAcquire.getIntent());
            assertNull(statsJobAcquire.getConnectContext());

            ConnectContext statsCtx = createContext(whMgr);
            statsCtx.setStatisticsContext(true);
            statsCtx.setExecutor(new StmtExecutor(statsCtx, newQueryStmt()));
            CRAcquireContext statsCtxAcquire = materializeOnWorkerThread(workerPool, statsCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, statsCtxAcquire.getIntent());
            assertNull(statsCtxAcquire.getConnectContext());

            // 4. isStatisticsConnection -> Intent.DEFAULT + null ConnectContext
            ConnectContext statsConnCtx = createContext(whMgr);
            statsConnCtx.setStatisticsConnection(true);
            statsConnCtx.setExecutor(new StmtExecutor(statsConnCtx, newQueryStmt()));
            CRAcquireContext statsConnAcquire = materializeOnWorkerThread(workerPool, statsConnCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, statsConnAcquire.getIntent());
            assertNull(statsConnAcquire.getConnectContext());

            // 5. isMetadataContext -> Intent.DEFAULT + null ConnectContext
            ConnectContext metadataCtx = createContext(whMgr);
            metadataCtx.setMetadataContext(true);
            metadataCtx.setExecutor(new StmtExecutor(metadataCtx, newQueryStmt()));
            CRAcquireContext metadataAcquire = materializeOnWorkerThread(workerPool, metadataCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, metadataAcquire.getIntent());
            assertNull(metadataAcquire.getConnectContext());

            // 6. InsertStmt -> Intent.DEFAULT + null ConnectContext
            ConnectContext insertCtx = createContext(whMgr);
            insertCtx.setExecutor(new StmtExecutor(insertCtx, newInsertStmt()));
            CRAcquireContext insertAcquire = materializeOnWorkerThread(workerPool, insertCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, insertAcquire.getIntent());
            assertNull(insertAcquire.getConnectContext());

            // 7. SetStmt -> Intent.DEFAULT + null ConnectContext
            ConnectContext setCtx = createContext(whMgr);
            setCtx.setExecutor(new StmtExecutor(setCtx, newSetStmt()));
            CRAcquireContext setAcquire = materializeOnWorkerThread(workerPool, setCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, setAcquire.getIntent());
            assertNull(setAcquire.getConnectContext());

            // 8. Null executor -> Intent.DEFAULT + null ConnectContext
            ConnectContext noExecCtx = createContext(whMgr);
            noExecCtx.setExecutor(null);
            CRAcquireContext noExecAcquire = materializeOnWorkerThread(workerPool, noExecCtx, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, noExecAcquire.getIntent());
            assertNull(noExecAcquire.getConnectContext());
        } finally {
            workerPool.shutdownNow();
        }
    }

    private CRAcquireContext materializeOnWorkerThread(ExecutorService workerPool, ConnectContext ctx,
                                                       RecordingWarehouseManager whMgr) throws Exception {
        int beforeSize = whMgr.getAcquireContexts().size();
        ComputeResource lazy = ctx.getCurrentComputeResource();
        assertTrue(lazy instanceof LazyComputeResource);
        assertFalse(((LazyComputeResource) lazy).isInitialized());

        AtomicBoolean threadLocalWasNull = new AtomicBoolean(false);
        Future<?> future = workerPool.submit(() -> {
            ConnectContext.remove();
            threadLocalWasNull.set(ConnectContext.get() == null);
            lazy.getWorkerGroupId();
        });
        future.get();
        assertTrue(threadLocalWasNull.get(), "Worker thread must have ConnectContext.get() == null");
        assertEquals(beforeSize + 1, whMgr.getAcquireContexts().size());
        return whMgr.getAcquireContexts().get(beforeSize);
    }

    @Test
    public void testExecutePreservesBurstResourceForAuditAndReleasesInFlightAndResetsOnNextStmt() throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);
        ctx.getSessionVariable().setEnableConstantExecuteInFE(false);
        Deencapsulation.setField(ctx.getSessionVariable(), "enableExecutionOnly", true);
        QueryStatement selectStmt = newQueryStmt();
        StmtExecutor selectExecutor = new StmtExecutor(ctx, selectStmt);
        selectExecutor.setProxy();
        ctx.setExecutor(selectExecutor);

        ExecPlan mockPlan = Mockito.mock(ExecPlan.class);
        Mockito.when(mockPlan.getFragments()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getScanNodes()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getDescTbl()).thenReturn(new DescriptorTable());
        Mockito.when(mockPlan.getColNames()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getOutputExprs()).thenReturn(new ArrayList<>());

        DefaultCoordinator mockCoord = Mockito.mock(DefaultCoordinator.class);
        RowBatch eosBatch = new RowBatch();
        eosBatch.setEos(true);
        Mockito.when(mockCoord.getNext()).thenReturn(eosBatch);
        Mockito.when(mockCoord.getExecStatus()).thenReturn(Status.OK);

        AtomicReference<ComputeResource> resourceSeenAtSetPlan = new AtomicReference<>();
        new MockUp<StatementPlanner>() {
            @Mock
            public ExecPlan plan(StatementBase stmt, ConnectContext session) {
                if (stmt instanceof QueryStatement) {
                    // Materialize compute resource during planning just like JobSpec/ScanNode
                    ComputeResource cr = session.getCurrentComputeResource();
                    cr.getWorkerGroupId();
                    return mockPlan;
                }
                resourceSeenAtSetPlan.set(session.getCurrentComputeResourceNoAcquire());
                return null;
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context,
                                                           List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes,
                                                           TDescriptorTable descTable,
                                                           ExecPlan execPlan) {
                return mockCoord;
            }
        };

        // 1. Run SELECT -> acquires statement-scoped resource.
        selectExecutor.execute();
        assertFalse(ctx.getState().isError(), "SELECT should succeed: " + ctx.getState().getErrorMessage());

        // After execute() returns, resource is STILL readable for ConnectProcessor.auditAfterExec().
        ComputeResource afterSelect = ctx.getCurrentComputeResourceNoAcquire();
        assertNotNull(afterSelect);
        assertTrue(afterSelect instanceof LazyComputeResource);
        assertTrue(afterSelect.isStatementScoped());
        assertEquals(BURST_WG_ID, afterSelect.getWorkerGroupId());

        // releaseInFlightComputeResource(ctx) WAS invoked in finally.
        assertEquals(1, whMgr.getReleasedContexts().size());
        assertSame(ctx, whMgr.getReleasedContexts().get(0));

        // 2. Run SET statement (where skipRestore == true) on the same pooled connection.
        //    Start-of-statement prepareComputeResourceForStatement must reset the burst resource,
        //    and finally must STILL call releaseInFlightComputeResource unconditionally.
        SetStmt setStmt = newSetStmt();
        StmtExecutor setExecutor = new StmtExecutor(ctx, setStmt);
        ctx.setExecutor(setExecutor);

        resourceSeenAtSetPlan.set(afterSelect);
        AtomicReference<ComputeResource> resourceSeenDuringSet = new AtomicReference<>(afterSelect);
        new MockUp<SetExecutor>() {
            @Mock
            public void execute() {
                resourceSeenDuringSet.set(ctx.getCurrentComputeResourceNoAcquire());
            }
        };

        setExecutor.execute();

        assertEquals(QueryState.MysqlStateType.OK, ctx.getState().getStateType());
        assertNull(resourceSeenAtSetPlan.get(),
                "Statement-scoped resource must be reset at top of execute() before planning SET");
        assertNull(resourceSeenDuringSet.get(),
                "Statement-scoped resource must be reset before SET executes on the same pooled connection");
        assertNull(ctx.getCurrentComputeResourceNoAcquire());
        assertEquals(2, whMgr.getReleasedContexts().size());
        assertSame(ctx, whMgr.getReleasedContexts().get(1));

        // 3. Seed an initialized stock LazyComputeResource (simulating a preceding INSERT/SHOW),
        //    then run SELECT on the same multi-CNGroup pooled connection:
        //    prepareComputeResourceForStatement(true) must reset the stock resource so SELECT can burst.
        LazyComputeResource stockAfterInsert =
                LazyComputeResource.of(TEST_WH_ID, () -> WarehouseComputeResource.of(TEST_WH_ID));
        stockAfterInsert.get();
        ctx.setCurrentComputeResource(stockAfterInsert);

        int acquiresBeforeSecondSelect = whMgr.getAcquireContexts().size();
        StmtExecutor secondSelectExecutor = new StmtExecutor(ctx, newQueryStmt());
        secondSelectExecutor.setProxy();
        ctx.setExecutor(secondSelectExecutor);
        secondSelectExecutor.execute();
        assertFalse(ctx.getState().isError(), "Second SELECT should succeed: " + ctx.getState().getErrorMessage());
        assertEquals(acquiresBeforeSecondSelect + 1, whMgr.getAcquireContexts().size());
        assertEquals(CRAcquireContext.Intent.READ_QUERY,
                whMgr.getAcquireContexts().get(acquiresBeforeSecondSelect).getIntent());
        assertTrue(ctx.getCurrentComputeResourceNoAcquire().isStatementScoped());
        assertEquals(3, whMgr.getReleasedContexts().size());
    }

    @Test
    public void testExecuteReleasesInFlightOnPlanningException() throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);
        StmtExecutor executor = new StmtExecutor(ctx, newQueryStmt());
        ctx.setExecutor(executor);

        new MockUp<StatementPlanner>() {
            @Mock
            public ExecPlan plan(StatementBase stmt, ConnectContext session) {
                session.getCurrentComputeResource().getWorkerGroupId();
                throw new RuntimeException("simulated planning failure");
            }
        };

        executor.execute();

        assertTrue(ctx.getState().isError());
        assertTrue(ctx.getState().getErrorMessage().contains("simulated planning failure"),
                "Unexpected error: " + ctx.getState().getErrorMessage());
        assertEquals(1, whMgr.getReleasedContexts().size());
        assertSame(ctx, whMgr.getReleasedContexts().get(0));
    }

    @Test
    public void testExecuteStmtWithExecPlanAndResultConsumerReleaseInFlightInFinally() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);
        StmtExecutor executor = new StmtExecutor(ctx, newQueryStmt());
        ctx.setExecutor(executor);

        ExecPlan mockPlan = Mockito.mock(ExecPlan.class);
        Mockito.when(mockPlan.getScanNodes()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getFragments()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getDescTbl()).thenReturn(new DescriptorTable());

        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context,
                                                           List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes,
                                                           TDescriptorTable descTable,
                                                           ExecPlan execPlan) {
                throw new RuntimeException("simulated coordinator creation failure");
            }
        };

        // executeStmtWithExecPlan defensive release in finally
        executor.executeStmtWithExecPlan(ctx, mockPlan);
        assertEquals(1, whMgr.getReleasedContexts().size());
        assertSame(ctx, whMgr.getReleasedContexts().get(0));

        // executeStmtWithResultConsumer defensive release in finally
        List<TResultBatch> received = new ArrayList<>();
        executor.executeStmtWithResultConsumer(ctx, mockPlan, received::add);
        assertEquals(2, whMgr.getReleasedContexts().size());
        assertSame(ctx, whMgr.getReleasedContexts().get(1));
    }

    @Test
    public void testBuildTopLevelProfileUsesNoAcquireAndDoesNotReacquireWhenNotRunning() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);
        QueryStatement stmt = newQueryStmt();
        StmtExecutor executor = new StmtExecutor(ctx, stmt);
        ctx.setExecutor(executor);

        // Set an initialized statement-scoped resource, then mark state as EOF (isRunning == false)
        // and mark the resource unavailable (which getCurrentComputeResource() would re-acquire!).
        LazyComputeResource lazy = LazyComputeResource.of(
                TEST_WH_ID, () -> new StatementScopedResource(TEST_WH_ID, BURST_WG_ID, "cg_burst_1"));
        lazy.get();
        ctx.setCurrentComputeResource(lazy);
        ctx.getState().setEof();
        assertFalse(ctx.getState().isRunning());
        whMgr.setResourceAvailable(false);

        int acquiresBefore = whMgr.getAcquireCount();
        RuntimeProfile profile = Deencapsulation.invoke(executor, "buildTopLevelProfile");
        assertEquals(acquiresBefore, whMgr.getAcquireCount(),
                "buildTopLevelProfile must not trigger compute resource re-acquisition");

        RuntimeProfile summary = profile.getChild("Summary");
        assertNotNull(summary);
        assertEquals(TEST_WH_NAME + "(cg_burst_1)", summary.getInfoString(ProfileManager.WAREHOUSE_CNGROUP));

        // When current compute resource is null, fall back to warehouse name without acquiring.
        ctx.resetComputeResource();
        RuntimeProfile fallbackProfile = Deencapsulation.invoke(executor, "buildTopLevelProfile");
        assertEquals(acquiresBefore, whMgr.getAcquireCount(),
                "buildTopLevelProfile must not acquire when compute resource is null");
        RuntimeProfile fallbackSummary = fallbackProfile.getChild("Summary");
        assertNotNull(fallbackSummary);
        assertEquals(TEST_WH_NAME, fallbackSummary.getInfoString(ProfileManager.WAREHOUSE_CNGROUP));
    }

    @Test
    public void testExecuteResetsStaleStatisticsJobWhilePreservingStatisticsContext() throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ExecPlan mockPlan = Mockito.mock(ExecPlan.class);
        Mockito.when(mockPlan.getFragments()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getScanNodes()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getDescTbl()).thenReturn(new DescriptorTable());
        Mockito.when(mockPlan.getColNames()).thenReturn(new ArrayList<>());
        Mockito.when(mockPlan.getOutputExprs()).thenReturn(new ArrayList<>());

        DefaultCoordinator mockCoord = Mockito.mock(DefaultCoordinator.class);
        RowBatch eosBatch = new RowBatch();
        eosBatch.setEos(true);
        Mockito.when(mockCoord.getNext()).thenReturn(eosBatch);
        Mockito.when(mockCoord.getExecStatus()).thenReturn(Status.OK);

        AtomicBoolean isStatsJobDuringPlan = new AtomicBoolean(true);
        new MockUp<StatementPlanner>() {
            @Mock
            public ExecPlan plan(StatementBase stmt, ConnectContext session) {
                isStatsJobDuringPlan.set(session.isStatisticsJob());
                session.getCurrentComputeResource().getWorkerGroupId();
                return mockPlan;
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createQueryScheduler(ConnectContext context,
                                                           List<PlanFragment> fragments,
                                                           List<ScanNode> scanNodes,
                                                           TDescriptorTable descTable,
                                                           ExecPlan execPlan) {
                return mockCoord;
            }
        };

        // Case 1: Stale isStatisticsJob=true left on a pooled user connection by an earlier _statistics_.* query
        // must be reset at the top of execute() before planning and compute-resource acquisition.
        ConnectContext userCtx = createContext(whMgr);
        userCtx.getSessionVariable().setEnableConstantExecuteInFE(false);
        Deencapsulation.setField(userCtx.getSessionVariable(), "enableExecutionOnly", true);
        userCtx.setStatisticsJob(true);
        assertTrue(userCtx.isStatisticsJob());

        StmtExecutor userExec = new StmtExecutor(userCtx, newQueryStmt());
        userExec.setProxy();
        userCtx.setExecutor(userExec);
        userExec.execute();

        assertFalse(userCtx.getState().isError(), "SELECT should succeed: " + userCtx.getState().getErrorMessage());
        assertFalse(isStatsJobDuringPlan.get(),
                "Stale isStatisticsJob must be reset before StatementPlanner.plan()");
        assertFalse(userCtx.isStatisticsJob());
        assertEquals(1, whMgr.getAcquireContexts().size());
        assertEquals(CRAcquireContext.Intent.READ_QUERY, whMgr.getAcquireContexts().get(0).getIntent());

        // Case 2: isStatisticsContext=true (and isStatisticsConnection=true) must NOT be cleared by execute().
        ConnectContext statsCtx = createContext(whMgr);
        statsCtx.getSessionVariable().setEnableConstantExecuteInFE(false);
        Deencapsulation.setField(statsCtx.getSessionVariable(), "enableExecutionOnly", true);
        statsCtx.setStatisticsContext(true);
        statsCtx.setStatisticsJob(true);
        statsCtx.setStatisticsConnection(true);

        isStatsJobDuringPlan.set(false);
        StmtExecutor statsExec = new StmtExecutor(statsCtx, newQueryStmt());
        statsExec.setProxy();
        statsCtx.setExecutor(statsExec);
        statsExec.execute();

        assertFalse(statsCtx.getState().isError(), "Stats SELECT should succeed: " + statsCtx.getState().getErrorMessage());
        assertTrue(isStatsJobDuringPlan.get(),
                "isStatisticsContext must keep isStatisticsJob() == true during planning");
        assertTrue(statsCtx.isStatisticsJob());
        assertTrue((Boolean) Deencapsulation.getField(statsCtx, "isStatisticsContext"));
        assertTrue(statsCtx.isStatisticsConnection());
        assertEquals(2, whMgr.getAcquireContexts().size());
        assertEquals(CRAcquireContext.Intent.DEFAULT, whMgr.getAcquireContexts().get(1).getIntent());
    }

    @Test
    public void testBeginUninitializedResourceIsSeveredBeforeSelectAndMaterializesAsDefault() {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ConnectContext ctx = createContext(whMgr);

        // 1. BEGIN creates an uninitialized LazyComputeResource stored on TransactionState.
        StmtExecutor beginExec = new StmtExecutor(ctx, newBeginStmt());
        ctx.setExecutor(beginExec);
        ComputeResource rawTxnResource = ctx.getCurrentComputeResource();
        assertTrue(rawTxnResource instanceof LazyComputeResource);
        LazyComputeResource txnResource = (LazyComputeResource) rawTxnResource;
        assertFalse(txnResource.isInitialized());
        assertEquals(0, whMgr.getAcquireCount());

        // 2. Subsequent SELECT runs prepareComputeResourceForStatement(true) with a new executor:
        //    it must sever the cross-statement alias WITHOUT materializing txnResource.
        StmtExecutor selectExec = new StmtExecutor(ctx, newQueryStmt());
        ctx.setExecutor(selectExec);
        ctx.prepareComputeResourceForStatement(true);
        assertNull(ctx.getCurrentComputeResourceNoAcquire(),
                "prepareComputeResourceForStatement must sever uninitialized LazyComputeResource from prior executor");
        assertFalse(txnResource.isInitialized(),
                "Severing the alias must not materialize BEGIN's LazyComputeResource");
        assertEquals(0, whMgr.getAcquireCount());

        // 3. SELECT acquires a fresh LazyComputeResource that materializes with Intent.READ_QUERY + ctx.
        ComputeResource rawSelectResource = ctx.getCurrentComputeResource();
        assertTrue(rawSelectResource instanceof LazyComputeResource);
        LazyComputeResource selectResource = (LazyComputeResource) rawSelectResource;
        assertNotSame(txnResource, selectResource);
        selectResource.get();
        assertEquals(1, whMgr.getAcquireContexts().size());
        CRAcquireContext selectAcquire = whMgr.getAcquireContexts().get(0);
        assertEquals(CRAcquireContext.Intent.READ_QUERY, selectAcquire.getIntent());
        assertSame(ctx, selectAcquire.getConnectContext());

        // 4. Later materializing BEGIN's txnResource (even while ctx.executor is still selectExec!)
        //    must pass Intent.DEFAULT and connectContext == null.
        txnResource.get();
        assertEquals(2, whMgr.getAcquireContexts().size());
        CRAcquireContext txnAcquire = whMgr.getAcquireContexts().get(1);
        assertEquals(CRAcquireContext.Intent.DEFAULT, txnAcquire.getIntent());
        assertNull(txnAcquire.getConnectContext());
    }

    @Test
    public void testExplicitTxnSelectUsesDefaultIntentAndNullConnectContext() throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ExecutorService workerPool = Executors.newSingleThreadExecutor();
        try {
            // Case A: txnId already non-zero when SELECT creates its LazyComputeResource.
            ConnectContext ctxInTxn = createContext(whMgr);
            ctxInTxn.setTxnId(99L);
            ctxInTxn.setExecutor(new StmtExecutor(ctxInTxn, newQueryStmt()));
            CRAcquireContext acquireInTxn = materializeOnWorkerThread(workerPool, ctxInTxn, whMgr);
            assertEquals(CRAcquireContext.Intent.DEFAULT, acquireInTxn.getIntent());
            assertNull(acquireInTxn.getConnectContext());

            // Case B: txnId set to non-zero before wrapper creation, then cleared before materialization.
            // inExplicitTxn captured at wrapper-creation time must still force Intent.DEFAULT + null ctx.
            ConnectContext ctxClearedTxn = createContext(whMgr);
            ctxClearedTxn.setTxnId(99L);
            ctxClearedTxn.setExecutor(new StmtExecutor(ctxClearedTxn, newQueryStmt()));
            LazyComputeResource lazyCapturedTxn = (LazyComputeResource) ctxClearedTxn.getCurrentComputeResource();
            assertFalse(lazyCapturedTxn.isInitialized());
            ctxClearedTxn.setTxnId(0L);
            int beforeB = whMgr.getAcquireContexts().size();
            lazyCapturedTxn.get();
            assertEquals(beforeB + 1, whMgr.getAcquireContexts().size());
            CRAcquireContext acquireCapturedTxn = whMgr.getAcquireContexts().get(beforeB);
            assertEquals(CRAcquireContext.Intent.DEFAULT, acquireCapturedTxn.getIntent());
            assertNull(acquireCapturedTxn.getConnectContext());

            // Case C: txnId becomes non-zero after wrapper creation but before materialization.
            ConnectContext ctxEnteredTxnLater = createContext(whMgr);
            ctxEnteredTxnLater.setExecutor(new StmtExecutor(ctxEnteredTxnLater, newQueryStmt()));
            LazyComputeResource lazyBeforeTxn = (LazyComputeResource) ctxEnteredTxnLater.getCurrentComputeResource();
            assertFalse(lazyBeforeTxn.isInitialized());
            ctxEnteredTxnLater.setTxnId(100L);
            int beforeC = whMgr.getAcquireContexts().size();
            lazyBeforeTxn.get();
            assertEquals(beforeC + 1, whMgr.getAcquireContexts().size());
            CRAcquireContext acquireEnteredTxnLater = whMgr.getAcquireContexts().get(beforeC);
            assertEquals(CRAcquireContext.Intent.DEFAULT, acquireEnteredTxnLater.getIntent());
            assertNull(acquireEnteredTxnLater.getConnectContext());
        } finally {
            workerPool.shutdownNow();
        }
    }

    @Test
    public void testBackgroundMaterializationAfterExecutorChangesUsesDefaultIntentAndNullConnectContext()
            throws Exception {
        mockSharedDataMode(true);
        RecordingWarehouseManager whMgr = new RecordingWarehouseManager();
        whMgr.setMultipleCNGroups(true);
        mockWarehouseManager(whMgr);

        ExecutorService workerPool = Executors.newSingleThreadExecutor();
        try {
            ConnectContext ctx = createContext(whMgr);
            StmtExecutor firstSelectExec = new StmtExecutor(ctx, newQueryStmt());
            ctx.setExecutor(firstSelectExec);
            LazyComputeResource firstSelectResource = (LazyComputeResource) ctx.getCurrentComputeResource();
            assertFalse(firstSelectResource.isInitialized());

            // Connection moves on to another user SELECT statement.
            StmtExecutor secondSelectExec = new StmtExecutor(ctx, newQueryStmt());
            ctx.setExecutor(secondSelectExec);
            ctx.prepareComputeResourceForStatement(true);
            assertNull(ctx.getCurrentComputeResourceNoAcquire());
            assertFalse(firstSelectResource.isInitialized());

            // A background thread materializes the stale LazyComputeResource from the earlier SELECT
            // while ctx.executor points to the newer user QueryStatement.
            Future<?> future = workerPool.submit(() -> {
                ConnectContext.remove();
                firstSelectResource.get();
            });
            future.get();

            assertEquals(1, whMgr.getAcquireContexts().size());
            CRAcquireContext bgAcquire = whMgr.getAcquireContexts().get(0);
            assertEquals(CRAcquireContext.Intent.DEFAULT, bgAcquire.getIntent());
            assertNull(bgAcquire.getConnectContext());
        } finally {
            workerPool.shutdownNow();
        }
    }
}
