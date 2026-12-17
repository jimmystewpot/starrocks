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

package com.starrocks.qe.scheduler.slot;

import com.starrocks.common.Config;
import com.starrocks.common.ConfigBase;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.thrift.TCNGroupLoadInfo;
import com.starrocks.thrift.TGetWarehousesRequest;
import com.starrocks.thrift.TResourceLogicalSlot;
import com.starrocks.thrift.TWarehouseInfo;
import com.starrocks.utframe.UtFrameUtils.PseudoImage;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.CRAcquireStrategy;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.LazyComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MultiCNGroupCoreSeamsTest {

    @Test
    public void testLogicalSlotWorkerGroupIdThriftRoundTrip() throws Exception {
        LogicalSlot defaultSlot = new LogicalSlot(UUIDUtil.genTUniqueId(), "fe1", 10L,
                LogicalSlot.ABSENT_GROUP_ID, 2, 1000L, 2000L, 500L, 4, 8);
        assertEquals(LogicalSlot.ABSENT_WORKER_GROUP_ID, defaultSlot.getWorkerGroupId());
        assertEquals(-1L, LogicalSlot.ABSENT_WORKER_GROUP_ID);

        TResourceLogicalSlot defaultThrift = defaultSlot.toThrift();
        assertFalse(defaultThrift.isSetWorker_group_id());
        LogicalSlot restoredDefault = LogicalSlot.fromThrift(defaultThrift);
        assertEquals(LogicalSlot.ABSENT_WORKER_GROUP_ID, restoredDefault.getWorkerGroupId());

        LogicalSlot burstSlot = new LogicalSlot(UUIDUtil.genTUniqueId(), "fe1", 10L,
                LogicalSlot.ABSENT_GROUP_ID, 2, 1000L, 2000L, 500L, 4, 8);
        burstSlot.setWorkerGroupId(42L);
        assertEquals(42L, burstSlot.getWorkerGroupId());
        assertTrue(burstSlot.toString().contains("workerGroupId=42"));

        TResourceLogicalSlot burstThrift = burstSlot.toThrift();
        assertTrue(burstThrift.isSetWorker_group_id());
        assertEquals(42L, burstThrift.getWorker_group_id());

        byte[] bytes = new TSerializer().serialize(burstThrift);
        TResourceLogicalSlot deserialized = new TResourceLogicalSlot();
        new TDeserializer().deserialize(deserialized, bytes);
        assertTrue(deserialized.isSetWorker_group_id());
        assertEquals(42L, deserialized.getWorker_group_id());

        LogicalSlot restoredBurst = LogicalSlot.fromThrift(deserialized);
        assertEquals(42L, restoredBurst.getWorkerGroupId());
    }

    @Test
    public void testThriftCNGroupLoadInfoAndWarehouseWireRoundTrip() throws Exception {
        TCNGroupLoadInfo loadInfo = new TCNGroupLoadInfo();
        loadInfo.setCngroup_id(101L);
        loadInfo.setWorker_group_id(202L);
        loadInfo.setRunning_queries(5);
        loadInfo.setPending_queries(2);
        loadInfo.setConcurrency_limit(20);
        loadInfo.setMax_mem_used_pct(0.75);
        loadInfo.setMax_cpu_used_permille(650);
        loadInfo.setMemory_gate_blocked(true);
        loadInfo.setAlive_nodes(4);
        loadInfo.setAllocated_slots(12);
        loadInfo.setMax_slots(32);

        TWarehouseInfo whInfo = new TWarehouseInfo();
        whInfo.setId(10L);
        whInfo.setWarehouse("wh_bi");
        whInfo.setCngroup_loads(Collections.singletonList(loadInfo));

        byte[] whBytes = new TSerializer().serialize(whInfo);
        TWarehouseInfo restoredWh = new TWarehouseInfo();
        new TDeserializer().deserialize(restoredWh, whBytes);
        assertTrue(restoredWh.isSetCngroup_loads());
        assertEquals(1, restoredWh.getCngroup_loads().size());
        TCNGroupLoadInfo restoredLoad = restoredWh.getCngroup_loads().get(0);
        assertEquals(101L, restoredLoad.getCngroup_id());
        assertEquals(202L, restoredLoad.getWorker_group_id());
        assertEquals(5, restoredLoad.getRunning_queries());
        assertEquals(2, restoredLoad.getPending_queries());
        assertEquals(20, restoredLoad.getConcurrency_limit());
        assertEquals(0.75, restoredLoad.getMax_mem_used_pct(), 1e-9);
        assertEquals(650, restoredLoad.getMax_cpu_used_permille());
        assertTrue(restoredLoad.isMemory_gate_blocked());
        assertEquals(4, restoredLoad.getAlive_nodes());
        assertEquals(12, restoredLoad.getAllocated_slots());
        assertEquals(32, restoredLoad.getMax_slots());

        TGetWarehousesRequest req = new TGetWarehousesRequest();
        assertFalse(req.isSetCngroup_loads_only());
        req.setCngroup_loads_only(true);
        byte[] reqBytes = new TSerializer().serialize(req);
        TGetWarehousesRequest restoredReq = new TGetWarehousesRequest();
        new TDeserializer().deserialize(restoredReq, reqBytes);
        assertTrue(restoredReq.isSetCngroup_loads_only());
        assertTrue(restoredReq.isCngroup_loads_only());
    }

    @Test
    public void testLazyComputeResourceIsStatementScopedDoesNotMaterialize() {
        ComputeResource defaultResource = WarehouseComputeResource.of(10L);
        assertFalse(defaultResource.isStatementScoped());

        ComputeResource scopedResource = new ComputeResource() {
            @Override
            public long getWarehouseId() {
                return 10L;
            }

            @Override
            public long getWorkerGroupId() {
                return 99L;
            }

            @Override
            public boolean isStatementScoped() {
                return true;
            }
        };
        assertTrue(scopedResource.isStatementScoped());

        AtomicInteger scopedSupplierCalls = new AtomicInteger(0);
        LazyComputeResource lazyScoped = LazyComputeResource.of(10L, () -> {
            scopedSupplierCalls.incrementAndGet();
            return scopedResource;
        });

        assertFalse(lazyScoped.isInitialized());
        assertFalse(lazyScoped.isStatementScoped());
        assertEquals(0, scopedSupplierCalls.get());
        assertFalse(lazyScoped.isInitialized());

        assertSame(scopedResource, lazyScoped.get());
        assertTrue(lazyScoped.isInitialized());
        assertTrue(lazyScoped.isStatementScoped());
        assertEquals(1, scopedSupplierCalls.get());

        AtomicInteger nonScopedSupplierCalls = new AtomicInteger(0);
        LazyComputeResource lazyNonScoped = LazyComputeResource.of(10L, () -> {
            nonScopedSupplierCalls.incrementAndGet();
            return defaultResource;
        });
        assertFalse(lazyNonScoped.isStatementScoped());
        assertEquals(0, nonScopedSupplierCalls.get());
        assertSame(defaultResource, lazyNonScoped.get());
        assertFalse(lazyNonScoped.isStatementScoped());
        assertEquals(1, nonScopedSupplierCalls.get());
    }

    @Test
    public void testCRAcquireContextIntentAndConnectContext() {
        ComputeResource prev = WarehouseComputeResource.of(10L);

        CRAcquireContext defaultCtx1 = CRAcquireContext.of(10L);
        assertEquals(CRAcquireContext.Intent.DEFAULT, defaultCtx1.getIntent());
        assertNull(defaultCtx1.getConnectContext());

        CRAcquireContext defaultCtx2 = CRAcquireContext.of(10L, prev);
        assertEquals(CRAcquireContext.Intent.DEFAULT, defaultCtx2.getIntent());
        assertNull(defaultCtx2.getConnectContext());

        CRAcquireContext defaultCtx3 = CRAcquireContext.of(10L, CRAcquireStrategy.RANDOM, prev);
        assertEquals(CRAcquireContext.Intent.DEFAULT, defaultCtx3.getIntent());
        assertNull(defaultCtx3.getConnectContext());

        ConnectContext connectContext = new ConnectContext();
        CRAcquireContext readCtx1 = CRAcquireContext.of(10L, prev, CRAcquireContext.Intent.READ_QUERY, connectContext);
        assertEquals(10L, readCtx1.getWarehouseId());
        assertSame(prev, readCtx1.getPrevComputeResource());
        assertEquals(CRAcquireContext.Intent.READ_QUERY, readCtx1.getIntent());
        assertSame(connectContext, readCtx1.getConnectContext());

        CRAcquireContext readCtx2 = CRAcquireContext.of(
                10L, CRAcquireStrategy.RANDOM, prev, CRAcquireContext.Intent.READ_QUERY, connectContext);
        assertEquals(10L, readCtx2.getWarehouseId());
        assertEquals(CRAcquireStrategy.RANDOM, readCtx2.getStrategy());
        assertSame(prev, readCtx2.getPrevComputeResource());
        assertEquals(CRAcquireContext.Intent.READ_QUERY, readCtx2.getIntent());
        assertSame(connectContext, readCtx2.getConnectContext());

        CRAcquireContext nullIntentCtx = CRAcquireContext.of(10L, prev, null, connectContext);
        assertEquals(CRAcquireContext.Intent.DEFAULT, nullIntentCtx.getIntent());
        assertSame(connectContext, nullIntentCtx.getConnectContext());
    }

    @Test
    public void testGlobalVariableCngroupScheduleModeIsGlobalAndPersisted() throws Exception {
        Field field = GlobalVariable.class.getDeclaredField("cngroupScheduleMode");
        VariableMgr.VarAttr attr = field.getAnnotation(VariableMgr.VarAttr.class);
        assertNotNull(attr);
        assertEquals(GlobalVariable.CNGROUP_SCHEDULE_MODE, attr.name());
        assertEquals(VariableMgr.GLOBAL, attr.flag() & VariableMgr.GLOBAL);

        String originalMode = GlobalVariable.getCngroupScheduleMode();
        try {
            GlobalVariable.setCngroupScheduleMode("random");
            VariableMgr mgr = new VariableMgr();
            PseudoImage image = new PseudoImage();
            mgr.save(image.getImageWriter());

            GlobalVariable.setCngroupScheduleMode("standard");
            assertEquals("standard", GlobalVariable.getCngroupScheduleMode());

            VariableMgr restored = new VariableMgr();
            restored.load(image.getMetaBlockReader());
            assertEquals("random", GlobalVariable.getCngroupScheduleMode());
        } finally {
            GlobalVariable.setCngroupScheduleMode(originalMode);
        }
    }

    @Test
    public void testConfigMultiCNGroupDefaultsAndMutability() throws Exception {
        assertEquals(500L, Config.warehouse_cngroup_load_sync_interval_ms);
        assertEquals(5000L, Config.warehouse_cngroup_load_stale_ms);
        assertEquals(16, Config.warehouse_max_cngroups_per_warehouse);
        assertEquals(60L, Config.warehouse_cngroup_drain_quiet_sec);

        String[] fieldNames = {
                "warehouse_cngroup_load_sync_interval_ms",
                "warehouse_cngroup_load_stale_ms",
                "warehouse_max_cngroups_per_warehouse",
                "warehouse_cngroup_drain_quiet_sec"
        };
        for (String name : fieldNames) {
            Field field = Config.class.getDeclaredField(name);
            ConfigBase.ConfField confField = field.getAnnotation(ConfigBase.ConfField.class);
            assertNotNull(confField, "Missing @ConfField on " + name);
            assertTrue(confField.mutable(), "Expected mutable=true on " + name);
        }
    }

    @Test
    public void testWarehouseManagerDefaultSeams() {
        AtomicReference<CRAcquireContext> captured = new AtomicReference<>();
        ComputeResource expected = WarehouseComputeResource.of(10L);
        WarehouseManager manager = new WarehouseManager() {
            @Override
            public ComputeResource acquireComputeResource(CRAcquireContext acquireContext) {
                captured.set(acquireContext);
                return expected;
            }
        };

        assertFalse(manager.hasMultipleCNGroups(WarehouseManager.DEFAULT_WAREHOUSE_ID));
        ConnectContext ctx = new ConnectContext();
        manager.releaseInFlightComputeResource(ctx);

        new MockUp<RunMode>() {
            @Mock
            public boolean isSharedDataMode() {
                return true;
            }
        };

        ComputeResource prev = WarehouseComputeResource.of(10L);
        ComputeResource acquired = manager.acquireComputeResource(10L, prev, CRAcquireContext.Intent.READ_QUERY, ctx);
        assertSame(expected, acquired);
        assertNotNull(captured.get());
        assertEquals(10L, captured.get().getWarehouseId());
        assertSame(prev, captured.get().getPrevComputeResource());
        assertEquals(CRAcquireContext.Intent.READ_QUERY, captured.get().getIntent());
        assertSame(ctx, captured.get().getConnectContext());
    }
}
