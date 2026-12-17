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
import com.starrocks.extension.ExtensionContext;
import com.starrocks.extension.ExtensionManager;
import com.starrocks.extension.JarScanner;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.gson.IGsonBuilderFactory;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.warehouse.Warehouse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies enabled-mode extension bootstrap in a dedicated fresh JVM ({@code reuseForks=false})
 * before {@link GsonUtils} or {@link ExtensionManager} is initialized.
 */
public class MultiWarehouseExtensionEnabledTest {
    private boolean prevEnableMultiWarehouse;

    @BeforeEach
    public void setUp() {
        prevEnableMultiWarehouse = Config.enable_multi_warehouse;
    }

    @AfterEach
    public void tearDown() {
        Config.enable_multi_warehouse = prevEnableMultiWarehouse;
    }

    @Test
    public void testEnabledFlagRegistersAllCapabilitiesAndJarScannerDiscovery(@TempDir Path tempDir)
            throws Exception {
        Config.enable_multi_warehouse = true;

        // 1. JarScanner ignores non-ext.jar and discovers *ext.jar
        Path nonExtJar = tempDir.resolve("fe-ext-warehouse-main.jar");
        writeExtensionClassJar(nonExtJar);
        JarScanner scanner = new JarScanner();
        assertThat(scanner.scanJarDirectory(tempDir.toString())).isEmpty();

        Path extJar = tempDir.resolve("starrocks-warehouse-ext.jar");
        Files.move(nonExtJar, extJar);
        Set<Class<?>> discovered = scanner.scanJarDirectory(tempDir.toString());
        assertThat(discovered).hasSize(1);
        assertThat(discovered.iterator().next().getName()).isEqualTo(MultiWarehouseExtension.class.getName());

        // 2. Boot order: loadExtensionsFromDir BEFORE GsonUtils.GSON initializes
        ExtensionManager.getInstance().loadExtensionsFromDir(tempDir.toString());

        assertThat(ExtensionManager.getComponent(IGsonBuilderFactory.class))
                .isInstanceOf(MultiWarehouseGsonBuilderFactory.class);
        CNGroupLoadSyncDaemon syncDaemon = ExtensionManager.getComponent(CNGroupLoadSyncDaemon.class);
        assertThat(syncDaemon).isNotNull();

        WarehouseManager warehouseManager = ExtensionManager.getComponent(WarehouseManager.class);
        assertThat(warehouseManager).isInstanceOf(MultiWarehouseManager.class);
        assertThat(warehouseManager.getComputeResourceProvider())
                .isInstanceOf(MultiWarehouseComputeResourceProvider.class);
        MultiWarehouseComputeResourceProvider provider =
                (MultiWarehouseComputeResourceProvider) warehouseManager.getComputeResourceProvider();
        assertThat(provider.getLoadSyncDaemon()).isSameAs(syncDaemon);

        BaseSlotManager slotManagerComponent = ExtensionManager.getComponent(BaseSlotManager.class);
        assertThat(slotManagerComponent).isInstanceOf(MultiWarehouseSlotManager.class);
        MultiWarehouseSlotManager slotManager = (MultiWarehouseSlotManager) slotManagerComponent;

        // Checkpoint thread must skip starting CNGroupLoadSyncDaemon
        GlobalStateMgr mockGsm = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(mockGsm.isLeader()).thenReturn(false);
        Mockito.when(mockGsm.isReady()).thenReturn(false);
        Mockito.when(mockGsm.getWarehouseMgr()).thenReturn(warehouseManager);
        try (MockedStatic<GlobalStateMgr> gsmStatic = Mockito.mockStatic(GlobalStateMgr.class)) {
            gsmStatic.when(GlobalStateMgr::getCurrentState).thenReturn(mockGsm);
            gsmStatic.when(GlobalStateMgr::getServingState).thenReturn(mockGsm);
            gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(true);

            BaseSlotManager checkpointSlotMgr = ExtensionManager.getComponent(BaseSlotManager.class);
            checkpointSlotMgr.start();
            assertThat(syncDaemon.isRunning()).isFalse();

            // Non-checkpoint FE startup wires sync age supplier and starts CNGroupLoadSyncDaemon cleanly
            gsmStatic.when(GlobalStateMgr::isCheckpointThread).thenReturn(false);
            assertThat(slotManager.getLoadSyncAgeMs()).isGreaterThanOrEqualTo(0L);
            slotManager.start();
            assertThat(syncDaemon.isRunning()).isTrue();
        } finally {
            syncDaemon.setStop();
            syncDaemon.interrupt();
        }

        // Verify GsonUtils.GSON initialized with MultiWarehouseGsonBuilderFactory and supports ManagedWarehouse
        ManagedWarehouse sample = ManagedWarehouse.create(
                77L, "wh_boot", "boot", 1077L, 5077L, Map.of("size", "x2"), 1_700_000_000_000L);
        String json = GsonUtils.GSON.toJson(sample);
        assertThat(json).contains("\"clazz\":\"ManagedWarehouse\"");
        Warehouse restored = GsonUtils.GSON.fromJson(json, Warehouse.class);
        assertThat(restored).isEqualTo(sample);

        // 3. Any initialization failure throws MultiWarehouseInitError (an Error) and is NOT swallowed by ExtensionManager
        ExtensionManager isolatedExtMgr = new ExtensionManager();
        ExtensionContext failingCtx = Mockito.mock(ExtensionContext.class);
        Mockito.doThrow(new RuntimeException("registerConstructor failure"))
                .when(failingCtx).registerConstructor(Mockito.eq(WarehouseManager.class), Mockito.any());
        Field contextField = ExtensionManager.class.getDeclaredField("context");
        contextField.setAccessible(true);
        contextField.set(isolatedExtMgr, failingCtx);

        assertThatThrownBy(() -> isolatedExtMgr.loadExtensionsFromDir(tempDir.toString()))
                .isInstanceOf(MultiWarehouseInitError.class)
                .isInstanceOf(Error.class);
    }

    private static void writeExtensionClassJar(Path jarPath) throws IOException {
        String resourceName = MultiWarehouseExtension.class.getName().replace('.', '/') + ".class";
        try (InputStream in = MultiWarehouseExtension.class.getClassLoader().getResourceAsStream(resourceName);
                OutputStream out = Files.newOutputStream(jarPath);
                JarOutputStream jos = new JarOutputStream(out)) {
            assertThat(in).isNotNull();
            jos.putNextEntry(new JarEntry(resourceName));
            in.transferTo(jos);
            jos.closeEntry();
        }
    }
}
