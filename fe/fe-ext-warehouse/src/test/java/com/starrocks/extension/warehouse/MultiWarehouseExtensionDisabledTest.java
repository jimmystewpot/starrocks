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
import com.starrocks.extension.ExtensionManager;
import com.starrocks.persist.gson.DefaultGsonBuilderFactory;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.gson.IGsonBuilderFactory;
import com.starrocks.persist.gson.SubtypeNotFoundException;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.SlotManager;
import com.starrocks.server.WarehouseManager;
import com.starrocks.warehouse.Warehouse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies disabled-mode extension behavior in a dedicated fresh JVM ({@code reuseForks=false})
 * before {@link GsonUtils} or {@link ExtensionManager} is initialized by any other test.
 */
public class MultiWarehouseExtensionDisabledTest {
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
    public void testDisabledFlagLeavesStockComponentsAndRejectsManagedWarehouseJson(@TempDir Path tempDir)
            throws IOException {
        Config.enable_multi_warehouse = false;

        Path extJar = tempDir.resolve("starrocks-warehouse-ext.jar");
        writeExtensionClassJar(extJar);

        ExtensionManager.getInstance().loadExtensionsFromDir(tempDir.toString());

        assertThat(ExtensionManager.getComponent(IGsonBuilderFactory.class))
                .isExactlyInstanceOf(DefaultGsonBuilderFactory.class);
        assertThat(ExtensionManager.getComponent(WarehouseManager.class))
                .isExactlyInstanceOf(WarehouseManager.class)
                .isNotInstanceOf(MultiWarehouseManager.class);
        assertThat(ExtensionManager.getComponent(BaseSlotManager.class))
                .isExactlyInstanceOf(SlotManager.class)
                .isNotInstanceOf(MultiWarehouseSlotManager.class);

        assertThatThrownBy(() -> GsonUtils.GSON.fromJson(
                "{\"clazz\":\"ManagedWarehouse\",\"id\":10,\"name\":\"wh_bi\"}", Warehouse.class))
                .isInstanceOf(SubtypeNotFoundException.class);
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
