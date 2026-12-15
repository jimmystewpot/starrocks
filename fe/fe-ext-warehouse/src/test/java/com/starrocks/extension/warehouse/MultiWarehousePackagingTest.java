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
import com.starrocks.extension.JarScanner;
import com.starrocks.extension.SRModule;
import com.starrocks.extension.StarRocksExtension;
import com.starrocks.lake.StarOSAgent;
import com.starrocks.metric.MetricVisitor;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.RuntimeTypeAdapterFactory;
import com.starrocks.persist.gson.internal.RuntimeTypeAdapterTypes;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.server.WarehouseEventListener;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.warehouse.AlterWarehouseStmt;
import com.starrocks.sql.ast.warehouse.CreateWarehouseStmt;
import com.starrocks.sql.ast.warehouse.DropWarehouseStmt;
import com.starrocks.sql.ast.warehouse.ResumeWarehouseStmt;
import com.starrocks.sql.ast.warehouse.SuspendWarehouseStmt;
import com.starrocks.thrift.TStatus;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.ComputeResourceProvider;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies extension JAR packaging/discovery via {@link JarScanner} and guards all upstream
 * FE-core reflection seams against rebase drift across StarRocks versions.
 */
public class MultiWarehousePackagingTest {
    private static final String EXT_JAR_NAME = "starrocks-warehouse-ext.jar";
    private static final String NON_EXT_JAR_NAME = "fe-ext-warehouse-main.jar";
    private static final String MODULE_NAME = "multi-warehouse";

    @Test
    public void testTempDirJarScannerDiscoversExtJarAndIgnoresArtifactJar(@TempDir Path tempDir)
            throws IOException {
        Path nonExtJar = tempDir.resolve(NON_EXT_JAR_NAME);
        writeExtensionClassJar(nonExtJar);

        JarScanner scanner = new JarScanner();
        assertThat(scanner.scanJarDirectory(tempDir.toString()))
                .as("JarScanner must ignore JARs without *ext.jar suffix")
                .isEmpty();

        Path extJar = tempDir.resolve(EXT_JAR_NAME);
        Files.move(nonExtJar, extJar);

        Set<Class<?>> discovered = scanner.scanJarDirectory(tempDir.toString());
        assertDiscoveredMultiWarehouseExtension(discovered);
    }

    @Test
    public void testPackagedFeServerLibHasSingleExtJarAndDiscoverableModule() throws IOException {
        Path libDir = Path.of("..", "fe-server", "target", "lib");
        Assumptions.assumeTrue(Files.isDirectory(libDir),
                "../fe-server/target/lib/ does not exist; run mvn package -pl fe-server -am -DskipTests first");

        assertThat(libDir.resolve(EXT_JAR_NAME))
                .as("Packaged fe-server lib directory must contain %s", EXT_JAR_NAME)
                .isRegularFile();

        List<Path> duplicateWarehouseJars;
        try (Stream<Path> entries = Files.list(libDir)) {
            duplicateWarehouseJars = entries
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String name = p.getFileName().toString();
                        return name.startsWith("fe-ext-warehouse-") && name.endsWith(".jar");
                    })
                    .toList();
        }
        assertThat(duplicateWarehouseJars)
                .as("fe-server/target/lib must not contain duplicate fe-ext-warehouse-*.jar artifacts")
                .isEmpty();

        Set<Class<?>> discovered = new JarScanner().scanJarDirectory(libDir.toString());
        assertDiscoveredMultiWarehouseExtension(discovered);
    }

    @Test
    public void testWarehouseManagerSeamParity() throws NoSuchMethodException {
        Constructor<WarehouseManager> ctor = WarehouseManager.class.getDeclaredConstructor(
                ComputeResourceProvider.class, List.class);
        assertAccessible(ctor.getModifiers(), "WarehouseManager(ComputeResourceProvider, List<WarehouseEventListener>)");
        Type[] genericParams = ctor.getGenericParameterTypes();
        assertThat(genericParams).hasSize(2);
        assertThat(genericParams[1]).isInstanceOf(ParameterizedType.class);
        assertThat(((ParameterizedType) genericParams[1]).getActualTypeArguments())
                .containsExactly(WarehouseEventListener.class);

        assertOverridableMethod(WarehouseManager.class, "save", void.class, ImageWriter.class);
        assertOverridableMethod(WarehouseManager.class, "load", void.class, SRMetaBlockReader.class);
        assertOverridableMethod(WarehouseManager.class, "createWarehouse", void.class, CreateWarehouseStmt.class);
        assertOverridableMethod(WarehouseManager.class, "alterWarehouse", void.class, AlterWarehouseStmt.class);
        assertOverridableMethod(WarehouseManager.class, "suspendWarehouse", void.class, SuspendWarehouseStmt.class);
        assertOverridableMethod(WarehouseManager.class, "resumeWarehouse", void.class, ResumeWarehouseStmt.class);
        assertOverridableMethod(WarehouseManager.class, "dropWarehouse", void.class, DropWarehouseStmt.class);
        assertOverridableMethod(WarehouseManager.class, "replayCreateWarehouse", void.class, Warehouse.class);
        assertOverridableMethod(WarehouseManager.class, "replayAlterWarehouse", void.class, Warehouse.class);
        assertOverridableMethod(WarehouseManager.class, "replayDropWarehouse", void.class, DropWarehouseLog.class);
        assertOverridableMethod(WarehouseManager.class, "getAllWarehouseNames", Set.class);
        assertOverridableMethod(WarehouseManager.class, "getAllComputeNodeIds", List.class, long.class);
        assertOverridableMethod(WarehouseManager.class, "getCompactionComputeResource",
                ComputeResource.class, long.class);
        assertOverridableMethod(WarehouseManager.class, "getBackgroundWarehouse", Warehouse.class);
        assertOverridableMethod(WarehouseManager.class, "getBackgroundWarehouse", Warehouse.class, long.class);
        assertOverridableMethod(WarehouseManager.class, "getBackgroundComputeResource",
                ComputeResource.class, long.class);
        assertOverridableMethod(WarehouseManager.class, "recordWarehouseInfoForTable",
                void.class, long.class, ComputeResource.class);
        assertOverridableMethod(WarehouseManager.class, "removeTableWarehouseInfo", void.class, long.class);
        assertOverridableMethod(WarehouseManager.class, "getWarehouseListeners", List.class);
    }

    @Test
    public void testBaseSlotManagerSeamParity() throws NoSuchMethodException {
        assertOverridableMethod(BaseSlotManager.class, "handleReleaseSlotTask", void.class, LogicalSlot.class);
        assertOverridableMethod(BaseSlotManager.class, "finishSlotRequirementToEndpoint",
                void.class, LogicalSlot.class, TStatus.class);
        assertOverridableMethod(BaseSlotManager.class, "getSlotTracker", BaseSlotTracker.class, long.class);
        assertOverridableMethod(BaseSlotManager.class, "getWarehouseIdToSlotTracker", Map.class);
        assertOverridableMethod(BaseSlotManager.class, "collectWarehouseMetrics", void.class, MetricVisitor.class);
        assertOverridableMethod(BaseSlotManager.class, "clearHeldByMemoryGate", void.class, long.class);
    }

    @Test
    public void testGsonEditLogStarOSAgentAndConfigSeamParity()
            throws NoSuchFieldException, IllegalAccessException, NoSuchMethodException {
        Field factoriesField = RuntimeTypeAdapterTypes.class.getDeclaredField(
                "CLAZZ_TO_RUNTIME_TYPE_ADAPTOR_FACTORIES");
        assertThat(Modifier.isPublic(factoriesField.getModifiers())).isTrue();
        assertThat(Modifier.isStatic(factoriesField.getModifiers())).isTrue();
        assertThat(Map.class).isAssignableFrom(factoriesField.getType());
        Object rawMap = factoriesField.get(null);
        assertThat(rawMap).isInstanceOf(Map.class);
        Map<?, ?> factories = (Map<?, ?>) rawMap;
        assertThat(factories.containsKey(Warehouse.class))
                .as("RuntimeTypeAdapterTypes must register a polymorphic factory for Warehouse.class")
                .isTrue();
        assertThat(factories.get(Warehouse.class)).isInstanceOf(RuntimeTypeAdapterFactory.class);

        Method logJsonObject = EditLog.class.getDeclaredMethod(
                "logJsonObject", short.class, Object.class, WALApplier.class);
        assertThat(logJsonObject.getReturnType()).isEqualTo(void.class);
        assertThat(Modifier.isPublic(logJsonObject.getModifiers())).isTrue();
        assertThat(Modifier.isStatic(logJsonObject.getModifiers())).isFalse();

        assertPublicInstanceMethod(StarOSAgent.class, "listAllWorkerGroups", List.class);
        assertPublicInstanceMethod(StarOSAgent.class, "listWorkerGroupWorkers", List.class, long.class);
        assertPublicInstanceMethod(StarOSAgent.class, "removeWorkerById",
                void.class, long.class, long.class, String.class);

        assertPublicMutableStaticConfigField("enable_multi_warehouse", boolean.class);
        assertPublicMutableStaticConfigField("warehouse_background_fallback_policy", String.class);
        assertPublicMutableStaticConfigField("warehouse_orphan_worker_group_cleanup_mode", String.class);
        assertPublicMutableStaticConfigField("warehouse_orphan_worker_group_clean_delay_sec", long.class);
        assertPublicMutableStaticConfigField("warehouse_compute_node_cache_ttl_ms", long.class);
    }

    private static void assertDiscoveredMultiWarehouseExtension(Set<Class<?>> discovered) {
        Class<?> extClass = discovered.stream()
                .filter(c -> c.getName().equals(MultiWarehouseExtension.class.getName()))
                .findFirst()
                .orElse(null);
        assertThat(extClass)
                .as("Expected JarScanner to discover %s", MultiWarehouseExtension.class.getName())
                .isNotNull();
        assertThat(StarRocksExtension.class).isAssignableFrom(extClass);

        SRModule module = extClass.getAnnotation(SRModule.class);
        assertThat(module).isNotNull();
        assertThat(module.name()).isEqualTo(MODULE_NAME);
    }

    private static void assertAccessible(int modifiers, String signature) {
        assertThat(Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers))
                .as("Expected %s to be public or protected", signature)
                .isTrue();
    }

    private static void assertOverridableMethod(Class<?> owner, String name, Class<?> expectedReturnType,
                                                Class<?>... paramTypes) throws NoSuchMethodException {
        Method method = owner.getDeclaredMethod(name, paramTypes);
        assertThat(method.getReturnType())
                .as("Unexpected return type for %s.%s", owner.getSimpleName(), name)
                .isEqualTo(expectedReturnType);
        assertAccessible(method.getModifiers(), owner.getSimpleName() + "#" + name);
        assertThat(Modifier.isStatic(method.getModifiers()))
                .as("Expected %s.%s to be non-static", owner.getSimpleName(), name)
                .isFalse();
        assertThat(Modifier.isFinal(method.getModifiers()))
                .as("Expected %s.%s to be non-final (overridable)", owner.getSimpleName(), name)
                .isFalse();
    }

    private static void assertPublicInstanceMethod(Class<?> owner, String name, Class<?> expectedReturnType,
                                                   Class<?>... paramTypes) throws NoSuchMethodException {
        Method method = owner.getDeclaredMethod(name, paramTypes);
        assertThat(method.getReturnType())
                .as("Unexpected return type for %s.%s", owner.getSimpleName(), name)
                .isEqualTo(expectedReturnType);
        assertThat(Modifier.isPublic(method.getModifiers()))
                .as("Expected %s.%s to be public", owner.getSimpleName(), name)
                .isTrue();
        assertThat(Modifier.isStatic(method.getModifiers()))
                .as("Expected %s.%s to be non-static", owner.getSimpleName(), name)
                .isFalse();
    }

    private static void assertPublicMutableStaticConfigField(String fieldName, Class<?> expectedType)
            throws NoSuchFieldException {
        Field field = Config.class.getDeclaredField(fieldName);
        assertThat(Modifier.isPublic(field.getModifiers()))
                .as("Expected Config.%s to be public", fieldName)
                .isTrue();
        assertThat(Modifier.isStatic(field.getModifiers()))
                .as("Expected Config.%s to be static", fieldName)
                .isTrue();
        assertThat(Modifier.isFinal(field.getModifiers()))
                .as("Expected Config.%s to be non-final", fieldName)
                .isFalse();
        assertThat(field.getType())
                .as("Unexpected type for Config.%s", fieldName)
                .isEqualTo(expectedType);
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
