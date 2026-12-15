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

import com.google.gson.GsonBuilder;
import com.starrocks.persist.gson.DefaultGsonBuilderFactory;
import com.starrocks.persist.gson.RuntimeTypeAdapterFactory;
import com.starrocks.persist.gson.internal.RuntimeTypeAdapterTypes;
import com.starrocks.warehouse.Warehouse;

/**
 * {@link DefaultGsonBuilderFactory} extension that registers {@link ManagedWarehouse}
 * as a polymorphic {@link Warehouse} subtype for image and EditLog serialization.
 */
public class MultiWarehouseGsonBuilderFactory extends DefaultGsonBuilderFactory {
    private static volatile boolean registered = false;

    @Override
    public GsonBuilder create() {
        registerSubtypes();
        return super.create();
    }

    private static void registerSubtypes() {
        if (registered) {
            return;
        }
        synchronized (MultiWarehouseGsonBuilderFactory.class) {
            if (registered) {
                return;
            }
            @SuppressWarnings("unchecked")
            RuntimeTypeAdapterFactory<Warehouse> warehouseFactory =
                    (RuntimeTypeAdapterFactory<Warehouse>) RuntimeTypeAdapterTypes
                            .CLAZZ_TO_RUNTIME_TYPE_ADAPTOR_FACTORIES.get(Warehouse.class);
            if (warehouseFactory == null) {
                throw new IllegalStateException("Missing RuntimeTypeAdapterFactory for Warehouse");
            }
            warehouseFactory.registerSubtype(ManagedWarehouse.class, "ManagedWarehouse");
            registered = true;
        }
    }
}
