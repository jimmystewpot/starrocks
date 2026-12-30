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

import com.starrocks.server.WarehouseEventListener;
import com.starrocks.warehouse.Warehouse;

/**
 * Extension listener interface adding suspend, resume, alter, and CNGroup lifecycle callbacks
 * without modifying upstream {@link WarehouseEventListener}.
 */
public interface ExtendedWarehouseEventListener extends WarehouseEventListener {
    /**
     * Called when a warehouse transitions to {@link WarehouseState#SUSPENDED}.
     *
     * @param wh the suspended warehouse
     */
    default void onSuspendWarehouse(Warehouse wh) {
    }

    /**
     * Called when a warehouse transitions to {@link WarehouseState#RUNNING}.
     *
     * @param wh the resumed warehouse
     */
    default void onResumeWarehouse(Warehouse wh) {
    }

    /**
     * Called when a warehouse's properties are altered without changing its availability state.
     *
     * @param wh the altered warehouse
     */
    default void onAlterWarehouse(Warehouse wh) {
    }

    /**
     * Called when a CNGroup is created within a warehouse.
     *
     * @param wh the owning warehouse
     * @param cg the newly created CNGroup metadata
     */
    default void onCreateCNGroup(Warehouse wh, CNGroupMeta cg) {
    }

    /**
     * Called when a CNGroup is dropped from a warehouse.
     *
     * @param wh the owning warehouse
     * @param cg the dropped CNGroup metadata
     */
    default void onDropCNGroup(Warehouse wh, CNGroupMeta cg) {
    }

    /**
     * Called when a CNGroup is enabled within a warehouse.
     *
     * @param wh the owning warehouse
     * @param cg the enabled CNGroup metadata
     */
    default void onEnableCNGroup(Warehouse wh, CNGroupMeta cg) {
    }

    /**
     * Called when a CNGroup is disabled within a warehouse.
     *
     * @param wh the owning warehouse
     * @param cg the disabled CNGroup metadata
     */
    default void onDisableCNGroup(Warehouse wh, CNGroupMeta cg) {
    }
}
