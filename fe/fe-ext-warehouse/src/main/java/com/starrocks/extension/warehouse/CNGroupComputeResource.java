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

import com.starrocks.warehouse.cngroup.ComputeResource;

import java.util.Objects;

/**
 * Ephemeral, statement-scoped {@link ComputeResource} targeting a specific CNGroup within a
 * {@link ManagedWarehouse}.
 *
 * <p>Intentionally NOT registered in {@link MultiWarehouseGsonBuilderFactory} /
 * {@code RuntimeTypeAdapterTypes} so that it can never be silently persisted into FE metadata
 * or journal entries.
 */
public final class CNGroupComputeResource implements ComputeResource {
    private final long warehouseId;
    private final long workerGroupId;
    private final long cnGroupId;
    private final String cnGroupName;

    public CNGroupComputeResource(long warehouseId, long workerGroupId, long cnGroupId, String cnGroupName) {
        this.warehouseId = warehouseId;
        this.workerGroupId = workerGroupId;
        this.cnGroupId = cnGroupId;
        this.cnGroupName = Objects.requireNonNull(cnGroupName, "cnGroupName cannot be null");
    }

    public static CNGroupComputeResource of(long warehouseId, long workerGroupId, long cnGroupId, String cnGroupName) {
        return new CNGroupComputeResource(warehouseId, workerGroupId, cnGroupId, cnGroupName);
    }

    public static CNGroupComputeResource of(long warehouseId, CNGroupMeta cnGroup) {
        Objects.requireNonNull(cnGroup, "cnGroup cannot be null");
        return new CNGroupComputeResource(warehouseId, cnGroup.getWorkerGroupId(), cnGroup.getId(), cnGroup.getName());
    }

    @Override
    public long getWarehouseId() {
        return warehouseId;
    }

    @Override
    public long getWorkerGroupId() {
        return workerGroupId;
    }

    public long getCnGroupId() {
        return cnGroupId;
    }

    public String getCnGroupName() {
        return cnGroupName;
    }

    @Override
    public boolean isStatementScoped() {
        return true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CNGroupComputeResource)) {
            return false;
        }
        CNGroupComputeResource that = (CNGroupComputeResource) o;
        return warehouseId == that.warehouseId
                && workerGroupId == that.workerGroupId
                && cnGroupId == that.cnGroupId
                && Objects.equals(cnGroupName, that.cnGroupName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(warehouseId, workerGroupId, cnGroupId, cnGroupName);
    }

    @Override
    public String toString() {
        return "CNGroupComputeResource{warehouseId=" + warehouseId
                + ", workerGroupId=" + workerGroupId
                + ", cnGroupId=" + cnGroupId
                + ", cnGroupName='" + cnGroupName + '\''
                + '}';
    }
}
