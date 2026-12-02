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

import com.google.gson.annotations.SerializedName;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable metadata for a Compute Node Group (CNGroup) within a {@link ManagedWarehouse}.
 * Phase 1 multi-warehouse uses a single {@link #DEFAULT_CNGROUP_NAME} entry per warehouse.
 */
public class CNGroupMeta {
    public static final String DEFAULT_CNGROUP_NAME = "default_cngroup";

    @SerializedName(value = "id")
    private long id;
    @SerializedName(value = "name")
    private String name;
    @SerializedName(value = "workerGroupId")
    private long workerGroupId;
    @SerializedName(value = "enabled")
    private boolean enabled;
    @SerializedName(value = "createTime")
    private long createTime;
    @SerializedName(value = "properties")
    private Map<String, String> properties;

    /**
     * No-arg constructor for Gson deserialization.
     */
    protected CNGroupMeta() {
        this.properties = new LinkedHashMap<>();
    }

    public CNGroupMeta(long id, String name, long workerGroupId, boolean enabled, long createTime,
                       Map<String, String> properties) {
        this.id = id;
        this.name = Objects.requireNonNull(name, "name cannot be null");
        this.workerGroupId = workerGroupId;
        this.enabled = enabled;
        this.createTime = createTime;
        this.properties = properties == null ? new LinkedHashMap<>() : new LinkedHashMap<>(properties);
    }

    public long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public long getWorkerGroupId() {
        return workerGroupId;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public long getCreateTime() {
        return createTime;
    }

    public Map<String, String> getProperties() {
        return properties == null ? Collections.emptyMap() : Collections.unmodifiableMap(properties);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CNGroupMeta)) {
            return false;
        }
        CNGroupMeta that = (CNGroupMeta) o;
        return id == that.id
                && workerGroupId == that.workerGroupId
                && enabled == that.enabled
                && createTime == that.createTime
                && Objects.equals(name, that.name)
                && Objects.equals(getProperties(), that.getProperties());
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, workerGroupId, enabled, createTime, getProperties());
    }

    @Override
    public String toString() {
        return "CNGroupMeta{id=" + id
                + ", name='" + name + '\''
                + ", workerGroupId=" + workerGroupId
                + ", enabled=" + enabled
                + ", createTime=" + createTime
                + ", properties=" + getProperties()
                + '}';
    }
}
