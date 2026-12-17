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

import com.google.common.base.Strings;
import com.google.gson.annotations.SerializedName;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable metadata for a Compute Node Group (CNGroup) within a {@link ManagedWarehouse}.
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
    @SerializedName(value = "updatedTime")
    private long updatedTime;
    @SerializedName(value = "disabledTimeMs")
    private long disabledTimeMs;
    @SerializedName(value = "comment")
    private String comment;
    @SerializedName(value = "properties")
    private Map<String, String> properties;

    /**
     * No-arg constructor for Gson deserialization.
     */
    protected CNGroupMeta() {
        this.comment = "";
        this.properties = new LinkedHashMap<>();
    }

    public CNGroupMeta(long id, String name, long workerGroupId, boolean enabled, long createTime,
                       Map<String, String> properties) {
        this(id, name, workerGroupId, enabled, createTime, createTime, 0L, "", properties);
    }

    public CNGroupMeta(long id, String name, long workerGroupId, boolean enabled, long createTime,
                       long updatedTime, long disabledTimeMs, String comment,
                       Map<String, String> properties) {
        this.id = id;
        this.name = Objects.requireNonNull(name, "name cannot be null");
        this.workerGroupId = workerGroupId;
        this.enabled = enabled;
        this.createTime = createTime;
        this.updatedTime = updatedTime;
        this.disabledTimeMs = disabledTimeMs;
        this.comment = comment == null ? "" : comment;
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

    public boolean isPrimary() {
        return DEFAULT_CNGROUP_NAME.equals(name);
    }

    public long getCreateTime() {
        return createTime;
    }

    public long getUpdatedTime() {
        return updatedTime > 0L ? updatedTime : createTime;
    }

    public long getDisabledTimeMs() {
        return disabledTimeMs;
    }

    public String getComment() {
        return comment == null ? "" : comment;
    }

    public Map<String, String> getProperties() {
        return properties == null ? Collections.emptyMap() : Collections.unmodifiableMap(properties);
    }

    public Optional<String> getProperty(String key) {
        if (properties == null || key == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(properties.get(key));
    }

    public int getPriority() {
        String raw = properties == null ? null : properties.get(WarehousePropertyValidator.PROP_PRIORITY);
        if (Strings.isNullOrEmpty(raw)) {
            return WarehousePropertyValidator.DEFAULT_PRIORITY;
        }
        try {
            return Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            return WarehousePropertyValidator.DEFAULT_PRIORITY;
        }
    }

    public int getMinRoutableNodes() {
        String raw = properties == null ? null : properties.get(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES);
        if (Strings.isNullOrEmpty(raw)) {
            return WarehousePropertyValidator.DEFAULT_MIN_ROUTABLE_NODES;
        }
        try {
            int parsed = Integer.parseInt(raw);
            return parsed >= 1 ? parsed : WarehousePropertyValidator.DEFAULT_MIN_ROUTABLE_NODES;
        } catch (NumberFormatException e) {
            return WarehousePropertyValidator.DEFAULT_MIN_ROUTABLE_NODES;
        }
    }

    public String getAvailabilityZone() {
        if (properties == null) {
            return "";
        }
        return Strings.nullToEmpty(properties.get(WarehousePropertyValidator.PROP_AVAILABILITY_ZONE));
    }

    /**
     * Returns a new {@link CNGroupMeta} with the requested enabled state.
     * When disabling an already-disabled CNGroup, preserves the existing {@code disabledTimeMs};
     * when enabling, resets {@code disabledTimeMs} to {@code 0L}.
     */
    public CNGroupMeta withEnabled(boolean enabled, long nowMs) {
        long nextDisabledTimeMs = enabled ? 0L : (!this.enabled ? this.disabledTimeMs : nowMs);
        return new CNGroupMeta(
                id, name, workerGroupId, enabled, createTime,
                nowMs, nextDisabledTimeMs, getComment(), getProperties());
    }

    /**
     * Returns a new {@link CNGroupMeta} with updated properties and optional comment,
     * preserving {@code disabledTimeMs}.
     */
    public CNGroupMeta withAltered(Map<String, String> newProps, String newComment, long nowMs) {
        String effectiveComment = newComment != null ? newComment : getComment();
        Map<String, String> effectiveProps = newProps != null ? newProps : getProperties();
        return new CNGroupMeta(
                id, name, workerGroupId, enabled, createTime,
                nowMs, disabledTimeMs, effectiveComment, effectiveProps);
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
                && getUpdatedTime() == that.getUpdatedTime()
                && disabledTimeMs == that.disabledTimeMs
                && Objects.equals(name, that.name)
                && Objects.equals(getComment(), that.getComment())
                && Objects.equals(getProperties(), that.getProperties());
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, workerGroupId, enabled, createTime,
                getUpdatedTime(), disabledTimeMs, getComment(), getProperties());
    }

    @Override
    public String toString() {
        return "CNGroupMeta{id=" + id
                + ", name='" + name + '\''
                + ", workerGroupId=" + workerGroupId
                + ", enabled=" + enabled
                + ", createTime=" + createTime
                + ", updatedTime=" + getUpdatedTime()
                + ", disabledTimeMs=" + disabledTimeMs
                + ", comment='" + getComment() + '\''
                + ", properties=" + getProperties()
                + '}';
    }
}
