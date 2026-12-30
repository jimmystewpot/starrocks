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

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CNGroupComputeResourceTest {

    @Test
    public void testCNGroupComputeResourceContractAndNotRegisteredForGson() {
        CNGroupComputeResource r1 = new CNGroupComputeResource(10L, 2001L, 101L, "cg_burst_1");
        CNGroupComputeResource r2 = new CNGroupComputeResource(10L, 2001L, 101L, "cg_burst_1");
        CNGroupComputeResource r3 = new CNGroupComputeResource(10L, 2002L, 102L, "cg_burst_2");

        assertThat(r1.getWarehouseId()).isEqualTo(10L);
        assertThat(r1.getWorkerGroupId()).isEqualTo(2001L);
        assertThat(r1.getCnGroupId()).isEqualTo(101L);
        assertThat(r1.getCnGroupName()).isEqualTo("cg_burst_1");
        assertThat(r1.isStatementScoped()).isTrue();

        assertThat(r1).isEqualTo(r2);
        assertThat(r1.hashCode()).isEqualTo(r2.hashCode());
        assertThat(r1).isNotEqualTo(r3);
        assertThat(r1.toString()).contains("warehouseId=10", "workerGroupId=2001", "cnGroupId=101", "cg_burst_1");

        assertThatThrownBy(() -> new CNGroupComputeResource(10L, 2001L, 101L, null))
                .isInstanceOf(NullPointerException.class);

        // Must NEVER be registered in MultiWarehouseGsonBuilderFactory (RuntimeTypeAdapterTypes)
        Gson gson = new MultiWarehouseGsonBuilderFactory().create().create();
        assertThat(gson.toJson(WarehouseComputeResource.of(10L), ComputeResource.class))
                .contains("WarehouseComputeResource");
        assertThatThrownBy(() -> gson.toJson(r1, ComputeResource.class))
                .isInstanceOf(JsonParseException.class);
    }

    @Test
    public void testCNGroupMetaBackwardCompatAndImmutableTransitions() {
        long t0 = 1_700_000_000_000L;
        CNGroupMeta legacy6Arg = new CNGroupMeta(101L, CNGroupMeta.DEFAULT_CNGROUP_NAME, 2001L, true, t0,
                Map.of());
        assertThat(legacy6Arg.getComment()).isEmpty();
        assertThat(legacy6Arg.getUpdatedTime()).isEqualTo(t0);
        assertThat(legacy6Arg.getDisabledTimeMs()).isEqualTo(0L);
        assertThat(legacy6Arg.getPriority()).isEqualTo(WarehousePropertyValidator.DEFAULT_PRIORITY);
        assertThat(legacy6Arg.getMinRoutableNodes()).isEqualTo(WarehousePropertyValidator.DEFAULT_MIN_ROUTABLE_NODES);
        assertThat(legacy6Arg.getAvailabilityZone()).isEmpty();

        // Phase 1 JSON missing comment, updatedTime, disabledTimeMs
        Gson gson = new MultiWarehouseGsonBuilderFactory().create().create();
        String legacyJson = "{\"id\":101,\"name\":\"cg_burst_1\",\"workerGroupId\":2002,\"enabled\":true,"
                + "\"createTime\":1700000000000,\"properties\":{\"priority\":\"25\","
                + "\"min_routable_nodes\":\"3\",\"availability_zone\":\"us-west-2a\"}}";
        CNGroupMeta restored = gson.fromJson(legacyJson, CNGroupMeta.class);
        assertThat(restored.getComment()).isEmpty();
        assertThat(restored.getUpdatedTime()).isEqualTo(t0);
        assertThat(restored.getDisabledTimeMs()).isEqualTo(0L);
        assertThat(restored.getPriority()).isEqualTo(25);
        assertThat(restored.getMinRoutableNodes()).isEqualTo(3);
        assertThat(restored.getAvailabilityZone()).isEqualTo("us-west-2a");

        // Disable sets disabledTimeMs; repeat disable preserves original disabledTimeMs
        long t1 = t0 + 10_000L;
        CNGroupMeta disabled = restored.withEnabled(false, t1);
        assertThat(disabled.isEnabled()).isFalse();
        assertThat(disabled.getDisabledTimeMs()).isEqualTo(t1);
        assertThat(disabled.getUpdatedTime()).isEqualTo(t1);

        long t2 = t1 + 20_000L;
        CNGroupMeta disabledAgain = disabled.withEnabled(false, t2);
        assertThat(disabledAgain.isEnabled()).isFalse();
        assertThat(disabledAgain.getDisabledTimeMs()).isEqualTo(t1);
        assertThat(disabledAgain.getUpdatedTime()).isEqualTo(t2);

        // Alter while disabled preserves disabledTimeMs and updates props/comment/updatedTime
        long t3 = t2 + 5_000L;
        CNGroupMeta altered = disabledAgain.withAltered(
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "50"), "updated comment", t3);
        assertThat(altered.isEnabled()).isFalse();
        assertThat(altered.getDisabledTimeMs()).isEqualTo(t1);
        assertThat(altered.getUpdatedTime()).isEqualTo(t3);
        assertThat(altered.getComment()).isEqualTo("updated comment");
        assertThat(altered.getPriority()).isEqualTo(50);

        // Alter with null comment preserves existing comment
        long t4 = t3 + 1_000L;
        CNGroupMeta alteredKeepComment = altered.withAltered(
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "60"), null, t4);
        assertThat(alteredKeepComment.getComment()).isEqualTo("updated comment");
        assertThat(alteredKeepComment.getDisabledTimeMs()).isEqualTo(t1);

        // Enable resets disabledTimeMs to 0
        long t5 = t4 + 5_000L;
        CNGroupMeta reEnabled = alteredKeepComment.withEnabled(true, t5);
        assertThat(reEnabled.isEnabled()).isTrue();
        assertThat(reEnabled.getDisabledTimeMs()).isEqualTo(0L);
        assertThat(reEnabled.getUpdatedTime()).isEqualTo(t5);
    }

    @Test
    public void testExtendedWarehouseEventListenerDefaultCNGroupCallbacks() {
        ExtendedWarehouseEventListener listener = new ExtendedWarehouseEventListener() {
            @Override
            public void onCreateWarehouse(Warehouse wh) {
            }

            @Override
            public void onDropWarehouse(Warehouse wh) {
            }

            @Override
            public void onCreateCNGroup(Warehouse wh, long workerGroupId) {
            }

            @Override
            public void onDropCNGroup(Warehouse wh, long workerGroupId) {
            }
        };
        Warehouse wh = ManagedWarehouse.create(1L, "wh_test", "", 10L, 100L, Map.of(), 1_700_000_000_000L);
        CNGroupMeta cg = new CNGroupMeta(11L, "cg_burst", 101L, true, 1_700_000_000_000L, Map.of());
        listener.onCreateCNGroup(wh, cg);
        listener.onDropCNGroup(wh, cg);
        listener.onEnableCNGroup(wh, cg);
        listener.onDisableCNGroup(wh, cg);
    }
}
