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
import com.starrocks.common.DdlException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class WarehousePropertyValidatorTest {
    private int prevMaxReplica;
    private boolean prevEnableQueryQueueV2;

    @BeforeEach
    public void setUp() {
        prevMaxReplica = Config.lake_warehouse_max_compute_replica;
        prevEnableQueryQueueV2 = Config.enable_query_queue_v2;
        Config.lake_warehouse_max_compute_replica = 3;
        Config.enable_query_queue_v2 = true;
    }

    @AfterEach
    public void tearDown() {
        Config.lake_warehouse_max_compute_replica = prevMaxReplica;
        Config.enable_query_queue_v2 = prevEnableQueryQueueV2;
    }

    @Test
    public void testDefaultsAndValidSizes() throws DdlException {
        assertThat(WarehousePropertyValidator.VALID_SIZES)
                .containsExactlyInAnyOrder("x1", "x2", "x3", "x4", "x6", "x8", "x12", "x16", "x32", "x64");

        Map<String, String> defaults = WarehousePropertyValidator.validateCreateProperties(null);
        assertThat(defaults)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x1")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "1");

        for (String size : Set.of("x1", "x2", "x3", "x4", "x6", "x8", "x12", "x16", "x32", "x64")) {
            Map<String, String> validated = WarehousePropertyValidator.validateCreateProperties(
                    Map.of(WarehousePropertyValidator.PROP_SIZE, size));
            assertThat(validated.get(WarehousePropertyValidator.PROP_SIZE)).isEqualTo(size);
        }
    }

    @Test
    public void testRejectsX0AndUnknownKeysWithAllowedList() {
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_SIZE, "x0")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("x0");

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_SIZE, "x5")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("unknown_key", "val")))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("unknown_key")
                .hasMessageContaining(WarehousePropertyValidator.PROP_SIZE)
                .hasMessageContaining(WarehousePropertyValidator.PROP_REPLICA_NUM)
                .hasMessageContaining(WarehousePropertyValidator.PROP_COMMENT)
                .hasMessageContaining(WarehousePropertyValidator.PROP_SESSION_PREFIX)
                .hasMessageContaining(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT)
                .hasMessageContaining(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES)
                .hasMessageContaining(WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND)
                .hasMessageContaining(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT);
    }

    @Test
    public void testReplicaNumValidation() throws DdlException {
        Config.lake_warehouse_max_compute_replica = 4;

        for (int replica = 1; replica <= 4; replica++) {
            Map<String, String> props = WarehousePropertyValidator.validateCreateProperties(
                    Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, String.valueOf(replica)));
            assertThat(props.get(WarehousePropertyValidator.PROP_REPLICA_NUM))
                    .isEqualTo(String.valueOf(replica));
        }

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, "0")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, "-1")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, "5")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, "not_an_int")))
                .isInstanceOf(DdlException.class);
    }

    @Test
    public void testSessionVariableValidationAndAlterUnset() throws DdlException {
        Map<String, String> created = WarehousePropertyValidator.validateCreateProperties(
                Map.of(
                        "session.query_timeout", "60",
                        "session.enable_profile", "true"));
        assertThat(created)
                .containsEntry("session.query_timeout", "60")
                .containsEntry("session.enable_profile", "true");

        // Reject invalid name, empty name, read-only var, global var, invalid value, out-of-range value
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.non_existent_var_xyz", "1")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.", "1")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.version", "1.0")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.enable_query_queue_select", "true")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.query_timeout", "abc")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.query_timeout", "0")))
                .isInstanceOf(DdlException.class);

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.query_timeout", "")))
                .isInstanceOf(DdlException.class);

        // Alter can update or unset with ""
        Map<String, String> updated = WarehousePropertyValidator.validateAlterProperties(
                created,
                Map.of("session.query_timeout", "120"));
        assertThat(updated).containsEntry("session.query_timeout", "120");

        Map<String, String> unset = WarehousePropertyValidator.validateAlterProperties(
                updated,
                Map.of("session.query_timeout", ""));
        assertThat(unset)
                .doesNotContainKey("session.query_timeout")
                .containsEntry("session.enable_profile", "true");
    }

    @Test
    public void testQueryQueueValidationAndV1Warning() throws DdlException {
        Map<String, String> valid = new HashMap<>();
        valid.put(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "16");
        valid.put(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "512");
        valid.put(WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "45");
        valid.put(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.8");

        Map<String, String> created = WarehousePropertyValidator.validateCreateProperties(valid);
        assertThat(created)
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "16")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "512")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "45")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.8");

        // Boundary values: 0 disables concurrency_limit, max_queued_queries, and mem_used_pct_limit; 1.0 is valid max pct
        Map<String, String> boundaries = WarehousePropertyValidator.validateCreateProperties(Map.of(
                WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "+0",
                WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "08",
                WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "+1",
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0"));
        assertThat(boundaries)
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "0")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "8")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "1")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.0");

        // Reject session.warehouse_name override
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of("session.warehouse_name", "other")))
                .isInstanceOf(DdlException.class);

        Map<String, String> maxPct = WarehousePropertyValidator.validateCreateProperties(Map.of(
                WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "1.0"));
        assertThat(maxPct).containsEntry(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "1.0");

        // Invalid numeric values
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "-1")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "-1")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_PENDING_TIMEOUT_SECOND, "0")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "-0.01")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "1.01")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "NaN")))
                .isInstanceOf(DdlException.class);

        // Alter unset with ""
        Map<String, String> unset = WarehousePropertyValidator.validateAlterProperties(
                created,
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, ""));
        assertThat(unset).doesNotContainKey(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT);

        // Logs warning when !Config.enable_query_queue_v2
        Config.enable_query_queue_v2 = false;
        List<LogEvent> warnings = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("qq-v1-warning", null, null, true, null) {
            @Override
            public void append(LogEvent event) {
                if (event.getLevel() == Level.WARN) {
                    warnings.add(event.toImmutable());
                }
            }
        };
        Logger logger = (Logger) LogManager.getLogger(WarehousePropertyValidator.class);
        Level oldLevel = logger.getLevel();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        try {
            WarehousePropertyValidator.validateCreateProperties(
                    Map.of(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "8"));
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(oldLevel);
            appender.stop();
        }
        assertThat(warnings).anyMatch(e -> e.getMessage().getFormattedMessage().contains("enable_query_queue_v2"));
    }

    @Test
    public void testAlterRejectsImmutableSizeAndAllowsCommentAndReplicaNum() throws DdlException {
        Map<String, String> current = WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_SIZE, "x2"));

        assertThatThrownBy(() -> WarehousePropertyValidator.validateAlterProperties(
                current, Map.of(WarehousePropertyValidator.PROP_SIZE, "x4")))
                .isInstanceOf(DdlException.class);

        Map<String, String> altered = WarehousePropertyValidator.validateAlterProperties(
                current,
                Map.of(
                        WarehousePropertyValidator.PROP_COMMENT, "updated",
                        WarehousePropertyValidator.PROP_REPLICA_NUM, "2"));
        assertThat(altered)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x2")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "2")
                .doesNotContainKey(WarehousePropertyValidator.PROP_COMMENT);
    }

    @Test
    public void testWarehouseCpuUsedPermilleLimitValidationAndUnset() throws DdlException {
        Map<String, String> created = WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "800"));
        assertThat(created)
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "800");

        assertThat(WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1")))
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1");
        assertThat(WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1000")))
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1000");

        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "0")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1001")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "-5")))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "abc")))
                .isInstanceOf(DdlException.class);

        Map<String, String> altered = WarehousePropertyValidator.validateAlterProperties(
                created, Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "950"));
        assertThat(altered)
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "950");

        Map<String, String> unset = WarehousePropertyValidator.validateAlterProperties(
                altered, Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, ""));
        assertThat(unset).doesNotContainKey(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT);
    }

    @Test
    public void testCNGroupCreatePropertyValidationInheritanceAndRejections() throws DdlException {
        Map<String, String> whProps = Map.of(
                WarehousePropertyValidator.PROP_SIZE, "x4",
                WarehousePropertyValidator.PROP_REPLICA_NUM, "2");

        // Inherits size & replica_num from warehouse, applies CNGroup defaults
        Map<String, String> inherited = WarehousePropertyValidator.validateCreateCNGroupProperties(null, whProps);
        assertThat(inherited)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x4")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "2")
                .containsEntry(WarehousePropertyValidator.PROP_PRIORITY, "100")
                .containsEntry(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "1");

        // Fallback defaults when warehouseProps is null
        Map<String, String> fallback = WarehousePropertyValidator.validateCreateCNGroupProperties(Map.of(), null);
        assertThat(fallback)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x1")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "1")
                .containsEntry(WarehousePropertyValidator.PROP_PRIORITY, "100")
                .containsEntry(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "1");

        // Explicit valid values + comment omitted
        Map<String, String> explicit = new HashMap<>();
        explicit.put(WarehousePropertyValidator.PROP_SIZE, "x8");
        explicit.put(WarehousePropertyValidator.PROP_REPLICA_NUM, "3");
        explicit.put(WarehousePropertyValidator.PROP_PRIORITY, "50");
        explicit.put(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "4");
        explicit.put(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20");
        explicit.put(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.85");
        explicit.put(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "800");
        explicit.put(WarehousePropertyValidator.PROP_AVAILABILITY_ZONE, "us-east-1a");
        explicit.put(WarehousePropertyValidator.PROP_COMMENT, "burst pool");
        Map<String, String> validated = WarehousePropertyValidator.validateCreateCNGroupProperties(explicit, whProps);
        assertThat(validated)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x8")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "3")
                .containsEntry(WarehousePropertyValidator.PROP_PRIORITY, "50")
                .containsEntry(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "4")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "20")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.85")
                .containsEntry(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "800")
                .containsEntry(WarehousePropertyValidator.PROP_AVAILABILITY_ZONE, "us-east-1a")
                .doesNotContainKey(WarehousePropertyValidator.PROP_COMMENT);

        // Reject invalid ranges
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "0"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_PRIORITY, "10001"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "0"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "1.1"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "0"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "1001"), whProps))
                .isInstanceOf(DdlException.class);

        // Reject session.* and unknown/warehouse-only keys
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of("session.query_timeout", "60"), whProps))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("session");
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(WarehousePropertyValidator.PROP_QQ_MAX_QUEUED_QUERIES, "100"), whProps))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of("bogus_key", "1"), whProps))
                .isInstanceOf(DdlException.class);
    }

    @Test
    public void testCNGroupAlterValidationPrimaryReplicaRejectionAndUnset() throws DdlException {
        Map<String, String> current = WarehousePropertyValidator.validateCreateCNGroupProperties(
                Map.of(
                        WarehousePropertyValidator.PROP_SIZE, "x4",
                        WarehousePropertyValidator.PROP_REPLICA_NUM, "1",
                        WarehousePropertyValidator.PROP_PRIORITY, "50",
                        WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "2",
                        WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "10",
                        WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "0.8",
                        WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "750",
                        WarehousePropertyValidator.PROP_AVAILABILITY_ZONE, "us-east-1a"),
                Map.of());

        // size is immutable
        assertThatThrownBy(() -> WarehousePropertyValidator.validateAlterCNGroupProperties(
                current, Map.of(WarehousePropertyValidator.PROP_SIZE, "x8"), false))
                .isInstanceOf(DdlException.class);

        // replica_num rejected on primary with clear ALTER WAREHOUSE guidance
        assertThatThrownBy(() -> WarehousePropertyValidator.validateAlterCNGroupProperties(
                current, Map.of(WarehousePropertyValidator.PROP_REPLICA_NUM, "2"), true))
                .isInstanceOf(DdlException.class)
                .hasMessageContaining("ALTER WAREHOUSE");

        // replica_num allowed on secondary
        Map<String, String> secUpdated = WarehousePropertyValidator.validateAlterCNGroupProperties(
                current, Map.of(
                        WarehousePropertyValidator.PROP_REPLICA_NUM, "2",
                        WarehousePropertyValidator.PROP_COMMENT, "new comment"),
                false);
        assertThat(secUpdated)
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "2")
                .doesNotContainKey(WarehousePropertyValidator.PROP_COMMENT);

        // "" unsets mutable properties
        Map<String, String> unset = WarehousePropertyValidator.validateAlterCNGroupProperties(
                secUpdated,
                Map.of(
                        WarehousePropertyValidator.PROP_PRIORITY, "",
                        WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES, "",
                        WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT, "",
                        WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT, "",
                        WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT, "",
                        WarehousePropertyValidator.PROP_AVAILABILITY_ZONE, ""),
                false);
        assertThat(unset)
                .doesNotContainKey(WarehousePropertyValidator.PROP_PRIORITY)
                .doesNotContainKey(WarehousePropertyValidator.PROP_MIN_ROUTABLE_NODES)
                .doesNotContainKey(WarehousePropertyValidator.PROP_QQ_CONCURRENCY_LIMIT)
                .doesNotContainKey(WarehousePropertyValidator.PROP_QQ_MEM_USED_PCT_LIMIT)
                .doesNotContainKey(WarehousePropertyValidator.PROP_QQ_CPU_USED_PERMILLE_LIMIT)
                .doesNotContainKey(WarehousePropertyValidator.PROP_AVAILABILITY_ZONE)
                .containsEntry(WarehousePropertyValidator.PROP_SIZE, "x4")
                .containsEntry(WarehousePropertyValidator.PROP_REPLICA_NUM, "2");

        // Reject session.* and unknown keys on alter
        assertThatThrownBy(() -> WarehousePropertyValidator.validateAlterCNGroupProperties(
                current, Map.of("session.query_timeout", "30"), false))
                .isInstanceOf(DdlException.class);
        assertThatThrownBy(() -> WarehousePropertyValidator.validateAlterCNGroupProperties(
                current, Map.of("unknown_prop", "1"), false))
                .isInstanceOf(DdlException.class);
    }
}
