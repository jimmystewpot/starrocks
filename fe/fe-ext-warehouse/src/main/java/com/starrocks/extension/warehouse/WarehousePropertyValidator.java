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
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.StringLiteral;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Validates and normalizes properties for {@code CREATE WAREHOUSE} and {@code ALTER WAREHOUSE}.
 */
public final class WarehousePropertyValidator {
    private static final Logger LOG = LogManager.getLogger(WarehousePropertyValidator.class);

    public static final String PROP_COMMENT = "comment";
    public static final String PROP_SIZE = "size";
    public static final String PROP_REPLICA_NUM = "replica_num";
    public static final String PROP_SESSION_PREFIX = "session.";
    public static final String PROP_QQ_CONCURRENCY_LIMIT = "query_queue_concurrency_limit";
    public static final String PROP_QQ_MAX_QUEUED_QUERIES = "query_queue_max_queued_queries";
    public static final String PROP_QQ_PENDING_TIMEOUT_SECOND = "query_queue_pending_timeout_second";
    public static final String PROP_QQ_MEM_USED_PCT_LIMIT = "query_queue_mem_used_pct_limit";

    public static final String DEFAULT_SIZE = "x1";
    public static final int DEFAULT_REPLICA_NUM = 1;

    public static final Set<String> VALID_SIZES = Set.of(
            "x1", "x2", "x3", "x4", "x6", "x8", "x12", "x16", "x32", "x64");

    private static final String ALLOWED_CREATE_KEYS = String.join(", ", List.of(
            PROP_SIZE,
            PROP_REPLICA_NUM,
            PROP_COMMENT,
            PROP_SESSION_PREFIX + "<var>",
            PROP_QQ_CONCURRENCY_LIMIT,
            PROP_QQ_MAX_QUEUED_QUERIES,
            PROP_QQ_PENDING_TIMEOUT_SECOND,
            PROP_QQ_MEM_USED_PCT_LIMIT));

    private static final String ALLOWED_ALTER_KEYS = String.join(", ", List.of(
            PROP_REPLICA_NUM,
            PROP_COMMENT,
            PROP_SESSION_PREFIX + "<var>",
            PROP_QQ_CONCURRENCY_LIMIT,
            PROP_QQ_MAX_QUEUED_QUERIES,
            PROP_QQ_PENDING_TIMEOUT_SECOND,
            PROP_QQ_MEM_USED_PCT_LIMIT));

    private WarehousePropertyValidator() {
    }

    /**
     * Validates properties supplied during {@code CREATE WAREHOUSE} and populates defaults.
     * The {@link #PROP_COMMENT} key is accepted as valid and intentionally omitted from the
     * returned map so callers pass it directly to {@link ManagedWarehouse#create}.
     *
     * @param props raw property map (may be null or empty)
     * @return validated and normalized property map (excluding {@code comment})
     * @throws DdlException if any property key or value is invalid
     */
    public static Map<String, String> validateCreateProperties(Map<String, String> props) throws DdlException {
        Map<String, String> result = new LinkedHashMap<>();
        VariableMgr variableMgr = null;

        if (props != null) {
            for (Map.Entry<String, String> entry : props.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                if (key == null || value == null) {
                    throw new DdlException("Warehouse property key and value cannot be null");
                }

                if (PROP_SIZE.equals(key)) {
                    validateSize(value);
                    result.put(PROP_SIZE, value);
                } else if (PROP_REPLICA_NUM.equals(key)) {
                    int replicaNum = validateReplicaNum(value);
                    result.put(PROP_REPLICA_NUM, String.valueOf(replicaNum));
                } else if (PROP_COMMENT.equals(key)) {
                    // Comment is stored directly on Warehouse.comment rather than in properties.
                } else if (key.startsWith(PROP_SESSION_PREFIX)) {
                    if (variableMgr == null) {
                        variableMgr = new VariableMgr();
                    }
                    String varName = extractSessionVarName(key);
                    validateSessionVariable(variableMgr, varName, value);
                    putSessionVariableCaseInsensitive(result, key, value);
                } else if (isQueryQueueProperty(key)) {
                    result.put(key, validateQueryQueueProperty(key, value));
                } else {
                    throw new DdlException("Unknown warehouse property '" + key
                            + "'. Allowed properties: " + ALLOWED_CREATE_KEYS);
                }
            }
        }

        result.putIfAbsent(PROP_SIZE, DEFAULT_SIZE);
        result.putIfAbsent(PROP_REPLICA_NUM, String.valueOf(DEFAULT_REPLICA_NUM));
        return result;
    }

    /**
     * Validates property updates supplied during {@code ALTER WAREHOUSE} and merges them onto
     * the existing properties. Empty string {@code ""} unsets {@code session.*} or
     * {@code query_queue_*} overrides. The {@link #PROP_COMMENT} key is accepted as valid and
     * intentionally omitted from the returned map so callers pass it directly to
     * {@link ManagedWarehouse#withProperties}.
     *
     * @param current current warehouse properties (may be null)
     * @param updates update entries to apply (may be null or empty)
     * @return merged validated properties (excluding {@code comment})
     * @throws DdlException if any updated property key is immutable, unknown, or has an invalid value
     */
    public static Map<String, String> validateAlterProperties(Map<String, String> current,
                                                              Map<String, String> updates) throws DdlException {
        Map<String, String> merged = current == null ? new LinkedHashMap<>() : new LinkedHashMap<>(current);
        merged.remove(PROP_COMMENT);
        if (updates == null || updates.isEmpty()) {
            return merged;
        }

        VariableMgr variableMgr = null;
        for (Map.Entry<String, String> entry : updates.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (key == null || value == null) {
                throw new DdlException("Warehouse property key and value cannot be null");
            }

            if (PROP_SIZE.equals(key)) {
                throw new DdlException("Warehouse property '" + PROP_SIZE
                        + "' is immutable and cannot be altered. Mutable properties: " + ALLOWED_ALTER_KEYS);
            } else if (PROP_COMMENT.equals(key)) {
                // Comment is stored on Warehouse.comment via ManagedWarehouse.withProperties.
            } else if (PROP_REPLICA_NUM.equals(key)) {
                int replicaNum = validateReplicaNum(value);
                merged.put(PROP_REPLICA_NUM, String.valueOf(replicaNum));
            } else if (key.startsWith(PROP_SESSION_PREFIX)) {
                String varName = extractSessionVarName(key);
                if (value.isEmpty()) {
                    boolean removed = removeSessionVariableCaseInsensitive(merged, key);
                    if (!removed) {
                        if (variableMgr == null) {
                            variableMgr = new VariableMgr();
                        }
                        validateSessionVariableName(variableMgr, varName);
                    }
                } else {
                    if (variableMgr == null) {
                        variableMgr = new VariableMgr();
                    }
                    validateSessionVariable(variableMgr, varName, value);
                    putSessionVariableCaseInsensitive(merged, key, value);
                }
            } else if (isQueryQueueProperty(key)) {
                if (value.isEmpty()) {
                    merged.remove(key);
                } else {
                    merged.put(key, validateQueryQueueProperty(key, value));
                }
            } else {
                throw new DdlException("Unknown or immutable warehouse property '" + key
                        + "'. Allowed mutable properties: " + ALLOWED_ALTER_KEYS);
            }
        }
        return merged;
    }

    private static void validateSize(String size) throws DdlException {
        if (!VALID_SIZES.contains(size)) {
            throw new DdlException("Invalid warehouse size '" + size
                    + "'. Valid sizes: x1, x2, x3, x4, x6, x8, x12, x16, x32, x64");
        }
    }

    private static int validateReplicaNum(String value) throws DdlException {
        int replicaNum;
        try {
            replicaNum = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new DdlException("Invalid " + PROP_REPLICA_NUM + " '" + value + "': must be an integer");
        }
        int maxReplica = Math.max(1, Config.lake_warehouse_max_compute_replica);
        if (replicaNum < 1 || replicaNum > maxReplica) {
            throw new DdlException("Invalid " + PROP_REPLICA_NUM + " " + replicaNum
                    + ": must be between 1 and " + maxReplica);
        }
        return replicaNum;
    }

    private static String extractSessionVarName(String key) throws DdlException {
        String varName = key.substring(PROP_SESSION_PREFIX.length());
        if (varName.isEmpty()) {
            throw new DdlException("Session variable name cannot be empty in property '" + key + "'");
        }
        if (SessionVariable.WAREHOUSE_NAME.equalsIgnoreCase(varName)) {
            throw new DdlException("Cannot override '" + SessionVariable.WAREHOUSE_NAME
                    + "' via warehouse session properties");
        }
        return varName;
    }

    private static void validateSessionVariableName(VariableMgr variableMgr, String varName) throws DdlException {
        SystemVariable sysVar = new SystemVariable(varName, new StringLiteral(""));
        variableMgr.checkSystemVariableExist(sysVar);
        variableMgr.checkUpdate(sysVar);
    }

    private static void validateSessionVariable(VariableMgr variableMgr, String varName, String value)
            throws DdlException {
        SystemVariable sysVar = new SystemVariable(varName, new StringLiteral(value));
        SessionVariable probe = variableMgr.newSessionVariable();
        variableMgr.setSystemVariable(probe, sysVar, true);
        validateSessionVariableDomain(varName, value, probe);
    }

    private static void validateSessionVariableDomain(String varName, String value, SessionVariable probe)
            throws DdlException {
        if (SessionVariable.QUERY_TIMEOUT.equalsIgnoreCase(varName)) {
            int timeout = probe.getQueryTimeoutS();
            if (timeout < 1 || timeout > SessionVariable.MAX_QUERY_TIMEOUT) {
                throw new DdlException("Invalid session." + varName + " " + value
                        + ": must be between 1 and " + SessionVariable.MAX_QUERY_TIMEOUT);
            }
        } else if (SessionVariable.INSERT_TIMEOUT.equalsIgnoreCase(varName)) {
            int timeout = probe.getInsertTimeoutS();
            if (timeout < 1 || timeout > SessionVariable.MAX_QUERY_TIMEOUT) {
                throw new DdlException("Invalid session." + varName + " " + value
                        + ": must be between 1 and " + SessionVariable.MAX_QUERY_TIMEOUT);
            }
        } else if (SessionVariable.NEW_PLANNER_OPTIMIZER_TIMEOUT.equalsIgnoreCase(varName)) {
            if (probe.getOptimizerExecuteTimeout() < 1) {
                throw new DdlException("Invalid session." + varName + " " + value + ": must be >= 1");
            }
        } else if (SessionVariable.CHUNK_SIZE.equalsIgnoreCase(varName)) {
            if (probe.getChunkSize() < 1 || probe.getChunkSize() > 65535) {
                throw new DdlException("Invalid session." + varName + " " + value
                        + ": must be between 1 and 65535");
            }
        } else if (SessionVariable.EXEC_MEM_LIMIT.equalsIgnoreCase(varName)) {
            if (probe.getMaxExecMemByte() < SessionVariable.MIN_EXEC_MEM_LIMIT) {
                throw new DdlException("Invalid session." + varName + " " + value
                        + ": must be >= " + SessionVariable.MIN_EXEC_MEM_LIMIT);
            }
        } else if (SessionVariable.QUERY_MEM_LIMIT.equalsIgnoreCase(varName)) {
            if (probe.getQueryMemLimit() < 0) {
                throw new DdlException("Invalid session." + varName + " " + value + ": must be >= 0");
            }
        } else if (SessionVariable.LOAD_MEM_LIMIT.equalsIgnoreCase(varName)) {
            if (probe.getLoadMemLimit() < 0) {
                throw new DdlException("Invalid session." + varName + " " + value + ": must be >= 0");
            }
        } else if (SessionVariable.SQL_SELECT_LIMIT.equalsIgnoreCase(varName)) {
            if (probe.getSqlSelectLimit() < 0) {
                throw new DdlException("Invalid session." + varName + " " + value + ": must be >= 0");
            }
        } else if (SessionVariable.TIME_ZONE.equalsIgnoreCase(varName)) {
            TimeUtils.checkTimeZoneValidAndStandardize(value);
        } else if ("prefer_join_method".equalsIgnoreCase(varName)) {
            if (!"broadcast".equalsIgnoreCase(value) && !"shuffle".equalsIgnoreCase(value)) {
                throw new DdlException("Invalid session." + varName + " '" + value
                        + "': must be 'broadcast' or 'shuffle'");
            }
        }
    }

    private static boolean isQueryQueueProperty(String key) {
        return PROP_QQ_CONCURRENCY_LIMIT.equals(key)
                || PROP_QQ_MAX_QUEUED_QUERIES.equals(key)
                || PROP_QQ_PENDING_TIMEOUT_SECOND.equals(key)
                || PROP_QQ_MEM_USED_PCT_LIMIT.equals(key);
    }

    private static String validateQueryQueueProperty(String key, String value) throws DdlException {
        if (!Config.enable_query_queue_v2) {
            LOG.warn("Warehouse property '{}' is set while Config.enable_query_queue_v2=false; "
                    + "per-warehouse query queue overrides are ignored under Query Queue V1", key);
        }
        if (PROP_QQ_CONCURRENCY_LIMIT.equals(key) || PROP_QQ_MAX_QUEUED_QUERIES.equals(key)) {
            int parsed = parseInt(key, value);
            if (parsed < 0) {
                throw new DdlException("Invalid " + key + " " + parsed + ": must be >= 0");
            }
            return String.valueOf(parsed);
        } else if (PROP_QQ_PENDING_TIMEOUT_SECOND.equals(key)) {
            int parsed = parseInt(key, value);
            if (parsed <= 0) {
                throw new DdlException("Invalid " + key + " " + parsed + ": must be > 0");
            }
            return String.valueOf(parsed);
        } else if (PROP_QQ_MEM_USED_PCT_LIMIT.equals(key)) {
            double parsed;
            try {
                parsed = Double.parseDouble(value);
            } catch (NumberFormatException e) {
                throw new DdlException("Invalid " + key + " '" + value + "': must be a number in [0.0, 1.0]");
            }
            if (Double.isNaN(parsed) || Double.isInfinite(parsed) || parsed < 0.0 || parsed > 1.0) {
                throw new DdlException("Invalid " + key + " '" + value
                        + "': must be in (0.0, 1.0] or 0 to disable");
            }
            return String.valueOf(parsed);
        } else {
            throw new DdlException("Unexpected query queue property: " + key);
        }
    }

    private static int parseInt(String key, String value) throws DdlException {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new DdlException("Invalid " + key + " '" + value + "': must be an integer");
        }
    }

    private static void putSessionVariableCaseInsensitive(Map<String, String> target, String key, String value) {
        removeSessionVariableCaseInsensitive(target, key);
        target.put(key, value);
    }

    private static boolean removeSessionVariableCaseInsensitive(Map<String, String> target, String key) {
        return target.entrySet().removeIf(e -> e.getKey().equalsIgnoreCase(key));
    }
}
