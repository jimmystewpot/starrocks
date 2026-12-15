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

package com.starrocks.lake;

import com.google.common.collect.Lists;
import com.staros.client.StarClientException;
import com.staros.proto.FilePathInfo;
import com.staros.proto.FileStoreInfo;
import com.staros.proto.FileStoreType;
import com.staros.proto.S3FileStoreInfo;
import com.staros.proto.ShardGroupInfo;
import com.staros.proto.ShardInfo;
import com.staros.proto.StatusCode;
import com.staros.proto.WorkerGroupDetailInfo;
import com.staros.proto.WorkerInfo;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.MaterializedViewHandler;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.alter.SchemaChangeJobV2;
import com.starrocks.alter.reshard.SplitTabletJob;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.catalog.ColocateTableIndex;
import com.starrocks.catalog.ColocateTableIndex.GroupId;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DistributionInfo;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionType;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.concurrent.lock.LockManager;
import com.starrocks.lake.snapshot.ClusterSnapshotJob;
import com.starrocks.lake.snapshot.ClusterSnapshotJob.ClusterSnapshotJobState;
import com.starrocks.lake.snapshot.ClusterSnapshotMgr;
import com.starrocks.lake.snapshot.ClusterSnapshotUtils;
import com.starrocks.metric.MetricRepo;
import com.starrocks.persist.EditLog;
import com.starrocks.proto.DeleteTabletRequest;
import com.starrocks.proto.DeleteTabletResponse;
import com.starrocks.proto.StatusPB;
import com.starrocks.pseudocluster.PseudoBackend;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.NodeMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.SharedDataStorageVolumeMgr;
import com.starrocks.server.StorageVolumeMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.SystemInfoService;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.transaction.GtidGenerator;
import com.starrocks.utframe.MockedWarehouseManager;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.cngroup.CRAcquireContext;
import com.starrocks.warehouse.cngroup.ComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResource;
import com.starrocks.warehouse.cngroup.WarehouseComputeResourceProvider;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class StarMgrMetaSyncerTest {
    private static final Logger LOG = LogManager.getLogger(StarMgrMetaSyncerTest.class);

    @Mocked
    private GlobalStateMgr globalStateMgr;

    @Mocked
    private NodeMgr nodeMgr;

    @Mocked
    private SystemInfoService systemInfoService;

    @Mocked
    private StarOSAgent starOSAgent;

    @Mocked
    private ColocateTableIndex colocateTableIndex;

    @Mocked
    private LocalMetastore localMetastore;

    @Mocked
    private EditLog editLog;

    private ClusterSnapshotMgr clusterSnapshotMgr = new ClusterSnapshotMgr();
    private TabletReshardJobMgr tabletReshardJobMgr = new TabletReshardJobMgr();
    private StorageVolumeMgr storageVolumeMgr = new SharedDataStorageVolumeMgr();

    // PACK shard group ids surfaced by ColocateRangeMgr. Tests mutate this to register
    // live PACK groups that must not be reaped.
    private Set<Long> packShardGroupIds = new HashSet<>();

    private StarMgrMetaSyncer starMgrMetaSyncer;

    long shardGroupId = 12L;

    long tableId = 15L;

    private AtomicLong nextId = new AtomicLong(0);

    private long originalCleanConfigValue;

    @BeforeEach
    public void setUp() throws Exception {
        originalCleanConfigValue = Config.shard_group_clean_threshold_sec;
        long dbId = 1L;
        long tableId = 2L;
        long partitionId = 3L;
        long physicalPartitionId = 4L;


        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                minTimes = 0;
                result = globalStateMgr;

                GlobalStateMgr.getServingState();
                minTimes = 0;
                result = globalStateMgr;
            }
        };

        new Expectations(globalStateMgr) {
            {
                globalStateMgr.getNodeMgr();
                minTimes = 0;
                result = nodeMgr;

                globalStateMgr.getLocalMetastore();
                minTimes = 0;
                result = localMetastore;

                globalStateMgr.getStarOSAgent();
                minTimes = 0;
                result = starOSAgent;

                globalStateMgr.getLockManager();
                minTimes = 0;
                result = new LockManager();

                globalStateMgr.getGtidGenerator();
                minTimes = 0;
                result = new GtidGenerator();

                globalStateMgr.getClusterSnapshotMgr();
                minTimes = 0;
                result = clusterSnapshotMgr;

                globalStateMgr.getStorageVolumeMgr();
                minTimes = 0;
                result = storageVolumeMgr;

                globalStateMgr.getColocateTableIndex();
                minTimes = 0;
                result = colocateTableIndex;

                // StarMgrMetaSyncer.runAfterLeaseValid() only runs the destructive shard/worker deletion when
                // the captured leader lease is still valid; keep it valid so tests exercise that path.
                globalStateMgr.isLeaderLeaseValid((com.starrocks.server.LeaderLease) any);
                minTimes = 0;
                result = true;
            }
        };

        // PACK shard groups live in ColocateRangeMgr, surfaced via getAllPackShardGroupIds().
        // Default to an empty set so getAllPartitionShardGroupId() does not NPE on addAll(null);
        // tests mutate packShardGroupIds to register live PACK groups.
        new Expectations() {
            {
                colocateTableIndex.getAllPackShardGroupIds();
                minTimes = 0;
                result = packShardGroupIds;
            }
        };

        new Expectations() {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                minTimes = 0;
                result = 1;

                systemInfoService.getBackend(1);
                minTimes = 0;
                result = new Backend(10001, "host1", 1001);
            }
        };

        new Expectations(nodeMgr) {
            {
                nodeMgr.getClusterInfo();
                minTimes = 0;
                result = systemInfoService;
            }
        };

        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(dbId, dbName);
            }

            @Mock
             public List<Long> getDbIdsIncludeRecycleBin() {
                return Stream.of(dbId).collect(Collectors.toList());
            }

            @Mock
            public ColocateTableIndex getColocateTableIndex() {
                return colocateTableIndex;
            }

            @Mock
            public Database getDbIncludeRecycleBin(long dbId) {
                return new Database(dbId, "test");
            }

            @Mock
            public List<Table> getTablesIncludeRecycleBin(Database db) {
                List<Column> baseSchema = new ArrayList<>();
                KeysType keysType = KeysType.AGG_KEYS;
                PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
                DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
                Table table = new LakeTable(tableId, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);
                List<Table> tableList = new ArrayList<>();
                tableList.add(table);
                return tableList;
            }

            @Mock
            public Collection<Partition> getAllPartitionsIncludeRecycleBin(OlapTable tbl) {
                MaterializedIndex baseIndex = new MaterializedIndex();
                baseIndex.setShardGroupId(shardGroupId);
                DistributionInfo distributionInfo = new HashDistributionInfo();
                return Lists.newArrayList(new Partition(partitionId, physicalPartitionId,
                        "p1", baseIndex, distributionInfo));
            }
        };
        // Stub getTabletReshardJobMgr() via MockUp rather than Expectations: TabletReshardJobMgr is a
        // FrontendDaemon (a Thread), which jmockit cannot cascade-mock inside an Expectations block.
        new MockUp<GlobalStateMgr>() {
            @Mock
            public TabletReshardJobMgr getTabletReshardJobMgr() {
                return tabletReshardJobMgr;
            }
        };

        UtFrameUtils.mockInitWarehouseEnv();

        // skip all the initialization in MetricRepo
        MetricRepo.hasInit = true;
        starMgrMetaSyncer = new StarMgrMetaSyncer();
    }

    @AfterEach
    public void tearDown() {
        Config.shard_group_clean_threshold_sec = originalCleanConfigValue;
    }

    @Test
    public void testNormal() throws Exception {
        Config.shard_group_clean_threshold_sec = 0;
        List<Long> allShardGroupId = Stream.of(1L, 2L, 3L, 4L, 12L).collect(Collectors.toList());
        // build shardGroupInfos

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public List<ShardGroupInfo> listShardGroup() {
                return shardGroupInfos;
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        starMgrMetaSyncer.runAfterLeaseValid();
        Assertions.assertEquals(1, starOSAgent.listShardGroup().size());
    }

    @Test
    public void testDeleteUnusedWorker() throws Exception {
        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                List<Backend> backends = new ArrayList<>();
                Backend be1 = new Backend(10001, "host1", 1001);
                be1.setStarletPort(888);
                backends.add(be1);
                Backend be2 = new Backend(10002, "host2", 1002);
                backends.add(be2);
                return backends;
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                List<ComputeNode> computeNodes = new ArrayList<>();
                ComputeNode cn1 = new ComputeNode(10003, "host3", 1003);
                cn1.setStarletPort(999);
                computeNodes.add(cn1);
                ComputeNode cn2 = new ComputeNode(10004, "host4", 1004);
                computeNodes.add(cn2);
                return computeNodes;
            }
        };
        new MockUp<StarOSAgent>() {
            @Mock
            public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                return Lists.newArrayList(
                        WorkerInfo.newBuilder().setWorkerId(1L).setIpPort("host0:777").build(),
                        WorkerInfo.newBuilder().setWorkerId(2L).setIpPort("host1:888").build(),
                        WorkerInfo.newBuilder().setWorkerId(3L).setIpPort("host3:999").build(),
                        WorkerInfo.newBuilder().setWorkerId(4L).setIpPort("host5:1000").build());
            }
        };

        Assertions.assertEquals(2, starMgrMetaSyncer.deleteUnusedWorker());
    }

    @Test
    public void testSyncTableMetaDbNotExist() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return null;
            }

            @Mock
            public Database getDb(long dbId) {
                return null;
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(1000L);
            }
        };

        Assertions.assertThrows(DdlException.class, () -> starMgrMetaSyncer.syncTableMeta("db", "table", true));
        starMgrMetaSyncer.syncTableMetaAndColocationInfo();
    }

    @Test
    public void testSyncTableMetaTableNotExist() throws Exception {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(100, dbName);
            }
        };

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return null;
            }
        };

        Assertions.assertThrows(DdlException.class, () -> starMgrMetaSyncer.syncTableMeta("db", "table", true));
    }

    @Test
    public void testSyncTableMetaIgnoresMissingShardGroupForRecycleBinPartition() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        long liveShardGroupId = 10000;
        long recycledShardGroupId = 10001;

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        OlapTable table = new LakeTable(tableId, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        MaterializedIndex liveIndex = new MaterializedIndex();
        liveIndex.setShardGroupId(liveShardGroupId);
        liveIndex.getTablets().add(new LakeTablet(10));
        Partition livePartition = new Partition(101, 201, "p_live", liveIndex, defaultDistributionInfo);
        table.addPartition(livePartition);

        MaterializedIndex recycledIndex = new MaterializedIndex();
        recycledIndex.setShardGroupId(recycledShardGroupId);
        recycledIndex.getTablets().add(new LakeTablet(20));
        Partition recycledPartition = new Partition(102, 202, "p_recycled", recycledIndex, defaultDistributionInfo);

        Database db = new Database(dbId, "db");
        Set<Long> deletedShardIds = new HashSet<>();

        new Expectations(localMetastore) {
            {
                localMetastore.getTable(dbId, tableId);
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin(table);
                result = Lists.newArrayList(livePartition, recycledPartition);
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                if (groupId == liveShardGroupId) {
                    return Lists.newArrayList(10L, 11L);
                }
                if (groupId == recycledShardGroupId) {
                    throw new DdlException("arbitrary message",
                            new StarClientException(StatusCode.NOT_EXIST, "arbitrary cause message"));
                }
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table, false));
        Assertions.assertEquals(new HashSet<>(Lists.newArrayList(11L)), deletedShardIds);
    }

    @Test
    @Disabled
    public void testSyncTableMeta() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        List<Long> shards = new ArrayList<>();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return new Database(dbId, dbName);
            }

            @Mock
            public Database getDb(long id) {
                return new Database(id, "aaa");
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(dbId);
            }
        };

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        Table table = new LakeTable(tableId, "bbb", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return table;
            }

            @Mock
            public Table getTable(long tableId) {
                return table;
            }

            @Mock
            public List<Table> getTables() {
                return Lists.newArrayList(table);
            }
        };

        new MockUp<MaterializedIndex>() {
            @Mock
            public List<Tablet> getTablets() {
                List<Tablet> tablets = new ArrayList<>();
                tablets.add(new LakeTablet(111));
                tablets.add(new LakeTablet(222));
                tablets.add(new LakeTablet(333));
                return tablets;
            }
        };

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getShardGroupId() {
                return 444;
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                return shards;
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                shards.removeAll(shardIds);
            }
        };

        new MockUp<ColocateTableIndex>() {
            @Mock
            public boolean isMetaGroupColocateTable(long tableId) {
                return true;
            }

            @Mock
            public void updateLakeTableColocationInfo(OlapTable olapTable, boolean isJoin,
                                                      GroupId expectGroupId) throws DdlException {
                return;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return null;
            }
        };

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        starMgrMetaSyncer.syncTableMeta("db", "table", true);
        Assertions.assertEquals(3, shards.size());

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(444L);
        starMgrMetaSyncer.syncTableMetaAndColocationInfo();
        Assertions.assertEquals(3, shards.size());
        Assertions.assertEquals((long) shards.get(0), 111L);
        Assertions.assertEquals((long) shards.get(1), 222L);
        Assertions.assertEquals((long) shards.get(2), 333L);
    }

    @Test
    public void testDeleteTabletsIgnoreInvalidArgumentError() {
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        List<Long> allShardGroupId = Lists.newArrayList(groupIdToClear);
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                    .addAllShardIds(allShardIds)
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                if (groupId == groupIdToClear) {
                    return allShardIds;
                } else {
                    return Lists.newArrayList();
                }
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<WarehouseComputeResourceProvider>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INVALID_ARGUMENT.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // can delete the shards, because the error is INVALID_ARGUMENT
        Assertions.assertEquals(0, allShardIds.size());
    }

    @Test
    public void testDeleteTabletWithExceptionNoCleanUp(@Mocked BrpcProxy brpcProxy)
            throws ExecutionException, InterruptedException {
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        List<Long> allShardGroupId = Lists.newArrayList(groupIdToClear);
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        for (long groupId : allShardGroupId) {
            ShardGroupInfo info = ShardGroupInfo.newBuilder()
                    .setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                    .addAllShardIds(allShardIds)
                    .build();
            shardGroupInfos.add(info);
        }

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws
                    StarClientException {
                allShardGroupId.removeAll(groupIds);
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                if (groupId == groupIdToClear) {
                    return allShardIds;
                } else {
                    return Lists.newArrayList();
                }
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<WarehouseComputeResourceProvider>() {
            @Mock
            public boolean isResourceAvailable(ComputeResource computeResource) {
                return true;
            }
        };

        PseudoBackend.PseudoLakeService lakeService = new PseudoBackend.PseudoLakeService();
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return lakeService;
            }
        };
        new Expectations(lakeService) {
            {
                lakeService.deleteTablet((DeleteTabletRequest) any);
                result = new RpcException("127.0.0.1", "mocked rpc exception");
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());


        Future<DeleteTabletResponse> future = new CompletableFuture<>();
        new Expectations(lakeService) {
            {
                lakeService.deleteTablet((DeleteTabletRequest) any);
                result = future;
            }
        };
        new Expectations(future) {
            {
                future.get();
                result = new InterruptedException();
                result = new Exception();
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());
    }

    @Test
    public void testDeleteShardAndShardGroupWithForceAndGetShardException() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        // case get shard info failed, should also delete shards
        {
            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                    return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
                }

                @Mock
                public List<Long> listShard(long groupId) {
                    return allShardIds;
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) {
                    allShardIds.removeAll(shardIds);
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                    throw new StarClientException(StatusCode.INTERNAL, "failed to get shard info");
                }
            };

            Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
            Assertions.assertEquals(0, allShardIds.size());
        }
        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteShardAndShardGroupWithForceAndDeleteException() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);
        // case: delete shards failed, should also delete shards
        {
            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                    return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
                }

                @Mock
                public List<Long> listShard(long groupId) {
                    return allShardIds;
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) throws DdlException {
                    throw new DdlException("delete shard failed..");
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                    ShardInfo.Builder builder = ShardInfo.newBuilder();
                    builder.setShardId(1000L);

                    FilePathInfo.Builder filePathBuilder = FilePathInfo.newBuilder();
                    FileStoreInfo.Builder fsBuilder = filePathBuilder.getFsInfoBuilder();

                    S3FileStoreInfo.Builder s3FsBuilder = fsBuilder.getS3FsInfoBuilder();
                    s3FsBuilder.setBucket("test-bucket");
                    s3FsBuilder.setRegion("test-region");

                    fsBuilder.setFsType(FileStoreType.S3);
                    fsBuilder.setFsKey("test-bucket");
                    fsBuilder.setS3FsInfo(s3FsBuilder.build());
                    FileStoreInfo fsInfo = fsBuilder.build();

                    filePathBuilder.setFsInfo(fsInfo);
                    filePathBuilder.setFullPath("s3://test-bucket/1/");

                    builder.setFilePath(filePathBuilder);
                    return builder.build();
                }
            };

            Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
            Assertions.assertEquals(4, allShardIds.size());
        }
        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteShardAndShardGroupWithForce() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = true;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);
        // iterate 1: delete all shards
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                return allShardIds;
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }

            @Mock
            public ShardInfo getShardInfo(long shardId, long workerGroupId) throws StarClientException {
                ShardInfo.Builder builder = ShardInfo.newBuilder();
                builder.setShardId(1000L);

                FilePathInfo.Builder filePathBuilder = FilePathInfo.newBuilder();
                FileStoreInfo.Builder fsBuilder = filePathBuilder.getFsInfoBuilder();

                S3FileStoreInfo.Builder s3FsBuilder = fsBuilder.getS3FsInfoBuilder();
                s3FsBuilder.setBucket("test-bucket");
                s3FsBuilder.setRegion("test-region");

                fsBuilder.setFsType(FileStoreType.S3);
                fsBuilder.setFsKey("test-bucket");
                fsBuilder.setS3FsInfo(s3FsBuilder.build());
                FileStoreInfo fsInfo = fsBuilder.build();

                filePathBuilder.setFsInfo(fsInfo);
                filePathBuilder.setFullPath("s3://test-bucket/1/");

                builder.setFilePath(filePathBuilder);
                return builder.build();
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertEquals(0, allShardIds.size());


        // iterate 2: delete empty group (shards has been deleted by iterate 1)
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) throws StarClientException {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertEquals(0, shardGroupInfos.size());

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    // A range-colocate PACK shard group lives in ColocateRangeMgr (surfaced via
    // getAllPackShardGroupIds), not on any PhysicalPartition. It must be reported as FE-known
    // and never reaped by deleteUnusedShardAndShardGroup, even when older than the threshold.
    @Test
    public void testPackShardGroupNotReapedWhenStillReferenced() {
        boolean oldForceDelete = Config.meta_sync_force_delete_shard_meta;
        long oldCleanThreshold = Config.shard_group_clean_threshold_sec;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;

        long packGroupId = 7777L;
        packShardGroupIds.add(packGroupId);

        // The PACK group id must be part of the FE-known shard group set.
        Set<Long> feKnown = Deencapsulation.invoke(starMgrMetaSyncer, "getAllPartitionShardGroupId");
        Assertions.assertTrue(feKnown.contains(packGroupId));

        // An old PACK group present in StarOS must NOT be selected for deletion.
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        shardGroupInfos.add(ShardGroupInfo.newBuilder()
                .setGroupId(packGroupId)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(0L))
                .putLabels("indexId", String.valueOf(0L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .build());
        List<Long> deletedGroups = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                deletedGroups.addAll(groupIds);
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertFalse(deletedGroups.contains(packGroupId));
        Assertions.assertEquals(1, shardGroupInfos.size());

        Config.meta_sync_force_delete_shard_meta = oldForceDelete;
        Config.shard_group_clean_threshold_sec = oldCleanThreshold;
    }

    // A reshard leaves the pre-split parent shard group orphaned in StarOS. While an unexpired
    // automated snapshot covers the pre-reshard state, deleteUnusedShardAndShardGroup must not reap
    // it; once every covering snapshot expires it is reaped normally.
    @Test
    public void testReshardParentShardGroupRetainedByClusterSnapshot() {
        boolean oldForceDelete = Config.meta_sync_force_delete_shard_meta;
        long oldCleanThreshold = Config.shard_group_clean_threshold_sec;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;

        long reshardTableId = 6L;
        long orphanGroupId = shardGroupId + 100; // not part of the FE-known shard group set

        SplitTabletJob reshardJob = new SplitTabletJob(1L, 66L, reshardTableId, Map.of());
        Deencapsulation.setField(reshardJob, "jobState", TabletReshardJob.JobState.FINISHED);
        Deencapsulation.setField(reshardJob, "finishedTimeMs", 1000L);
        tabletReshardJobMgr.getTabletReshardJobs().put(reshardJob.getJobId(), reshardJob);

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        shardGroupInfos.add(ShardGroupInfo.newBuilder()
                .setGroupId(orphanGroupId)
                .putLabels("tableId", String.valueOf(reshardTableId))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .build());
        List<Long> deletedGroups = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                return Lists.newArrayList();
            }

            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                deletedGroups.addAll(groupIds);
            }
        };

        MaterializedViewHandler rollupHandler = new MaterializedViewHandler();
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public MaterializedViewHandler getRollupHandler() {
                return rollupHandler;
            }

            @Mock
            public SchemaChangeHandler getSchemaChangeHandler() {
                return schemaChangeHandler;
            }
        };

        final long[] boundary = {0L};
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isAutomatedSnapshotOn() {
                return true;
            }

            @Mock
            public long getSafeDeletionTimeMs() {
                return boundary[0];
            }
        };

        // Covered by an unexpired automated snapshot (reshard finished at/after the boundary): retained.
        boundary[0] = 1000L;
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertFalse(deletedGroups.contains(orphanGroupId));

        // Every covering snapshot expired (reshard finished before the boundary): reaped.
        boundary[0] = 2000L;
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        Assertions.assertTrue(deletedGroups.contains(orphanGroupId));

        Config.meta_sync_force_delete_shard_meta = oldForceDelete;
        Config.shard_group_clean_threshold_sec = oldCleanThreshold;
    }

    @Test
    public void testDeleteShardAndShardGroupWithoutForce() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        int numOfShards = allShardIds.size();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                if (groupId == groupIdToClear) {
                    return allShardIds;
                } else {
                    return Lists.newArrayList();
                }
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = new ArrayList<>(request.tabletIds);
                return CompletableFuture.completedFuture(resp);
            }
        };
        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");
        // No shards deleted
        Assertions.assertEquals(numOfShards, allShardIds.size());

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testSyncTableMetaInternal() throws Exception {
        long dbId = 100;
        long tableId = 1000;
        List<Long> shards = new ArrayList<>();
        Database db = new Database(dbId, "db");

        new MockUp<GlobalStateMgr>() {
            @Mock
            public Database getDb(String dbName) {
                return db;
            }

            @Mock
            public Database getDb(long id) {
                return db;
            }

            @Mock
            public List<Long> getDbIds() {
                return Lists.newArrayList(dbId);
            }
        };

        List<Column> baseSchema = new ArrayList<>();
        KeysType keysType = KeysType.AGG_KEYS;
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
        Table table = new LakeTable(tableId, "bbb", baseSchema, keysType, partitionInfo, defaultDistributionInfo);

        new MockUp<Database>() {
            @Mock
            public Table getTable(String tableName) {
                return table;
            }

            @Mock
            public Table getTable(long tableId) {
                return table;
            }

            @Mock
            public List<Table> getTables() {
                return Lists.newArrayList(table);
            }
        };

        new MockUp<MaterializedIndex>() {
            @Mock
            public List<Tablet> getTablets() {
                List<Tablet> tablets = new ArrayList<>();
                tablets.add(new LakeTablet(111));
                tablets.add(new LakeTablet(222));
                tablets.add(new LakeTablet(333));
                return tablets;
            }
        };

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getShardGroupId() {
                return 444;
            }
        };

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) throws DdlException {
                return shards;
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                shards.removeAll(shardIds);
            }
        };

        new MockUp<ColocateTableIndex>() {
            @Mock
            public boolean isMetaGroupColocateTable(long tableId) {
                return true;
            }

            @Mock
            public void updateLakeTableColocationInfo(OlapTable olapTable, boolean isJoin,
                                                      GroupId expectGroupId) throws DdlException {
                return;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public ComputeNode getBackendOrComputeNode(long nodeId) {
                return null;
            }
        };

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(3, shards.size());

        // test aggregator
        new MockUp<LakeAggregator>() {
            @Mock
            public static ComputeNode chooseAggregatorNode(ComputeResource computeResource,
                                                           java.util.Collection<ComputeNode> candidateNodes) {
                return null;
            }
        };
        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        OlapTable olapTable = (OlapTable) table;
        olapTable.setFileBundling(true);
        Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, olapTable, true));
        Assertions.assertEquals(3, shards.size());

        shards.clear();
        shards.add(111L);
        shards.add(222L);
        shards.add(333L);
        shards.add(555L);
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isMaterializedIndexInClusterSnapshotInfo(
                    long dbId, long tableId, long partId, long physicalPartId, long indexId) {
                return tableId == 4245L;
            }

            @Mock
            public boolean isShardGroupIdInClusterSnapshotInfo(
                    long dbId, long tableId, long partId, long physicalPartId, long shardGroupId) {
                return tableId == 5424L;
            }
        };
        long oldTblId = table.getId();
        table.setId(4245L);
        Assertions.assertTrue(!starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(4, shards.size());

        table.setId(5424L);
        Assertions.assertTrue(!starMgrMetaSyncer.syncTableMetaInternal(db, (OlapTable) table, true));
        Assertions.assertEquals(4, shards.size());

        table.setId(oldTblId);
    }

    @Test
    public void testSyncTableMetaProtectsSharedShardGroupInSnapshot() throws Exception {
        long dbId = 100L;
        long tableId = 1000L;
        long parentId = 100L;
        long oldPhysicalId = 101L;
        long newPhysicalId = 102L;
        long sharedGroupId = 200L;

        Database db = new Database(dbId, "db");
        OlapTable table = new LakeTable(tableId, "table", new ArrayList<>(), KeysType.AGG_KEYS,
                new PartitionInfo(PartitionType.RANGE), new HashDistributionInfo());

        MaterializedIndex oldIndex = new MaterializedIndex(300L,
                MaterializedIndex.IndexState.NORMAL, sharedGroupId);
        oldIndex.addTablet(new LakeTablet(111L), null, false);
        MaterializedIndex newIndex = new MaterializedIndex(300L,
                MaterializedIndex.IndexState.NORMAL, sharedGroupId);
        newIndex.addTablet(new LakeTablet(222L), null, false);

        PhysicalPartition oldPhysical = new PhysicalPartition(oldPhysicalId, parentId, oldIndex);
        PhysicalPartition newPhysical = new PhysicalPartition(newPhysicalId, parentId, newIndex);
        final boolean[] protectByIndex = {false};
        Set<Long> deletedShards = new HashSet<>();
        List<Partition> metastorePartitions = new ArrayList<>();

        new Expectations(localMetastore) {{
                localMetastore.getTable(dbId, tableId);
                minTimes = 0;
                result = table;

                localMetastore.getAllPartitionsIncludeRecycleBin((OlapTable) any);
                minTimes = 0;
                result = metastorePartitions;
            }};

        new MockUp<StarOSAgent>() {
            @Mock
            public List<Long> listShard(long groupId) {
                return Lists.newArrayList(111L, 222L, 333L);
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                deletedShards.addAll(shardIds);
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isMaterializedIndexInClusterSnapshotInfo(
                    long ignoredDbId, long ignoredTableId, long ignoredPartId,
                    long physicalPartId, long ignoredIndexId) {
                return protectByIndex[0] && physicalPartId == oldPhysicalId;
            }

            @Mock
            public boolean isShardGroupIdInClusterSnapshotInfo(
                    long ignoredDbId, long ignoredTableId, long ignoredPartId,
                    long physicalPartId, long ignoredShardGroupId) {
                return !protectByIndex[0] && physicalPartId == oldPhysicalId;
            }
        };

        for (boolean protectByIndexValue : new boolean[] {true, false}) {
            protectByIndex[0] = protectByIndexValue;
            for (List<PhysicalPartition> physicalPartitionOrder :
                    Lists.newArrayList(Lists.newArrayList(oldPhysical, newPhysical),
                            Lists.newArrayList(newPhysical, oldPhysical))) {
                metastorePartitions.clear();
                metastorePartitions.add(new Partition(parentId, "p", new HashDistributionInfo()) {
                    @Override
                    public Collection<PhysicalPartition> getSubPartitions() {
                        return physicalPartitionOrder;
                    }
                });
                deletedShards.clear();

                boolean changed = starMgrMetaSyncer.syncTableMetaInternal(db, table, false);

                Assertions.assertFalse(changed);
                Assertions.assertTrue(deletedShards.isEmpty());
            }
        }
    }

    @Test
    public void testSyncerRejectByClusterSnapshot() {
        final ClusterSnapshotMgr localClusterSnapshotMgr = new ClusterSnapshotMgr();
        final StarMgrMetaSyncer syncer = new StarMgrMetaSyncer();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public ClusterSnapshotMgr getClusterSnapshotMgr() {
                return localClusterSnapshotMgr;
            }
        };

        MaterializedViewHandler rollupHandler = new MaterializedViewHandler();
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();

        new MockUp<GlobalStateMgr>() {
            @Mock
            public EditLog getEditLog() {
                return editLog;
            }

            @Mock
            public SchemaChangeHandler getSchemaChangeHandler() {
                return schemaChangeHandler;
            }

            @Mock
            public MaterializedViewHandler getRollupHandler() {
                return rollupHandler;
            }
        };

        AlterJobV2 alterjob = new SchemaChangeJobV2(1, 2, 100L, "table3", 100000);
        alterjob.setJobState(AlterJobV2.JobState.FINISHED);
        alterjob.setFinishedTimeMs(1000);
        schemaChangeHandler.addAlterJobV2(alterjob);

        ShardGroupInfo info1 = ShardGroupInfo.newBuilder()
                .setGroupId(99L)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                .build();
        ShardGroupInfo info2 = ShardGroupInfo.newBuilder()
                .setGroupId(100L)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis()))
                .build();
        List<ShardGroupInfo> shardGroupsInfo = new ArrayList();
        shardGroupsInfo.add(info1);
        shardGroupsInfo.add(info2);
        
        new MockUp<LocalMetastore>() {
            @Mock
            public List<Table> getTablesIncludeRecycleBin(Database db) {
                List<Column> baseSchema = new ArrayList<>();
                KeysType keysType = KeysType.AGG_KEYS;
                PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
                DistributionInfo defaultDistributionInfo = new HashDistributionInfo();
                Table table = new LakeTable(100, "lake_table", baseSchema, keysType, partitionInfo, defaultDistributionInfo);
                List<Table> tableList = new ArrayList<>();
                tableList.add(table);
                return tableList;
            }
        };
    
        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupsInfo, 0L);
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public boolean isAutomatedSnapshotOn() {
                return true;
            }
        };

        new MockUp<ClusterSnapshotUtils>() {
            @Mock
            public static void clearClusterSnapshotFromRemote(ClusterSnapshotJob job) {
                return;
            }
        };

        new MockUp<GlobalStateMgr>() {
            @Mock
            public long getNextId() {
                long id = nextId.incrementAndGet();
                return id;
            }
        };

        long oldConfig = Config.shard_group_clean_threshold_sec;
        Config.shard_group_clean_threshold_sec = 0;
        syncer.runAfterLeaseValid();
        ClusterSnapshotJob j3 = localClusterSnapshotMgr.createAutomatedSnapshotJob();
        j3.setState(ClusterSnapshotJobState.FINISHED);
        syncer.runAfterLeaseValid();
        ClusterSnapshotJob j4 = localClusterSnapshotMgr.createAutomatedSnapshotJob();
        j4.setState(ClusterSnapshotJobState.FINISHED);
        syncer.runAfterLeaseValid();
        Config.shard_group_clean_threshold_sec = oldConfig;
    }

    @Test
    public void testStarMgrMetaSyncPerformance() {
        // Before the fix: scale: 500k, time cost: 67s
        // After the fix: scale: 1m, time cost: 0.3s
        int baseSize = 1000_000; // 10^6
        String strNow = String.valueOf(System.currentTimeMillis());
        String str4HrsAgo = String.valueOf(System.currentTimeMillis() - 4 * 3600 * 1000L);
        String str2HrsAgo = String.valueOf(System.currentTimeMillis() - 2 * 3600 * 1000L);

        HashSet<Long> groupIdsInFE = new HashSet<>(baseSize + 100);
        for (long i = 1; i <= baseSize; ++i) {
            groupIdsInFE.add(i);
        }

        long offset = 1000;
        // 1. add a few numbers in groupIdsInFE but not in shardGroupInfos list.
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            groupIdsInFE.add(i);
        }

        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>(baseSize + 100);
        for (long i = 1; i <= baseSize; ++i) {
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", strNow).build());
        }

        // 2. add a few numbers in shardGroupInfos but not in groupIdsInFE abd the creation timestamp is NOT expired.
        List<Long> shardGroupSet1 = new ArrayList<>();
        offset += 2000;
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            shardGroupSet1.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str4HrsAgo).build());
        }

        // 3. add a few numbers in shardGroupInfos but not in groupIdsInFE and the creation timestamp is expired.
        List<Long> shardGroupSet2 = new ArrayList<>();
        offset += 2000;
        for (long i = baseSize + offset; i < baseSize + offset + 10; ++i) {
            shardGroupSet2.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str2HrsAgo).build());
        }

        List<Long> cleanedGroupIds = new ArrayList<>();

        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId() {
                return groupIdsInFE;
            }

            @Mock
            public boolean cleanOneGroup(ComputeResource computeResource, long groupId, StarOSAgent starOSAgent) {
                cleanedGroupIds.add(groupId);
                return false;
            }
        };

        long oldConfValue = Config.shard_group_clean_threshold_sec;
        {
            Config.shard_group_clean_threshold_sec = 3 * 3600; // 3 hours
            cleanedGroupIds.clear();
            // shardGroupSet1 will be expired
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            LOG.warn("The check takes {}ms", elapse);
            Assertions.assertTrue(elapse < 5000, String.format("The check takes %dms.", elapse));
            Assertions.assertFalse(cleanedGroupIds.isEmpty());
            Assertions.assertEquals(new HashSet<>(shardGroupSet1), new HashSet<>(cleanedGroupIds));
        }
        {
            Config.shard_group_clean_threshold_sec = 3600; // 1 hour
            cleanedGroupIds.clear();
            // shardGroupSet1 and shardGroupSet2 will be expired
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            LOG.warn("The check takes {}ms", elapse);
            Assertions.assertTrue(elapse < 5000, String.format("The check takes %dms.", elapse));
            Assertions.assertFalse(cleanedGroupIds.isEmpty());
            HashSet<Long> expectedSet = new HashSet<>(shardGroupSet1);
            expectedSet.addAll(shardGroupSet2);
            Assertions.assertEquals(expectedSet, new HashSet<>(cleanedGroupIds));
        }
        Config.shard_group_clean_threshold_sec = oldConfValue;
    }

    @Test
    public void testShardGroupWontBeCleanDueToDelay() {
        // Scenario:
        //  * 3 shardGroups created 2 seconds ago
        //  * shard_group_clean_threshold_sec = 4 seconds
        //  * getAllPartitionShardGroupId() call takes 3 seconds
        // Don't expect the shardGroups to be expired in this round check.
        String str2secsAgo = String.valueOf(System.currentTimeMillis() - 2 * 1000L);

        int size = 3;
        HashSet<Long> groupIds = new HashSet<>();
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>(size);
        for (long i = 1; i <= size; ++i) {
            groupIds.add(i);
            shardGroupInfos.add(
                    ShardGroupInfo.newBuilder().setGroupId(i)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", str2secsAgo).build());
        }

        AtomicLong delayMs = new AtomicLong();
        delayMs.set(3 * 1000L);
        List<Long> cleanedGroupIds = new ArrayList<>();

        new MockUp<StarOSAgent>() {
            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId() {
                try {
                    Thread.sleep(delayMs.get());
                } catch (InterruptedException e) {
                    // DO NOTHING
                }
                return new HashSet<>();
            }

            @Mock
            public boolean cleanOneGroup(ComputeResource computeResource, long groupId, StarOSAgent starOSAgent) {
                cleanedGroupIds.add(groupId);
                return false;
            }
        };

        long oldConfValue = Config.shard_group_clean_threshold_sec;
        {
            Config.shard_group_clean_threshold_sec = 4; // 4 seconds
            cleanedGroupIds.clear();
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            Assertions.assertTrue(elapse >= delayMs.get());
            // Nothing cleaned
            Assertions.assertTrue(cleanedGroupIds.isEmpty());
        }
        { // check again. should be expired in this round
            delayMs.set(1);
            Config.shard_group_clean_threshold_sec = 4; // 4 seconds
            cleanedGroupIds.clear();
            long begin = System.currentTimeMillis();
            starMgrMetaSyncer.runAfterLeaseValid();
            long elapse = System.currentTimeMillis() - begin;
            Assertions.assertTrue(elapse >= delayMs.get());
            // All cleaned
            Assertions.assertEquals(new HashSet<>(cleanedGroupIds), groupIds);
        }
        Config.shard_group_clean_threshold_sec = oldConfValue;
    }

    @Test
    public void testPaginationShardGroupListAndCleanUp() {
        long now = System.currentTimeMillis();
        String createTimeExpired = String.valueOf(now - (Config.shard_group_clean_threshold_sec + 3600) * 1000L);
        String createTimeNotExpired = String.valueOf(now);

        // generating [30k, 50k] items
        int size = 20_000 + ThreadLocalRandom.current().nextInt(10_000, 30_000);
        HashSet<Long> groupIds = new HashSet<>();
        HashSet<Long> expiredGroupIds = new HashSet<>();
        HashSet<Long> preservedGroupIds = new HashSet<>();
        TreeMap<Long, ShardGroupInfo> sortedShardGroups = new TreeMap<>();
        long groupId = 0;

        HashSet<Long> expectedCleanedGroupIds = new HashSet<>();
        for (long i = 1; i <= size; ++i) {
            // Generate non-sequential groupIds
            groupId += ThreadLocalRandom.current().nextInt(1, 1000);
            groupIds.add(groupId);

            // 50% chance to be expired
            boolean isExpired = ThreadLocalRandom.current().nextBoolean();
            String createTime = isExpired ? createTimeExpired : createTimeNotExpired;
            if (isExpired) {
                expiredGroupIds.add(groupId);
            }

            // 1/3 chance to be preserved
            boolean isPreserved = (ThreadLocalRandom.current().nextInt() % 3 == 0);
            if (isPreserved) {
                preservedGroupIds.add(groupId);
            }

            if (isExpired && !isPreserved) {
                expectedCleanedGroupIds.add(groupId);
            }
            ShardGroupInfo newItem = ShardGroupInfo.newBuilder().setGroupId(groupId)
                    .putLabels("tableId", String.valueOf(6L))
                    .putLabels("dbId", String.valueOf(66L))
                    .putLabels("partitionId", String.valueOf(666L))
                    .putLabels("indexId", String.valueOf(6666L))
                    .putProperties("createTime", createTime).build();
            sortedShardGroups.put(newItem.getGroupId(), newItem);
        }

        Set<Long> cleanedGroupIds = new HashSet<>();
        AtomicLong groupCounter = new AtomicLong(0);

        new MockUp<StarOSAgent>() {
            int limit = 2;

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                List<ShardGroupInfo> infos = new ArrayList<>();
                SortedMap<Long, ShardGroupInfo> truncatedSortedShardGroups = sortedShardGroups.tailMap(startGroupId);
                long nextGroupId = 0;
                long lastGroupId = 0;
                for (ShardGroupInfo info : truncatedSortedShardGroups.values()) {
                    if (infos.size() >= limit) {
                        nextGroupId = lastGroupId + 1;
                        break;
                    }
                    lastGroupId = info.getGroupId();
                    infos.add(info);
                }
                limit *= 2;
                if (limit > 1000) {
                    limit = 1000;
                }
                groupCounter.addAndGet(infos.size());
                return new StarOSAgent.ListShardGroupResult(infos, nextGroupId);
            }
        };

        new MockUp<StarMgrMetaSyncer>() {
            @Mock
            public int deleteUnusedWorker() {
                // DO NOTHING
                return 0;
            }

            @Mock
            public void syncTableMetaAndColocationInfo() {
                // DO NOTHING
            }

            @Mock
            public Set<Long> getAllPartitionShardGroupId() {
                return preservedGroupIds;
            }

            @Mock
            public boolean cleanOneGroup(ComputeResource computeResource, long groupId, StarOSAgent starOSAgent) {
                cleanedGroupIds.add(groupId);
                return false;
            }
        };

        // Not all the expired groups should be cleaned, some of them should be in the preservedGroupIds.
        Assertions.assertNotEquals(expiredGroupIds, expectedCleanedGroupIds);

        cleanedGroupIds.clear();
        Assertions.assertEquals(0L, groupCounter.get());
        starMgrMetaSyncer.runAfterLeaseValid();
        // all groups should be counted
        Assertions.assertEquals(groupIds.size(), groupCounter.get());
        // Assertions.assertEquals(expectedCleanedGroupIds.size(), cleanedGroupIds.size());
        // only groups in expectedCleanedGroupIds should be cleaned
        Assertions.assertEquals(expectedCleanedGroupIds, cleanedGroupIds);
    }

    @Test
    public void testDropTabletAndDeleteShardPartialFailedTablets() throws StarRocksException {
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> failedIds = Lists.newArrayList(1001L, 1003L);
        List<Long> successIds = Lists.newArrayList(1000L, 1002L);
        List<Long> allShardIds = new ArrayList<>(failedIds);
        allShardIds.addAll(successIds);
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.INTERNAL_ERROR.getValue();
                resp.failedTablets = failedIds;
                return CompletableFuture.completedFuture(resp);
            }
        };

        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;

                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };

        Set<Long> deletedShardIds = new HashSet<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(deletedShardIds.isEmpty());
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, allShardIds, starOSAgent, false, false);
        Assertions.assertEquals(successIds.size(), deletedShardIds.size());
        Set<Long> expectedShardIds = new HashSet<>(successIds);
        Assertions.assertEquals(expectedShardIds, deletedShardIds);
    }

    @Test
    public void testDropTabletAndDeleteShardNoFailedTablets() throws StarRocksException {
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> shardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };

        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.OK.getValue();
                resp.failedTablets = Lists.newArrayList();
                return CompletableFuture.completedFuture(resp);
            }
        };

        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;

                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };

        Set<Long> deletedShardIds = new HashSet<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
                deletedShardIds.addAll(shardIds);
            }
        };

        Assertions.assertTrue(deletedShardIds.isEmpty());
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, false);
        Assertions.assertEquals(shardIds.size(), deletedShardIds.size());
        Set<Long> expectedShardIds = new HashSet<>(shardIds);
        Assertions.assertEquals(expectedShardIds, deletedShardIds);
    }

    @Test
    public void testDropTabletAndDeleteShardSendsRangeDistribution() throws StarRocksException {
        // The flag has to reach BE, because a reshard-consumed tablet whose metadata is already vacuumed
        // away has no other way to say its files are shared with the tablets that replaced it.
        ComputeResource computeResource = GlobalStateMgr.getCurrentState().getWarehouseMgr().getBackgroundComputeResource();
        List<Long> shardIds = Stream.of(2000L, 2001L).collect(Collectors.toList());
        long computeNodeId = 10001L;
        ComputeNode computeNode = new ComputeNode(computeNodeId, "127.0.0.1", 9060);

        List<DeleteTabletRequest> captured = Lists.newArrayList();
        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) throws RpcException {
                return new PseudoBackend.PseudoLakeService();
            }
        };
        new MockUp<PseudoBackend.PseudoLakeService>() {
            @Mock
            Future<DeleteTabletResponse> deleteTablet(DeleteTabletRequest request) {
                captured.add(request);
                DeleteTabletResponse resp = new DeleteTabletResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = TStatusCode.OK.getValue();
                resp.failedTablets = Lists.newArrayList();
                return CompletableFuture.completedFuture(resp);
            }
        };
        new Expectations(starOSAgent) {
            {
                starOSAgent.getPrimaryComputeNodeIdByShard(anyLong, anyLong);
                result = computeNodeId;
                systemInfoService.getBackendOrComputeNode(computeNodeId);
                result = computeNode;
            }
        };
        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShards(Set<Long> shardIds) throws DdlException {
            }
        };

        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, true);
        Assertions.assertEquals(1, captured.size());
        Assertions.assertEquals(Boolean.TRUE, captured.get(0).isRangeDistribution);

        captured.clear();
        StarMgrMetaSyncer.dropTabletAndDeleteShard(computeResource, shardIds, starOSAgent, false, false);
        Assertions.assertEquals(1, captured.size());
        Assertions.assertEquals(Boolean.FALSE, captured.get(0).isRangeDistribution);
    }

    @Test
    public void testDeleteUnusedShardAndShardGroupWithIndexSnapshotInfo() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                if (groupId == groupIdToClear) {
                    return allShardIds;
                } else {
                    return Lists.newArrayList();
                }
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new Expectations(clusterSnapshotMgr) {
            {
                clusterSnapshotMgr.isMaterializedIndexInClusterSnapshotInfo(anyLong, anyLong, anyLong, anyLong);
                minTimes = 1;
                result = true;
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    @Test
    public void testDeleteUnusedShardAndShardGroupWithShardGroupIdSnapshotInfo() {
        boolean oldValue = Config.meta_sync_force_delete_shard_meta;
        Config.meta_sync_force_delete_shard_meta = false;
        Config.shard_group_clean_threshold_sec = 0;
        long groupIdToClear = shardGroupId + 1;
        // build shardGroupInfos
        List<Long> allShardIds = Stream.of(1000L, 1001L, 1002L, 1003L).collect(Collectors.toList());
        List<ShardGroupInfo> shardGroupInfos = new ArrayList<>();
        ShardGroupInfo info = ShardGroupInfo.newBuilder()
                .setGroupId(groupIdToClear)
                .putLabels("tableId", String.valueOf(6L))
                .putLabels("dbId", String.valueOf(66L))
                .putLabels("partitionId", String.valueOf(666L))
                .putLabels("indexId", String.valueOf(6666L))
                .putProperties("createTime", String.valueOf(System.currentTimeMillis() - 86400 * 1000))
                .addAllShardIds(allShardIds)
                .build();
        shardGroupInfos.add(info);

        new MockUp<StarOSAgent>() {
            @Mock
            public void deleteShardGroup(List<Long> groupIds) {
                for (long groupId : groupIds) {
                    shardGroupInfos.removeIf(item -> item.getGroupId() == groupId);
                }
            }

            @Mock
            public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                return new StarOSAgent.ListShardGroupResult(shardGroupInfos, 0L);
            }

            @Mock
            public List<Long> listShard(long groupId) {
                if (groupId == groupIdToClear) {
                    return allShardIds;
                } else {
                    return Lists.newArrayList();
                }
            }

            @Mock
            public void deleteShards(Set<Long> shardIds) {
                allShardIds.removeAll(shardIds);
            }
        };

        new Expectations(clusterSnapshotMgr) {
            {
                clusterSnapshotMgr.isShardGroupIdInClusterSnapshotInfo(anyLong, anyLong, anyLong, anyLong);
                minTimes = 1;
                result = true;
            }
        };

        Deencapsulation.invoke(starMgrMetaSyncer, "deleteUnusedShardAndShardGroup");

        Config.meta_sync_force_delete_shard_meta = oldValue;
    }

    private static class TestWarehouse extends DefaultWarehouse {
        private final List<Long> workerGroupIds;

        TestWarehouse(long id, String name, List<Long> workerGroupIds) {
            super(id, name);
            this.workerGroupIds = workerGroupIds;
        }

        @Override
        public List<Long> getWorkerGroupIds() {
            return workerGroupIds;
        }

        @Override
        public Long getAnyWorkerGroupId() {
            return workerGroupIds.isEmpty() ? null : workerGroupIds.get(0);
        }
    }

    @Test
    public void testDeleteUnusedWorkerAcrossAllWarehousesAndRecycledIp() {
        MockedWarehouseManager whMgr = new MockedWarehouseManager();
        whMgr.initDefaultWarehouse();
        whMgr.addWarehouse(new TestWarehouse(1L, "wh1", Lists.newArrayList(101L)));
        whMgr.addWarehouse(new TestWarehouse(2L, "wh2", Lists.newArrayList(102L)));

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return whMgr;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                Backend be0 = new Backend(10001L, "10.0.0.1", 1001);
                be0.setStarletPort(9070);
                be0.setWorkerGroupId(0L);
                return Lists.newArrayList(be0);
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                ComputeNode cnLive = new ComputeNode(10002L, "10.0.2.5", 1002);
                cnLive.setStarletPort(9070);
                cnLive.setWorkerGroupId(102L);
                ComputeNode cnNoStarlet = new ComputeNode(10003L, "10.0.1.8", 1003);
                cnNoStarlet.setStarletPort(0);
                cnNoStarlet.setWorkerGroupId(101L);
                return Lists.newArrayList(cnLive, cnNoStarlet);
            }
        };

        List<String> removedCalls = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                if (workerGroupId == 0L) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(1L).setIpPort("10.0.0.1:9070").build());
                } else if (workerGroupId == 101L) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(201L).setIpPort("10.0.1.4:9070").build(),
                            WorkerInfo.newBuilder().setWorkerId(202L).setIpPort("10.0.2.5:9070").build());
                } else if (workerGroupId == 102L) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(302L).setIpPort("10.0.2.5:9070").build());
                }
                return Collections.emptyList();
            }

            @Mock
            public void removeWorkerById(long workerId, long workerGroupId, String ipPort) {
                removedCalls.add(workerId + ":" + workerGroupId + ":" + ipPort);
            }
        };

        long beforeMisplaced = StarMgrMetaSyncer.MISPLACED_WORKER_REMOVAL_COUNTER.getValue();
        int removed = starMgrMetaSyncer.deleteUnusedWorker();
        Assertions.assertEquals(2, removed);
        Assertions.assertEquals(Set.of("201:101:10.0.1.4:9070", "202:101:10.0.2.5:9070"),
                new HashSet<>(removedCalls));
        Assertions.assertEquals(beforeMisplaced + 1,
                StarMgrMetaSyncer.MISPLACED_WORKER_REMOVAL_COUNTER.getValue());
    }

    @Test
    public void testDeleteUnusedWorkerGroupModesAndGracePeriod() {
        boolean savedEnable = Config.enable_multi_warehouse;
        String savedMode = Config.warehouse_orphan_worker_group_cleanup_mode;
        long savedDelay = Config.warehouse_orphan_worker_group_clean_delay_sec;

        try {
            MockedWarehouseManager whMgr = new MockedWarehouseManager();
            whMgr.initDefaultWarehouse();
            whMgr.addWarehouse(new TestWarehouse(1L, "wh1", Lists.newArrayList(101L)));

            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return whMgr;
                }
            };

            List<WorkerGroupDetailInfo> starMgrGroups = Lists.newArrayList(
                    WorkerGroupDetailInfo.newBuilder().setGroupId(0L).build(),
                    WorkerGroupDetailInfo.newBuilder().setGroupId(101L).build(),
                    WorkerGroupDetailInfo.newBuilder().setGroupId(999L).build());
            List<Long> deletedGroups = new ArrayList<>();

            new MockUp<StarOSAgent>() {
                @Mock
                public List<WorkerGroupDetailInfo> listAllWorkerGroups() {
                    return starMgrGroups;
                }

                @Mock
                public void deleteWorkerGroup(long groupId) {
                    deletedGroups.add(groupId);
                }
            };

            // Disabled feature flag -> 0 deletions even with DELETE mode and 0 delay
            Config.enable_multi_warehouse = false;
            Config.warehouse_orphan_worker_group_cleanup_mode = "DELETE";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 0L;
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());

            // Mode OFF -> 0 deletions
            Config.enable_multi_warehouse = true;
            Config.warehouse_orphan_worker_group_cleanup_mode = "OFF";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 0L;
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());

            // Mode LOG (default) -> 0 deletions even past grace delay, tracks first-seen
            Config.warehouse_orphan_worker_group_cleanup_mode = "LOG";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 60L;
            Map<Long, Long> firstSeenMap = Deencapsulation.getField(
                    starMgrMetaSyncer, "orphanWorkerGroupFirstSeenMs");
            long beforeDeleteCounter = StarMgrMetaSyncer.WORKER_GROUP_DELETE_COUNTER.getValue();
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(firstSeenMap.containsKey(999L));
            Assertions.assertFalse(firstSeenMap.containsKey(0L));
            Assertions.assertFalse(firstSeenMap.containsKey(101L));

            firstSeenMap.put(999L, System.currentTimeMillis() - 120_000L);
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());
            Assertions.assertEquals(beforeDeleteCounter,
                    StarMgrMetaSyncer.WORKER_GROUP_DELETE_COUNTER.getValue());

            // Mode DELETE -> skipped before grace delay, deletes once expired, never deletes 0 or 101
            firstSeenMap.clear();
            Config.warehouse_orphan_worker_group_cleanup_mode = "DELETE";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 60L;
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());
            Assertions.assertTrue(firstSeenMap.containsKey(999L));

            // Disappeared orphan is pruned from tracking map
            starMgrGroups.removeIf(g -> g.getGroupId() == 999L);
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertFalse(firstSeenMap.containsKey(999L));

            // Reappears with fresh timestamp -> still skipped before grace delay
            starMgrGroups.add(WorkerGroupDetailInfo.newBuilder().setGroupId(999L).build());
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());

            // Past grace delay -> deletes 999 and increments WORKER_GROUP_DELETE_COUNTER
            firstSeenMap.put(999L, System.currentTimeMillis() - 61_000L);
            Assertions.assertEquals(1, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertEquals(Lists.newArrayList(999L), deletedGroups);
            Assertions.assertEquals(beforeDeleteCounter + 1,
                    StarMgrMetaSyncer.WORKER_GROUP_DELETE_COUNTER.getValue());
            Assertions.assertFalse(firstSeenMap.containsKey(999L));
        } finally {
            Config.enable_multi_warehouse = savedEnable;
            Config.warehouse_orphan_worker_group_cleanup_mode = savedMode;
            Config.warehouse_orphan_worker_group_clean_delay_sec = savedDelay;
        }
    }

    @Test
    public void testRunAfterLeaseValidRunsWorkerReconciliationWhenBackgroundWarehouseUnavailable() {
        boolean savedEnable = Config.enable_multi_warehouse;
        String savedMode = Config.warehouse_orphan_worker_group_cleanup_mode;
        long savedDelay = Config.warehouse_orphan_worker_group_clean_delay_sec;

        try {
            Config.enable_multi_warehouse = true;
            Config.warehouse_orphan_worker_group_cleanup_mode = "DELETE";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 0L;

            MockedWarehouseManager whMgr = new MockedWarehouseManager() {
                @Override
                public ComputeResource acquireComputeResource(CRAcquireContext acquireContext) {
                    throw ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE, "default_warehouse");
                }
            };
            whMgr.initDefaultWarehouse();
            whMgr.addWarehouse(new TestWarehouse(1L, "wh1", Lists.newArrayList(101L)));

            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return whMgr;
                }
            };

            new MockUp<SystemInfoService>() {
                @Mock
                public List<Backend> getBackends() {
                    return Collections.emptyList();
                }

                @Mock
                public List<ComputeNode> getComputeNodes() {
                    return Collections.emptyList();
                }
            };

            AtomicBoolean shardCleanupCalled = new AtomicBoolean(false);
            AtomicBoolean syncTableMetaCalled = new AtomicBoolean(false);
            List<String> removedWorkers = new ArrayList<>();
            List<Long> deletedWorkerGroups = new ArrayList<>();

            new MockUp<LocalMetastore>() {
                @Mock
                public List<Long> getDbIds() {
                    syncTableMetaCalled.set(true);
                    return Collections.emptyList();
                }
            };

            new MockUp<StarOSAgent>() {
                @Mock
                public StarOSAgent.ListShardGroupResult listShardGroup(long startGroupId) {
                    shardCleanupCalled.set(true);
                    return new StarOSAgent.ListShardGroupResult(Collections.emptyList(), 0L);
                }

                @Mock
                public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                    if (workerGroupId == 101L) {
                        return Lists.newArrayList(
                                WorkerInfo.newBuilder().setWorkerId(501L).setIpPort("10.0.1.9:9070").build());
                    }
                    return Collections.emptyList();
                }

                @Mock
                public void removeWorkerById(long workerId, long workerGroupId, String ipPort) {
                    removedWorkers.add(workerId + ":" + workerGroupId + ":" + ipPort);
                }

                @Mock
                public List<WorkerGroupDetailInfo> listAllWorkerGroups() {
                    return Lists.newArrayList(
                            WorkerGroupDetailInfo.newBuilder().setGroupId(0L).build(),
                            WorkerGroupDetailInfo.newBuilder().setGroupId(101L).build(),
                            WorkerGroupDetailInfo.newBuilder().setGroupId(999L).build());
                }

                @Mock
                public void deleteWorkerGroup(long groupId) {
                    deletedWorkerGroups.add(groupId);
                }
            };

            starMgrMetaSyncer.runAfterLeaseValid();
            Assertions.assertFalse(shardCleanupCalled.get());
            Assertions.assertFalse(syncTableMetaCalled.get());
            Assertions.assertEquals(Lists.newArrayList("501:101:10.0.1.9:9070"), removedWorkers);
            Assertions.assertEquals(Lists.newArrayList(999L), deletedWorkerGroups);
        } finally {
            Config.enable_multi_warehouse = savedEnable;
            Config.warehouse_orphan_worker_group_cleanup_mode = savedMode;
            Config.warehouse_orphan_worker_group_clean_delay_sec = savedDelay;
        }
    }

    @Test
    public void testSyncTableMetaInternalUsesPerTableBackgroundResource() throws Exception {
        boolean savedForceDelete = Config.meta_sync_force_delete_shard_meta;
        try {
            new MockUp<RunMode>() {
                @Mock
                public static boolean isSharedDataMode() {
                    return true;
                }
            };

            long dbId = 100L;
            long table1Id = 1000L;
            long table2Id = 2000L;
            long sgId = 444L;

            Database db = new Database(dbId, "db");
            PartitionInfo partInfo = new PartitionInfo(PartitionType.RANGE);
            DistributionInfo distInfo = new HashDistributionInfo();
            OlapTable table1 = new LakeTable(table1Id, "t1", new ArrayList<>(),
                    KeysType.AGG_KEYS, partInfo, distInfo);
            OlapTable table2 = new LakeTable(table2Id, "t2", new ArrayList<>(),
                    KeysType.AGG_KEYS, partInfo, distInfo);

            MaterializedIndex idx1 = new MaterializedIndex(300L, MaterializedIndex.IndexState.NORMAL, sgId);
            idx1.addTablet(new LakeTablet(111L), null, false);
            Partition p1 = new Partition(101L, 201L, "p1", idx1, distInfo);

            MockedWarehouseManager whMgr = new MockedWarehouseManager() {
                @Override
                public ComputeResource getBackgroundComputeResource(long tblId) {
                    if (tblId == table1Id) {
                        return WarehouseComputeResource.of(2001L);
                    }
                    throw ErrorReportException.report(ErrorCode.ERR_WAREHOUSE_UNAVAILABLE, "wh2");
                }
            };
            whMgr.initDefaultWarehouse();
            whMgr.addWarehouse(new TestWarehouse(2001L, "wh1", Lists.newArrayList(101L)));
            whMgr.addWarehouse(new TestWarehouse(2002L, "wh_fallback", Lists.newArrayList(77L)));

            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return whMgr;
                }
            };

            ComputeResource daemonFallback = WarehouseComputeResource.of(2002L);
            Deencapsulation.setField(starMgrMetaSyncer, "computeResource", daemonFallback);

            new Expectations(localMetastore) {
                {
                    localMetastore.getTable(dbId, table1Id);
                    minTimes = 0;
                    result = table1;

                    localMetastore.getTable(dbId, table2Id);
                    minTimes = 0;
                    result = table2;

                    localMetastore.getAllPartitionsIncludeRecycleBin((OlapTable) any);
                    minTimes = 0;
                    result = Lists.newArrayList(p1);
                }
            };

            List<Long> capturedBatchWgIds = new ArrayList<>();
            List<Long> capturedPrimaryWgIds = new ArrayList<>();
            List<Long> capturedShardInfoWgIds = new ArrayList<>();
            Set<Long> deletedShards = new HashSet<>();

            new MockUp<StarOSAgent>() {
                @Mock
                public List<Long> listShard(long groupId) {
                    return Lists.newArrayList(111L, 555L);
                }

                @Mock
                public Map<Long, List<Long>> getAllNodeIdsByShards(List<Long> shardIds, long workerGroupId) {
                    capturedBatchWgIds.add(workerGroupId);
                    return Collections.emptyMap();
                }

                @Mock
                public long getPrimaryComputeNodeIdByShard(long shardId, long workerGroupId) {
                    capturedPrimaryWgIds.add(workerGroupId);
                    return -1L;
                }

                @Mock
                public void deleteShards(Set<Long> shardIds) {
                    deletedShards.addAll(shardIds);
                }

                @Mock
                public ShardInfo getShardInfo(long shardId, long workerGroupId) {
                    capturedShardInfoWgIds.add(workerGroupId);
                    return ShardInfo.newBuilder()
                            .setShardId(shardId)
                            .setFilePath(FilePathInfo.newBuilder().setFullPath("s3://bucket/path").build())
                            .build();
                }
            };

            Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table1, true));
            Assertions.assertEquals(Lists.newArrayList(101L), capturedBatchWgIds);
            Assertions.assertEquals(Lists.newArrayList(101L), capturedPrimaryWgIds);
            Assertions.assertEquals(Collections.singleton(555L), deletedShards);

            capturedBatchWgIds.clear();
            capturedPrimaryWgIds.clear();
            deletedShards.clear();

            // Exception from getBackgroundComputeResource(table2Id) falls back to daemon computeResource (77L)
            Assertions.assertTrue(starMgrMetaSyncer.syncTableMetaInternal(db, table2, true));
            Assertions.assertEquals(Lists.newArrayList(77L), capturedBatchWgIds);
            Assertions.assertEquals(Lists.newArrayList(77L), capturedPrimaryWgIds);
            Assertions.assertEquals(Collections.singleton(555L), deletedShards);

            // forceDeleteShards uses computeResource.getWorkerGroupId()
            Config.meta_sync_force_delete_shard_meta = true;
            deletedShards.clear();
            starMgrMetaSyncer.cleanOneGroup(WarehouseComputeResource.of(2001L), sgId, starOSAgent);
            Assertions.assertEquals(Lists.newArrayList(101L), capturedShardInfoWgIds);
            Assertions.assertEquals(Set.of(111L, 555L), deletedShards);
        } finally {
            Config.meta_sync_force_delete_shard_meta = savedForceDelete;
        }
    }

    @Test
    public void testStartRegistersMultiWarehouseMetricsAndOnStoppedClearsTracking() {
        new MockUp<GlobalStateMgr>() {
            @Mock
            public boolean isReady() {
                return false;
            }
        };
        Map<Long, Long> firstSeenMap = Deencapsulation.getField(
                starMgrMetaSyncer, "orphanWorkerGroupFirstSeenMs");
        firstSeenMap.put(999L, 12345L);

        starMgrMetaSyncer.start();
        try {
            Assertions.assertFalse(
                    MetricRepo.getMetricsByName("starmgr_meta_sync_worker_group_deletion_total").isEmpty());
            Assertions.assertFalse(
                    MetricRepo.getMetricsByName("starmgr_meta_sync_misplaced_worker_removal_total").isEmpty());
        } finally {
            starMgrMetaSyncer.setStop();
            LeaderDaemon.awaitQuiesced(Lists.newArrayList(starMgrMetaSyncer), 5000L);
        }
        Assertions.assertTrue(firstSeenMap.isEmpty());
    }

    @Test
    public void testDeleteUnusedWorkerSnapshotsStarMgrBeforeFe() {
        MockedWarehouseManager whMgr = new MockedWarehouseManager();
        whMgr.initDefaultWarehouse();
        whMgr.addWarehouse(new TestWarehouse(1L, "wh1", Lists.newArrayList(101L)));

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return whMgr;
            }
        };

        ComputeNode heartbeatingCn = new ComputeNode(10010L, "10.0.1.20", 1010);
        heartbeatingCn.setStarletPort(0); // Not yet set before first heartbeat completes
        heartbeatingCn.setWorkerGroupId(101L);

        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                return Collections.emptyList();
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                return Lists.newArrayList(heartbeatingCn);
            }
        };

        List<String> removedCalls = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                if (workerGroupId == 101L) {
                    // Simulate concurrent heartbeat registering starletPort during the StarMgr RPC
                    heartbeatingCn.setStarletPort(9070);
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(601L).setIpPort("10.0.1.20:9070").build());
                }
                return Collections.emptyList();
            }

            @Mock
            public void removeWorkerById(long workerId, long workerGroupId, String ipPort) {
                removedCalls.add(workerId + ":" + workerGroupId + ":" + ipPort);
            }
        };

        Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorker());
        Assertions.assertTrue(removedCalls.isEmpty());
    }

    @Test
    public void testDeleteUnusedWorkerFallsBackWhenComputeResourceNull() {
        MockedWarehouseManager emptyWhMgr = new MockedWarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return emptyWhMgr;
            }
        };
        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                return Collections.emptyList();
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                return Collections.emptyList();
            }
        };

        List<String> removedCalls = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                if (workerGroupId == StarOSAgent.DEFAULT_WORKER_GROUP_ID) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(701L).setIpPort("10.0.0.99:9070").build());
                }
                return Collections.emptyList();
            }

            @Mock
            public void removeWorkerById(long workerId, long workerGroupId, String ipPort) {
                removedCalls.add(workerId + ":" + workerGroupId + ":" + ipPort);
            }
        };

        Deencapsulation.setField(starMgrMetaSyncer, "computeResource", null);
        Assertions.assertEquals(1, starMgrMetaSyncer.deleteUnusedWorker());
        Assertions.assertEquals(Lists.newArrayList("701:0:10.0.0.99:9070"), removedCalls);
    }

    @Test
    public void testDeleteUnusedWorkerGroupSnapshotsStarMgrBeforeFe() {
        boolean savedEnable = Config.enable_multi_warehouse;
        String savedMode = Config.warehouse_orphan_worker_group_cleanup_mode;
        long savedDelay = Config.warehouse_orphan_worker_group_clean_delay_sec;

        try {
            Config.enable_multi_warehouse = true;
            Config.warehouse_orphan_worker_group_cleanup_mode = "DELETE";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 0L;

            MockedWarehouseManager whMgr = new MockedWarehouseManager();
            whMgr.initDefaultWarehouse();

            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return whMgr;
                }
            };

            List<Long> deletedGroups = new ArrayList<>();
            new MockUp<StarOSAgent>() {
                @Mock
                public List<WorkerGroupDetailInfo> listAllWorkerGroups() {
                    // Simulate concurrent CREATE WAREHOUSE registering group 505L in FE during the RPC
                    whMgr.addWarehouse(new TestWarehouse(5L, "wh_new", Lists.newArrayList(505L)));
                    return Lists.newArrayList(
                            WorkerGroupDetailInfo.newBuilder().setGroupId(0L).build(),
                            WorkerGroupDetailInfo.newBuilder().setGroupId(505L).build());
                }

                @Mock
                public void deleteWorkerGroup(long groupId) {
                    deletedGroups.add(groupId);
                }
            };

            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());
        } finally {
            Config.enable_multi_warehouse = savedEnable;
            Config.warehouse_orphan_worker_group_cleanup_mode = savedMode;
            Config.warehouse_orphan_worker_group_clean_delay_sec = savedDelay;
        }
    }

    @Test
    public void testDeleteUnusedWorkerPreservesWorkerWhenMultipleNodesShareStarletAddr() {
        // Two FE records (e.g. a Backend and a ComputeNode on different heartbeat ports)
        // sharing the same host:starletPort across groups 100 and 200 must not cause either
        // group's worker to be evicted as misplaced.
        Backend be = new Backend(11L, "10.0.0.88", 9050);
        be.setStarletPort(9070);
        be.setWorkerGroupId(100L);

        ComputeNode cn = new ComputeNode(12L, "10.0.0.88", 9051);
        cn.setStarletPort(9070);
        cn.setWorkerGroupId(200L);

        MockedWarehouseManager whMgr = new MockedWarehouseManager();
        whMgr.addWarehouse(new TestWarehouse(1L, "wh_a", Lists.newArrayList(100L)));
        whMgr.addWarehouse(new TestWarehouse(2L, "wh_b", Lists.newArrayList(200L)));

        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return whMgr;
            }
        };

        new MockUp<SystemInfoService>() {
            @Mock
            public List<Backend> getBackends() {
                return Lists.newArrayList(be);
            }

            @Mock
            public List<ComputeNode> getComputeNodes() {
                return Lists.newArrayList(cn);
            }
        };

        List<String> removedCalls = new ArrayList<>();
        new MockUp<StarOSAgent>() {
            @Mock
            public List<WorkerInfo> listWorkerGroupWorkers(long workerGroupId) {
                if (workerGroupId == 100L) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(801L).setIpPort("10.0.0.88:9070").build());
                } else if (workerGroupId == 200L) {
                    return Lists.newArrayList(
                            WorkerInfo.newBuilder().setWorkerId(802L).setIpPort("10.0.0.88:9070").build());
                }
                return Collections.emptyList();
            }

            @Mock
            public void removeWorkerById(long workerId, long workerGroupId, String ipPort) {
                removedCalls.add(workerId + ":" + workerGroupId + ":" + ipPort);
            }
        };

        Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorker());
        Assertions.assertTrue(removedCalls.isEmpty(), () -> "Unexpected removals: " + removedCalls);
    }

    @Test
    public void testDeleteUnusedWorkerGroupSkipsWhileWarehouseCreationInProgress() {
        boolean savedEnable = Config.enable_multi_warehouse;
        String savedMode = Config.warehouse_orphan_worker_group_cleanup_mode;
        long savedDelay = Config.warehouse_orphan_worker_group_clean_delay_sec;

        try {
            Config.enable_multi_warehouse = true;
            Config.warehouse_orphan_worker_group_cleanup_mode = "DELETE";
            Config.warehouse_orphan_worker_group_clean_delay_sec = 0L;

            AtomicBoolean creationInProgress = new AtomicBoolean(true);
            MockedWarehouseManager whMgr = new MockedWarehouseManager() {
                @Override
                public boolean isWarehouseCreationInProgress() {
                    return creationInProgress.get();
                }
            };
            whMgr.initDefaultWarehouse();

            new MockUp<GlobalStateMgr>() {
                @Mock
                public WarehouseManager getWarehouseMgr() {
                    return whMgr;
                }
            };

            List<Long> deletedGroups = new ArrayList<>();
            new MockUp<StarOSAgent>() {
                @Mock
                public List<WorkerGroupDetailInfo> listAllWorkerGroups() {
                    return Lists.newArrayList(
                            WorkerGroupDetailInfo.newBuilder().setGroupId(0L).build(),
                            WorkerGroupDetailInfo.newBuilder().setGroupId(606L).build(),
                            WorkerGroupDetailInfo.newBuilder().setGroupId(707L).build());
                }

                @Mock
                public void deleteWorkerGroup(long groupId) {
                    deletedGroups.add(groupId);
                }
            };

            // While CREATE WAREHOUSE is in progress, even at delay=0 nothing is deleted.
            Assertions.assertEquals(0, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertTrue(deletedGroups.isEmpty());

            // Once CREATE publishes group 606L and clears creationInProgress, only true orphan 707L is deleted.
            whMgr.addWarehouse(new TestWarehouse(6L, "wh_created", Lists.newArrayList(606L)));
            creationInProgress.set(false);
            Assertions.assertEquals(1, starMgrMetaSyncer.deleteUnusedWorkerGroup());
            Assertions.assertEquals(Lists.newArrayList(707L), deletedGroups);
        } finally {
            Config.enable_multi_warehouse = savedEnable;
            Config.warehouse_orphan_worker_group_cleanup_mode = savedMode;
            Config.warehouse_orphan_worker_group_clean_delay_sec = savedDelay;
        }
    }
}
