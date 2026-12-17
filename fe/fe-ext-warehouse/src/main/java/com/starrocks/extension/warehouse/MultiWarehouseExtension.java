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
import com.starrocks.extension.ExtensionContext;
import com.starrocks.extension.Inject;
import com.starrocks.extension.SRModule;
import com.starrocks.extension.StarRocksExtension;
import com.starrocks.persist.gson.IGsonBuilderFactory;
import com.starrocks.qe.scheduler.slot.BaseSlotManager;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Extension module entrypoint for shared-data multi-warehouse support.
 * Registered conditionally when {@link Config#enable_multi_warehouse} is {@code true}.
 */
@SRModule(name = "multi-warehouse")
public class MultiWarehouseExtension implements StarRocksExtension {
    private static final Logger LOG = LogManager.getLogger(MultiWarehouseExtension.class);

    /**
     * DI-wired {@link MultiWarehouseManager} attaching the shared {@link CNGroupLoadSyncDaemon}
     * to its {@link MultiWarehouseComputeResourceProvider}.
     */
    public static final class WiredMultiWarehouseManager extends MultiWarehouseManager {
        @Inject
        public WiredMultiWarehouseManager(CNGroupLoadSyncDaemon loadSyncDaemon) {
            super();
            if (getComputeResourceProvider() instanceof MultiWarehouseComputeResourceProvider provider) {
                provider.setLoadSyncDaemon(loadSyncDaemon);
            }
        }
    }

    /**
     * DI-wired {@link MultiWarehouseSlotManager} connecting {@code cngroup_load_sync_age_ms}
     * to {@link CNGroupLoadSyncDaemon} and starting the daemon on non-checkpoint FE startup.
     */
    public static final class WiredMultiWarehouseSlotManager extends MultiWarehouseSlotManager {
        private final CNGroupLoadSyncDaemon loadSyncDaemon;

        @Inject
        public WiredMultiWarehouseSlotManager(ResourceUsageMonitor resourceUsageMonitor,
                                              CNGroupLoadSyncDaemon loadSyncDaemon) {
            super(resourceUsageMonitor);
            this.loadSyncDaemon = loadSyncDaemon;
            if (loadSyncDaemon != null) {
                setLoadSyncAgeMsSupplier(loadSyncDaemon::getSyncAgeMs);
            }
        }

        @Override
        public void doStart() {
            super.doStart();
            if (!GlobalStateMgr.isCheckpointThread() && loadSyncDaemon != null) {
                loadSyncDaemon.start();
            }
        }
    }

    @Override
    public void onLoad(ExtensionContext ctx) {
        if (!Config.enable_multi_warehouse) {
            LOG.info("multi-warehouse: disabled");
            return;
        }
        try {
            CNGroupLoadSyncDaemon loadSyncDaemon = new CNGroupLoadSyncDaemon();
            ctx.register(IGsonBuilderFactory.class, new MultiWarehouseGsonBuilderFactory());
            ctx.register(CNGroupLoadSyncDaemon.class, loadSyncDaemon);
            ctx.registerConstructor(WarehouseManager.class, WiredMultiWarehouseManager.class);
            ctx.registerConstructor(BaseSlotManager.class, WiredMultiWarehouseSlotManager.class);
            LOG.info("multi-warehouse: ENABLED");
        } catch (Throwable t) {
            throw new MultiWarehouseInitError("multi-warehouse enabled but failed to register", t);
        }
    }
}
