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

import com.starrocks.qe.scheduler.slot.BaseSlotTracker;
import com.starrocks.qe.scheduler.slot.LogicalSlot;
import com.starrocks.qe.scheduler.slot.ResourceUsageMonitor;
import com.starrocks.thrift.TUniqueId;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Fallback {@link BaseSlotTracker} returned for unknown or dropped warehouse IDs so callers
 * such as {@code BaseSlotManager.handleRequireSlotTask} never encounter a {@code null} tracker.
 * Rejects all slot requirements and exposes thread-safe empty snapshots.
 */
public class RejectingSlotTracker extends BaseSlotTracker {
    public RejectingSlotTracker(ResourceUsageMonitor resourceUsageMonitor, long warehouseId) {
        super(resourceUsageMonitor, warehouseId);
        this.listeners = Collections.emptyList();
    }

    @Override
    public String getWarehouseName() {
        return "";
    }

    @Override
    public long getQueuePendingLength() {
        return 0L;
    }

    @Override
    public Optional<Integer> getMaxRequiredSlots() {
        return Optional.empty();
    }

    @Override
    public Optional<Integer> getSumRequiredSlots() {
        return Optional.empty();
    }

    @Override
    public Optional<Integer> getRemainSlots() {
        return Optional.empty();
    }

    @Override
    public long getMaxQueueQueueLength() {
        return 0L;
    }

    @Override
    public long getMaxQueuePendingTimeSecond() {
        return 0L;
    }

    @Override
    public Optional<Integer> getMaxSlots() {
        return Optional.empty();
    }

    @Override
    protected boolean isResourceCapacityEnough(LogicalSlot slot) {
        return false;
    }

    @Override
    public boolean requireSlot(LogicalSlot slot) {
        return false;
    }

    @Override
    public void allocateSlot(LogicalSlot slot) {
        // Rejecting tracker never allocates slots.
    }

    @Override
    public LogicalSlot releaseSlot(TUniqueId slotId) {
        return null;
    }

    @Override
    public Collection<LogicalSlot> peakSlotsToAllocate() {
        return Collections.emptyList();
    }

    @Override
    public List<LogicalSlot> peakExpiredSlots() {
        return Collections.emptyList();
    }

    @Override
    public long getMinExpiredTimeMs() {
        return 0L;
    }

    @Override
    public double getEarliestQueryWaitTimeSecond() {
        return 0.0;
    }

    @Override
    public Collection<LogicalSlot> getSlots() {
        return Collections.emptyList();
    }

    @Override
    public LogicalSlot getSlot(TUniqueId slotId) {
        return null;
    }

    @Override
    public int getNumAllocatedSlots() {
        return 0;
    }

    @Override
    public int getCurrentCurrency() {
        return 0;
    }
}
