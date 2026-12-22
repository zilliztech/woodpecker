// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package log

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

// This file holds the auditor's per-segment maintenance work, split by work type so each
// auditor cycle reads as a short sequence of clearly named steps (compact / distribute marks /
// collect-and-clean truncated), shared by both writer implementations. A segment is in exactly
// one state per metadata snapshot, so the passes are independent and their order does not
// matter.

// maxCompactedNotifyPerCycle bounds how many sealed segments actually DO compacted-mark
// distribution work in one auditor cycle (settled segments are an in-memory fast path and
// are not counted), so a large backlog — e.g. the first cycles after upgrading a cluster
// with many pre-existing sealed segments — cannot swamp a single cycle with etcd writes and
// RPC fanouts. The remainder is picked up on subsequent cycles.
const maxCompactedNotifyPerCycle = 64

// maxCompactedPerCycle bounds how many Completed segments one auditor cycle compacts. The
// remainder is picked up on subsequent cycles, mirroring maxCompactedNotifyPerCycle above.
//
// Compaction is the more expensive of the two passes by a wide margin -- a merge plus
// object-storage uploads, against one etcd write -- so a backlog swamps a cycle harder here. The
// exposure is worst exactly while recovering: whenever compaction has been failing (object storage
// unwritable, wrong credentials, a version mismatch) Completed segments pile up, and the moment it
// recovers every log tries to drain its whole backlog at once.
const maxCompactedPerCycle = 64

// waitAuditorStartJitter delays an auditor's start by a random fraction of its interval, returning
// false if the writer shut down while waiting.
//
// Every log writer runs its own auditor on a fixed period whose phase is set by when the writer was
// created, so anything that opens many writers at once -- a node restart, a WAL failover, a channel
// rebalance -- aligns their tickers, and periodic tickers never drift back apart. At a few thousand
// logs that is a few thousand auditors waking in the same millisecond every interval, each fanning
// compaction RPCs at the same nodes. segmentRollingPolicy.maxInterval is a fixed period too, so
// logs opened together also seal segments together and the two alignments compound: a synchronised
// wave of segments enters Completed, and the next synchronised tick tries to compact all of them.
//
// Spreading the start decorrelates the writers once, for the process lifetime. It postpones the
// first cycle by up to one interval, which is of no consequence for background maintenance on a
// writer that has only just opened. The wait watches the same two shutdown signals as the auditor
// loop, so a writer closed during it is not held up.
func waitAuditorStartJitter(ctx context.Context, writerClose <-chan struct{}, interval time.Duration) bool {
	if interval <= 0 {
		return true
	}
	timer := time.NewTimer(time.Duration(rand.Int64N(int64(interval))))
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-writerClose:
		return false
	case <-ctx.Done():
		return false
	}
}

// compactStats summarizes one compactCompletedSegments pass for the auditor cycle log.
type compactStats struct {
	processed int
	compacted int
	failed    int
	deferred  int // Completed segments left for a later cycle by maxCompactedPerCycle or the pass budget
}

// compactCompletedSegments compacts every Completed segment in the snapshot, sequentially by
// design (to keep each log's background work light, since a cluster may host many logs). A
// per-segment failure is logged and skipped; writer-lifecycle cancellation stops the pass.
//
// Gated on localMode: on local storage a segment is already a single file, so SegmentHandle.Compact
// is a no-op that returns without advancing the segment out of Completed. Running the pass anyway
// re-walks the same Completed set every cycle and, per segment, takes the log handle's write lock
// (GetRecoverableSegmentHandle), opens a tracing span and emits handle metrics -- all to do nothing.
// The set only grows with uptime, so the per-cycle cost grows with it. This mirrors the serviceMode
// gate on distributeCompactedMarks. The mode is reported once in the "Log auditor started" line.
func compactCompletedSegments(ctx context.Context, logHandle LogHandle, segs map[int64]*meta.SegmentMeta, localMode bool, budget time.Duration) compactStats {
	var st compactStats
	if localMode {
		return st
	}
	// Oldest first, then bounded. Ranging a map is randomly ordered, which was harmless while
	// every Completed segment was visited each cycle; under a bound it would let a segment be
	// skipped cycle after cycle by chance, holding its local data.log for as long as that lasts.
	// Ascending segment number drains the oldest backlog first, which is also the data that has
	// been occupying local disk the longest.
	completed := make([]int64, 0, len(segs))
	for _, seg := range segs {
		if seg.Metadata.State == proto.SegmentState_Completed {
			completed = append(completed, seg.Metadata.SegNo)
		}
	}
	sort.Slice(completed, func(i, j int) bool { return completed[i] < completed[j] })
	if len(completed) > maxCompactedPerCycle {
		st.deferred = len(completed) - maxCompactedPerCycle
		completed = completed[:maxCompactedPerCycle]
	}

	// The count bound above caps the work per cycle; the budget caps the time it may take. Both
	// leave their remainder to a later cycle. The budget stops the pass starting further segments;
	// one already in flight runs to completion, because a deadline that cancelled in flight would
	// cut off any segment whose compaction legitimately takes longer than the budget, on every
	// cycle, so it would never finish.
	var deadline time.Time
	if budget > 0 {
		deadline = time.Now().Add(budget)
	}

	for _, segNo := range completed {
		if ctx.Err() != nil {
			break
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			st.deferred += len(completed) - st.processed
			break
		}
		st.processed++
		recoverySegmentHandle, err := logHandle.GetRecoverableSegmentHandle(ctx, segNo)
		if err != nil {
			logger.Ctx(ctx).Warn("get log segment failed when log auditor running", zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()), zap.Int64("segId", segNo), zap.Error(err))
			st.failed++
			continue
		}
		if err := recoverySegmentHandle.Compact(ctx); err != nil {
			logger.Ctx(ctx).Warn("auditor maintain the log segment failed", zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()), zap.Int64("segId", segNo), zap.Error(err))
			st.failed++
			continue
		}
		st.compacted++
		// Debug, not Info: the auditor's cycle summary already reports segmentsProcessed /
		// segmentsCompacted / segmentsFailed, so an Info line per segment only duplicates it
		// at O(segments) volume.
		logger.Ctx(ctx).Debug("Successfully compacted segment",
			zap.String("logName", logHandle.GetName()),
			zap.Int64("logId", logHandle.GetId()),
			zap.Int64("segmentId", segNo))
	}
	return st
}

// distributeCompactedMarks drives async compacted-mark distribution (root/marking) for Sealed
// segments, bounded to maxCompactedNotifyPerCycle segments doing real work per cycle. It returns
// how many segments were driven this cycle. A per-segment failure is logged and retried next
// cycle; it never aborts the pass.
//
// Gated on serviceMode: compacted-mark cleanup reclaims a node's local staged data.log, which
// only exists in service (staged) storage. In other modes this is a no-op — driving it would
// create useless root/marking records and fan out no-op RPCs (and, for local storage, enqueue
// into a drop queue the cleanup task never drains). This is the client-side counterpart of the
// IsStorageService gate on the server's compacted-file-cleanup task and NotifySegmentCompacted.
func distributeCompactedMarks(ctx context.Context, logHandle LogHandle, notifyManager segment.SegmentCompactedNotifyManager, segs map[int64]*meta.SegmentMeta, serviceMode bool) int {
	if !serviceMode {
		return 0
	}
	driven := 0
	for _, seg := range segs {
		if ctx.Err() != nil {
			break
		}
		if seg.Metadata.State != proto.SegmentState_Sealed {
			continue
		}
		if driven >= maxCompactedNotifyPerCycle {
			break
		}
		advanced, err := notifyManager.EnsureSegmentNotified(ctx, logHandle.GetName(), logHandle.GetId(), seg.Metadata.SegNo)
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			logger.Ctx(ctx).Warn("auditor compacted-mark notify failed; will retry next cycle", zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()), zap.Int64("segId", seg.Metadata.SegNo), zap.Error(err))
		}
		if advanced {
			driven++
		}
	}
	return driven
}

// runNotifyDistributor is the compacted-mark distribution loop, run on its OWN goroutine —
// separate from the auditor — so a slow or black-holed quorum node (each notify RPC blocks up
// to notifySegmentCompactedTimeout, and a cycle can drive up to maxCompactedNotifyPerCycle
// segments) can never stall this log's compaction or truncate-GC, which share the auditor's
// single goroutine. It exits immediately outside service storage (nothing to distribute).
//
// It consumes the segment-metadata snapshots the auditor already loads each cycle (published
// on segsCh with a non-blocking send) instead of issuing its own etcd range scan — a second
// identical GetSegments per cycle would double the per-log metadata load for nothing. When
// the distributor is still busy with the previous snapshot, newer ones are dropped by the
// publisher — natural backpressure; the next published snapshot is always fresher anyway.
func runNotifyDistributor(ctx context.Context, logHandle LogHandle, notifyManager segment.SegmentCompactedNotifyManager, serviceMode bool, segsCh <-chan map[int64]*meta.SegmentMeta) {
	if !serviceMode {
		return
	}
	logger.Ctx(context.Background()).Info("compacted-mark distributor started",
		zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()))

	for {
		select {
		case segs := <-segsCh:
			// Cancellation and a buffered snapshot may become ready together. Re-check here so
			// the snapshot cannot win the select race and start another pass after ownership loss.
			if ctx.Err() != nil {
				return
			}
			passCtx, sp := logger.NewIntentCtxWithParent(ctx, WriterScopeName, fmt.Sprintf("notify_distributor_%d", logHandle.GetId()))
			driven := distributeCompactedMarks(passCtx, logHandle, notifyManager, segs, true)
			if driven > 0 {
				logger.Ctx(passCtx).Debug("compacted-mark distributor cycle completed",
					zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()), zap.Int("driven", driven))
			}
			sp.End()
		case <-ctx.Done():
			logger.Ctx(context.Background()).Info("compacted-mark distributor stopped",
				zap.String("logName", logHandle.GetName()), zap.Int64("logId", logHandle.GetId()))
			return
		}
	}
}

// publishSegmentsSnapshot hands the auditor's freshly loaded segment snapshot to the notify
// distributor without ever blocking the auditor: if the distributor is still working, the
// stale snapshot in the buffer is replaced by this fresher one.
func publishSegmentsSnapshot(segsCh chan map[int64]*meta.SegmentMeta, segs map[int64]*meta.SegmentMeta) {
	// Drain a stale unconsumed snapshot (capacity-1 channel), then publish the fresh one.
	select {
	case <-segsCh:
	default:
	}
	select {
	case segsCh <- segs:
	default:
	}
}

// Use one cutoff per pass for both segment truncation and GC. A segment
// becomes eligible exactly one TTL after its most recent lifecycle event.
func retentionCutoffMs(ttlSeconds int) int64 {
	return time.Now().UnixMilli() - int64(ttlSeconds)*1000
}

func withinRetention(md *proto.SegmentMetadata, cutoffMs int64) bool {
	return max(md.CreateTime, md.CompletionTime, md.SealedTime) > cutoffMs
}

// collectTruncatedSegments returns the ids of Truncated segments to check for cleanup.
func collectTruncatedSegments(segs map[int64]*meta.SegmentMeta) []int64 {
	truncated := make([]int64, 0)
	for _, seg := range segs {
		if seg.Metadata.State == proto.SegmentState_Truncated {
			truncated = append(truncated, seg.Metadata.SegNo)
		}
	}
	return truncated
}

// markTruncatedSegmentsReaped feeds the auditor's FRESH view of Truncated segments into the
// notify manager's in-memory reap set. The distributor works on published snapshots and can be
// mid-round when a segment gets truncated; without this sync a late NotifySegmentCompacted
// could resurrect the segment's already-reclaimed local directory on the nodes. Same process,
// same memory: the freshest "never notify this again" signal costs nothing to share.
func markTruncatedSegmentsReaped(notifyManager segment.SegmentCompactedNotifyManager, truncatedIds []int64) {
	for _, segId := range truncatedIds {
		notifyManager.MarkSegmentReaped(segId)
	}
}

// orphanSweepEveryNAuditCycles throttles the auditor-driven orphan sweep of cleanup-domain
// records (cleaning/ + marking/) to every 60 auditor cycles — about 5m at the in-code
// default auditor interval (5s), about 10m with the shipped config's auditor.maxInterval of
// 10s. The batch-time sweeps inside cleanupTruncatedSegmentsIfNecessary remain the immediate
// path; this periodic one is the backstop that still runs when NO truncate batch is pending.
const orphanSweepEveryNAuditCycles = 60

// orphanSweepBound returns the exclusive upper bound for the cleanup-record orphan sweeps:
// segments are cleaned in ascending order and their metadata is deleted afterwards, so any
// cleaning/ or marking/ record whose SegmentId is below the smallest EXISTING segment id
// belongs to an already-deleted segment — an orphan. With no segments left, every record is
// an orphan (MaxInt64).
func orphanSweepBound(segs map[int64]*meta.SegmentMeta) int64 {
	if len(segs) == 0 {
		return math.MaxInt64
	}
	bound := int64(math.MaxInt64)
	for segId := range segs {
		if segId < bound {
			bound = segId
		}
	}
	return bound
}

// sweepOrphanedCleanupRecords reclaims cleaning/ and marking/ records for segments whose
// metadata is already gone. It exists because the best-effort record deletes on the
// truncate-reap path (segment_cleanup_manager.go, CLEANUP_COMPLETED branch) can fail
// transiently AFTER the segment metadata was deleted — and the batch-time sweeps never run
// again for an idle log (they are gated on a pending truncate batch), so without this
// periodic pass a leftover record (a PENDING_MANUAL one pollutes `wp marking list`) would
// linger until a larger segment id happened to enter a future batch or the whole log died.
func sweepOrphanedCleanupRecords(ctx context.Context, logHandle LogHandle, cleanupManager segment.SegmentCleanupManager, notifyManager segment.SegmentCompactedNotifyManager, segs map[int64]*meta.SegmentMeta) {
	if cleanupManager == nil || notifyManager == nil {
		return // not fully wired (tests); production always sets both
	}
	logId := logHandle.GetId()
	bound := orphanSweepBound(segs)
	if err := cleanupManager.CleanupOrphanedStatuses(ctx, logId, bound); err != nil {
		logger.Ctx(ctx).Warn("periodic orphan sweep of cleanup statuses failed",
			zap.String("logName", logHandle.GetName()), zap.Int64("logId", logId), zap.Error(err))
	}
	if err := notifyManager.CleanupOrphanedStatuses(ctx, logId, bound); err != nil {
		logger.Ctx(ctx).Warn("periodic orphan sweep of compacted notify statuses failed",
			zap.String("logName", logHandle.GetName()), zap.Int64("logId", logId), zap.Error(err))
	}
}
