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
	"errors"
	"math"
	"strconv"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/metrics"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

const (
	ReaderScopeName = "LogReader"
	// UpdateReaderInfoIntervalMs bounds how often a reader re-reports an unchanged
	// read position. It also bounds how long a temp info key lost to a lease
	// expiry stays missing, since the periodic report is what re-creates it.
	//
	// It must stay well above the etcd request timeout. The report is issued
	// synchronously on the ReadNext path, so when etcd is degraded enough that
	// each write burns its full timeout, an interval shorter than that timeout
	// is already elapsed again by the time the next poll comes round: every
	// batch boundary would then stall for a full timeout instead of one stall
	// per interval. Shortening the post-lease-loss recovery window is not worth
	// that trade - opening the window at all takes a full session TTL of
	// continuous etcd unavailability, i.e. exactly the conditions under which
	// the tighter interval does the most damage.
	UpdateReaderInfoIntervalMs = 30000
	NoDataReadWaitIntervalMs   = 200
	DefaultBatchEntriesLimit   = 200
)

//go:generate mockery --dir=./woodpecker/log --name=LogReader --structname=LogReader --output=mocks/mocks_woodpecker/mocks_log_handle --filename=mock_log_reader.go --with-expecter=true  --outpkg=mocks_log_handle
type LogReader interface {
	// ReadNext reads the next log message from the log, blocking until a message
	// is available. It returns the log message and an error if any occurs.
	ReadNext(ctx context.Context) (*LogMessage, error)
	// Close closes the log reader.
	// It returns an error if any occurs during the closing process.
	Close(ctx context.Context) error
	// GetName returns the name of this reader.
	GetName() string
}

// ReaderNotifier is an optional capability of a LogReader.
type ReaderNotifier interface {
	// Notify hints that new data may be available. It wakes an idle ReadNext
	// or lets an in-flight attempt retry without waiting if it finds no data.
	// It is non-blocking, safe to call concurrently with ReadNext and other
	// Notify calls, and may coalesce multiple hints into a single retry.
	Notify()
}

var (
	_ LogReader      = (*logBatchReaderImpl)(nil)
	_ ReaderNotifier = (*logBatchReaderImpl)(nil)
)

// An efficient reader that loads fragments and yields elements one by one during traversal.
type logBatchReaderImpl struct {
	logName    string
	logId      int64
	logIdStr   string // for metrics label only
	logHandle  LogHandle
	from       *LogMessageId
	readerName string
	notifyCh   chan struct{}
	logNs      string
	// readerTempSession keeps this reader's temp info alive in metadata for as
	// long as the reader lives, independently of read progress, and is what
	// authorizes it to update that info. It is retired on Close.
	readerTempSession meta.ReaderTempInfoSession

	pendingReadSegmentId int64
	pendingReadEntryId   int64
	currentSegmentHandle segment.SegmentHandle
	batch                *proto.BatchReadResult
	next                 int
	lastRead             int64
	// lastReported is when the read position was last written to metadata. It is
	// tracked separately from lastRead because lastRead only advances when an
	// entry is actually returned: an idle reader parked on an active segment
	// never advances it, so gating the periodic report on lastRead would re-write
	// an unchanged position on every poll.
	lastReported int64
	// lastReportedSegmentId/lastReportedEntryId are where this reader was at the moment lastReported
	// records, so the three read as one set: when it last reported, and where it was. The current
	// position is compared against them to tell whether it has moved at all, which is the only
	// state in which the skip ranges are consulted: ErrEntryNotFound is also the steady state of a
	// reader tailing an idle log, so asking on every one of those would re-read the record on every
	// poll.
	lastReportedSegmentId int64
	lastReportedEntryId   int64
	// skips is what this reader has been told to pass over, held across reads. Looking it up costs
	// one map lookup, so it is checked on every segment resolved; re-reading it costs a metadata
	// read, so that happens only while stuck.
	skips *proto.LogSkipRanges
	// A corrupt block can stall many consecutive ReadNext calls on this reader.
	corruptionWarn logger.Cooldown
}

// publishReadFrontierMetric records where this reader has got to. Observability
// only: nothing in the read path reads it back.
func (l *logBatchReaderImpl) publishReadFrontierMetric(segmentId, entryId int64) {
	// Latest asks to start at the tail; it is not a position. Publishing it would
	// show the reader sitting at ~9.2e18 until it delivered something, which a
	// tail reader on an idle log never does.
	if segmentId == LatestLogMessageID().SegmentId {
		return
	}
	metrics.SetReadFrontier(l.logNs, l.logIdStr, l.readerName, segmentId, entryId)
}

// retireReadFrontierMetric drops this reader's series. reader_name is unique per
// open, so a series left behind is a gauge nothing will ever update or remove
// again, reporting a closed reader as one sitting permanently behind.
//
// Not safe against a concurrent ReadNext, like the rest of the reader.
func (l *logBatchReaderImpl) retireReadFrontierMetric() {
	metrics.ClearReadFrontier(l.logNs, l.logIdStr, l.readerName)
}

func NewLogBatchReader(ctx context.Context, logHandle LogHandle, segmentHandle segment.SegmentHandle, from *LogMessageId, readerName string, readerTempSession meta.ReaderTempInfoSession, cfg *config.Configuration) (LogReader, error) {
	if readerTempSession == nil {
		// A reader without a session would silently stop reporting its read
		// position and stop protecting the segments it still needs from cleanup
		return nil, werr.ErrLogReaderTempInfoError.WithCauseErrMsg("reader temp info session is required")
	}
	now := time.Now().UnixMilli()
	reader := &logBatchReaderImpl{
		logName:              logHandle.GetName(),
		logId:                logHandle.GetId(),
		logIdStr:             strconv.FormatInt(logHandle.GetId(), 10),
		logHandle:            logHandle,
		from:                 from,
		currentSegmentHandle: segmentHandle,
		pendingReadSegmentId: from.SegmentId,
		pendingReadEntryId:   from.EntryId,
		readerName:           readerName,
		notifyCh:             make(chan struct{}, 1),
		readerTempSession:    readerTempSession,
		logNs:                metrics.BuildLogNs(cfg.Minio.BucketName, cfg.Minio.RootPath),
		batch:                nil,
		next:                 0,
		lastRead:             now,
		lastReported:         now,
		// The opening position is the first thing to compare against, so a reader that has not
		// moved by the first tick is recognised then rather than one tick later.
		lastReportedSegmentId: from.SegmentId,
		lastReportedEntryId:   from.EntryId,
		// skips is deliberately empty here. The ranges are a statement of fact an operator
		// established -- typically that a disk is damaged and the entries are permanently
		// unreadable -- and the cost of reading them is paid only when the reader actually stalls
		// on an entry it cannot get past. A reader that is advancing never reads the record. A
		// reader that opens inside a declared range stalls like any other and moves past it on the
		// next tick.
	}
	// Publish where the reader opens, so one that never delivers a first entry -
	// waiting out ErrSegmentNotFound, or parked at the tail of an idle log - is
	// still distinguishable from no reader at all. A reader opened at Latest has
	// no position yet and gets one from the tail read instead.
	reader.publishReadFrontierMetric(from.SegmentId, from.EntryId)
	return reader, nil
}

// Notify only queues a hint. Leave notifyCh open on Close so late sends are safe.
func (l *logBatchReaderImpl) Notify() {
	select {
	case l.notifyCh <- struct{}{}:
	default:
	}
}

// ReadNext reads the next log message from the log, blocking until a message is returned.
// The main logic is: for each segment, it retrieves batches and caches them locally, then returns them one by one.
// Whether a segment is fully read is determined only when the segment EOF is encountered, at which point the next segment is read.
// Missing entries and corrupt blocks keep the reader at the same position.
// Retrying here allows a replica to recover or a declared skip range to take effect.
func (l *logBatchReaderImpl) ReadNext(ctx context.Context) (*LogMessage, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ReaderScopeName, "ReadNext")
	defer sp.End()
	start := time.Now()

	if l.logHandle == nil {
		metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "error").Observe(float64(time.Since(start).Milliseconds()))
		return nil, werr.ErrInternalError.WithCauseErrMsg("log handle is not initialized")
	}

	// Until the first successful batch, remember only the segment ID. The
	// log handle may evict a stale handle between polls of this ReadNext.
	retrySegmentId := int64(-1)
	for {
		// Reset start time for each iteration to avoid inflating latency
		// with wait/retry time from previous iterations
		start = time.Now()

		// Check if context is done
		select {
		case <-ctx.Done():
			metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "cancel").Observe(float64(time.Since(start).Milliseconds()))
			return nil, ctx.Err()
		default:
			// Continue with read operation
		}

		// get if cache fragment exists
		if l.batch != nil && l.next < len(l.batch.Entries) {
			readEntryData := l.batch.Entries[l.next]
			logMsg, err := l.unmarshalAndCreateLogMessage(ctx, readEntryData.Values, readEntryData.SegId, readEntryData.EntryId)
			if err != nil {
				metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "error").Observe(float64(time.Since(start).Milliseconds()))
				// clear cache to avoid re-processing corrupted data
				l.batch = nil
				l.next = 0
				return nil, err
			}
			l.pendingReadEntryId += 1
			l.next += 1
			l.lastRead = time.Now().UnixMilli() // Update last read timestamp
			metrics.WpClientReadEntriesTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
			metrics.WpLogReaderBytesRead.WithLabelValues(l.logNs, l.logIdStr).Add(float64(len(readEntryData.Values)))
			l.publishReadFrontierMetric(readEntryData.SegId, readEntryData.EntryId)
			metrics.WpClientReadLatency.WithLabelValues(l.logNs, l.logIdStr).Observe(float64(time.Since(start).Milliseconds()))
			metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "success").Observe(float64(time.Since(start).Milliseconds()))
			return logMsg, nil
		}

		// This attempt covers earlier hints. Keep any hint arriving during
		// segment lookup or batch I/O for the next no-data wait.
		select {
		case <-l.notifyCh:
		default:
		}

		segHandle, segId, entryId, err := l.getNextSegHandleAndIDs(ctx, retrySegmentId)
		if err != nil && werr.ErrSegmentNotFound.Is(err) {
			// segment not found, wait and try again
			if waitErr := l.waitWithContext(ctx); waitErr != nil {
				metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "cancel").Observe(float64(time.Since(start).Milliseconds()))
				return nil, waitErr
			}
			continue
		}
		if err != nil {
			// A segment reading error is returned to the application caller, who should decide whether to attempt the call again
			metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "error").Observe(float64(time.Since(start).Milliseconds()))
			return nil, werr.ErrLogReaderReadFailed.WithCauseErr(err)
		}
		retrySegmentId = segId

		// Report on a segment change, or periodically. The periodic report is what
		// re-creates the key after a lease loss, so it must keep running even when
		// the position is unchanged - but at its own interval, not once per poll.
		now := time.Now().UnixMilli()
		if segId > l.pendingReadSegmentId || l.lastReported+UpdateReaderInfoIntervalMs < now {
			l.onReportTick(ctx, now, segId, entryId)
			// update reader info with the session this reader owns
			updateReaderErr := l.logHandle.GetMetadataProvider().UpdateReaderTempInfo(ctx, l.readerTempSession, l.lastReported, l.lastReportedSegmentId, l.lastReportedEntryId)
			if updateReaderErr != nil {
				metrics.WpLogReaderTempInfoErrorsTotal.WithLabelValues(l.logNs, l.logIdStr, "update").Inc()
				logger.Ctx(ctx).Warn("update reader info failed", zap.String("logName", l.logName), zap.Int64("logId", l.logId), zap.String("readerName", l.readerName), zap.Int64("pendingReadSegmentId", l.pendingReadSegmentId), zap.Int64("nextReadSegmentId", segId), zap.Error(updateReaderErr))
			}
		}

		// Checked on every resolved position, not only when stuck: the lookup is one map probe on
		// a map that is nil unless an operator has declared something for this log.
		if l.skipPast(ctx, segId, entryId) {
			continue
		}

		// assert segHandle != nil, and read the next batch
		// read next batch
		var lastReadState *proto.LastReadState
		if l.batch != nil && l.batch.LastReadState != nil && l.batch.LastReadState.SegmentId == segId {
			lastReadState = l.batch.LastReadState
		}
		batchResult, readBatchErr := segHandle.ReadBatchAdv(ctx, entryId, DefaultBatchEntriesLimit, lastReadState)
		metrics.WpClientReadRequestsTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
		if readBatchErr != nil {
			// Check if it's end of file error - this is the only reliable way to know segment is finished
			if werr.ErrFileReaderEndOfFile.Is(readBatchErr) {
				logger.Ctx(ctx).Debug("segment reached end of file, move to next segment", zap.String("logName", l.logName), zap.Int64("logId", l.logId), zap.String("readerName", l.readerName), zap.Int64("segmentId", segId), zap.Int64("entryId", entryId))
				l.pendingReadSegmentId = segId + 1
				l.pendingReadEntryId = 0
				continue
			}

			// Replica selection is complete. Keep this reader alive so report
			// ticks can pick up a skip range without advancing past a bad block.
			corrupt := errors.Is(readBatchErr, werr.ErrFileReaderCorrupted)
			if corrupt {
				metrics.WpLogReaderCorruptionRetriesTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
				if l.corruptionWarn.Allow(time.Minute) {
					logger.Ctx(ctx).Warn("read entries error",
						zap.String("logName", l.logName), zap.Int64("logId", l.logId),
						zap.String("readerName", l.readerName), zap.Int64("segmentId", segId),
						zap.Int64("entryId", entryId), zap.Bool("retryingCorruptBlock", true), zap.Error(readBatchErr))
				}
			}
			if werr.ErrEntryNotFound.Is(readBatchErr) || corrupt {
				if waitErr := l.waitWithContext(ctx); waitErr != nil {
					metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "cancel").Observe(float64(time.Since(start).Milliseconds()))
					return nil, waitErr
				}
				continue
			}

			// For other errors, return them directly
			metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "error").Observe(float64(time.Since(start).Milliseconds()))
			logger.Ctx(ctx).Warn("read entries error", zap.String("logName", l.logName), zap.Int64("logId", l.logId), zap.Int64("segmentId", segId), zap.Int64("entryId", entryId), zap.Error(readBatchErr))
			return nil, readBatchErr
		}

		// Defensive: a rebuilt reader (e.g. after the local data.log was reclaimed post-compaction)
		// can hand back an empty batch for a resume that no longer resolves; treat it as "no entry
		// available yet" (wait + retry) instead of indexing into an empty slice.
		if batchResult == nil || len(batchResult.Entries) == 0 {
			l.batch = nil
			if waitErr := l.waitWithContext(ctx); waitErr != nil {
				metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "cancel").Observe(float64(time.Since(start).Milliseconds()))
				return nil, waitErr
			}
			continue
		}

		// update batch
		l.batch = batchResult
		l.next = 0
		// get one entry
		oneEntry := l.batch.Entries[l.next]
		logMsg, err := l.unmarshalAndCreateLogMessage(ctx, oneEntry.Values, segId, entryId)
		if err != nil {
			metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "error").Observe(float64(time.Since(start).Milliseconds()))
			// clear cache to avoid re-processing corrupted data
			l.batch = nil
			l.next = 0
			return nil, err
		}
		// move cursor
		l.currentSegmentHandle = segHandle
		l.pendingReadSegmentId = oneEntry.SegId
		l.pendingReadEntryId = oneEntry.EntryId + 1
		l.next += 1
		l.lastRead = time.Now().UnixMilli() // Update last read timestamp

		// update metrics
		metrics.WpClientReadEntriesTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
		metrics.WpLogReaderBytesRead.WithLabelValues(l.logNs, l.logIdStr).Add(float64(len(oneEntry.Values)))
		l.publishReadFrontierMetric(oneEntry.SegId, oneEntry.EntryId)
		metrics.WpClientReadLatency.WithLabelValues(l.logNs, l.logIdStr).Observe(float64(time.Since(start).Milliseconds()))
		metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "read_next", "success").Observe(float64(time.Since(start).Milliseconds()))
		return logMsg, nil
	}
}

// onReportTick is the periodic point at which this reader notes where it is. It is the only place
// the three lastReported* fields are maintained, so there is nothing for the caller to keep in step
// with -- and the position it publishes afterwards is the same local value, rather than a field
// this has just written, so reordering the two cannot make the report lag a tick behind.
//
// Before moving the baseline it answers the one question the skip ranges are consulted on: has this
// reader moved since the last tick. That condition is the whole cost discipline. ErrEntryNotFound is
// the steady state of a reader tailing an idle log, so asking on every one of them would re-read
// the record on every poll of every healthy reader.
func (l *logBatchReaderImpl) onReportTick(ctx context.Context, now, segmentId, entryId int64) {
	if segmentId == l.lastReportedSegmentId && entryId == l.lastReportedEntryId {
		l.skips = l.logHandle.GetSkipRanges(ctx)
	} else {
		// The position moved, so the snapshot fetched for the stall that just ended no longer matches
		// where the reader is. Drop it: the record is re-read on the next stall, which is also when a
		// range withdrawn in the meantime stops being applied.
		l.skips = nil
	}
	l.lastReported, l.lastReportedSegmentId, l.lastReportedEntryId = now, segmentId, entryId
}

// skipPast moves the read position past a declared range covering the current position, and
// reports whether it moved. Giving up entries is never silent: the range is logged and counted.
//
// It consults the snapshot only at the position that fetched it (lastReported*): the ranges are a
// statement about entries this reader is stuck on, so a position reached later by normal reads must
// not be skipped from a snapshot taken for an earlier stall. This is what keeps a snapshot taken
// during a stall but never acted on from firing at a later position the reader reached by simply
// reading.
func (l *logBatchReaderImpl) skipPast(ctx context.Context, segmentId, entryId int64) bool {
	if segmentId != l.lastReportedSegmentId || entryId != l.lastReportedEntryId {
		return false
	}
	skip := meta.SkipRangeCovering(l.skips, segmentId, entryId)
	if skip == nil {
		return false
	}
	l.pendingReadSegmentId, l.pendingReadEntryId = segmentId, skip.GetToEntryId()+1
	// LastReadState caches a physical location -- block, offset, node -- and the test that reuses
	// it compares only the segment id, so a jump within one segment would otherwise resume from a
	// stale block offset.
	l.batch, l.next = nil, 0
	logger.Ctx(ctx).Warn("reader moved past an operator-declared skip range; those entries are not delivered",
		zap.String("logName", l.logName),
		zap.Int64("logId", l.logId),
		zap.String("readerName", l.readerName),
		zap.Int64("segmentId", segmentId),
		zap.Int64("fromEntryId", skip.GetFromEntryId()),
		zap.Int64("toEntryId", skip.GetToEntryId()),
		zap.Int64("resumeEntryId", skip.GetToEntryId()+1),
		zap.String("reason", skip.GetReason()))
	metrics.WpLogReaderSkipRangeSkipsTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
	// The position guard above already limits the snapshot to the stall position; drop it so the
	// next stall re-reads the record rather than consulting a set that has been acted on. This is
	// how a range withdrawn in the meantime stops being applied.
	l.skips = nil
	return true
}

func (l *logBatchReaderImpl) Close(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ReaderScopeName, "Close")
	defer sp.End()
	start := time.Now()

	// Drop this reader's frontier series unconditionally: the reader is being
	// discarded either way, and reader_name is unique per reader, so leaving it
	// behind would add a permanently frozen series on every scanner restart.
	l.retireReadFrontierMetric()

	err := l.logHandle.GetMetadataProvider().DeleteReaderTempInfo(ctx, l.readerTempSession)
	status := "success"
	if err != nil {
		metrics.WpLogReaderTempInfoErrorsTotal.WithLabelValues(l.logNs, l.logIdStr, "delete").Inc()
		logger.Ctx(ctx).Warn("delete reader info failed",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.String("readerName", l.readerName),
			zap.Error(err))
		status = "error"
	}

	metrics.WpLogReaderOperationLatency.WithLabelValues(l.logNs, l.logIdStr, "close", status).Observe(float64(time.Since(start).Milliseconds()))
	return err
}

func (l *logBatchReaderImpl) getNextSegHandleAndIDs(ctx context.Context, retrySegmentId int64) (segment.SegmentHandle, int64, int64, error) {
	// GetNextSegmentId lists every segment in the log. A batch read or idle
	// poll within the same segment only needs the handle's cached metadata.
	current := l.currentSegmentHandle
	if current != nil && current.GetId(ctx) == l.pendingReadSegmentId && l.isEntryInCurrentSegment(ctx) {
		return current, l.pendingReadSegmentId, l.pendingReadEntryId, nil
	}

	// Before the first batch, retry through the log's handle cache. A cache
	// miss looks up one segment. If it is gone, resolve the truncation
	// boundary below instead of treating a missing entry as proof of GC.
	if retrySegmentId >= 0 && retrySegmentId == l.pendingReadSegmentId {
		handle, err := l.logHandle.GetExistsReadonlySegmentHandle(ctx, retrySegmentId)
		if err == nil {
			return handle, retrySegmentId, l.pendingReadEntryId, nil
		}
		if !werr.ErrSegmentNotFound.Is(err) {
			return nil, -1, -1, err
		}
	}

	nextSegmentId, err := l.logHandle.GetNextSegmentId(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("get next segment id error",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.String("readerName", l.readerName),
			zap.Error(err))
		return nil, -1, -1, err
	}

	latestSegmentId := nextSegmentId - 1
	if l.pendingReadSegmentId == LatestLogMessageID().SegmentId {
		segHandle, segmentId, entryId, tailErr := l.handleTailRead(ctx, latestSegmentId)
		// handleTailRead turns the sentinel into a real position - the tail of the
		// last segment, or the start of one that does not exist yet. This is where
		// a tail reader gets a frontier at all, since the position it was opened
		// with was not one; on the paths that leave the sentinel in place the
		// publish below is a no-op.
		l.publishReadFrontierMetric(l.pendingReadSegmentId, l.pendingReadEntryId)
		return segHandle, segmentId, entryId, tailErr
	}

	return l.findNextReadableSegment(ctx, latestSegmentId)
}

// handleTailRead handles the case where we want to read from the latest active segment
func (l *logBatchReaderImpl) handleTailRead(ctx context.Context, latestSegmentId int64) (segment.SegmentHandle, int64, int64, error) {
	// Try to get the last active segment (latestSegmentId - 1)
	lastSegmentId := latestSegmentId
	if lastSegmentId < 0 {
		// No segments exist yet, wait for the first segment
		logger.Ctx(ctx).Debug("no segments exist yet, tail read from first segment",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.String("readerName", l.readerName))
		l.pendingReadSegmentId = 0
		l.pendingReadEntryId = 0
		return nil, -1, -1, werr.ErrSegmentNotFound.WithCauseErrMsg("no segments exists yet")
	}

	segHandle, err := l.logHandle.GetExistsReadonlySegmentHandle(context.Background(), lastSegmentId)
	if err != nil && werr.ErrSegmentNotFound.Is(err) {
		// Last segment doesn't exist, wait for future segment
		logger.Ctx(ctx).Debug("the segment doesn't exist yet, tail read from it's first entry",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.Int64("lastSegmentId", lastSegmentId),
			zap.String("readerName", l.readerName))
		l.pendingReadSegmentId = lastSegmentId
		l.pendingReadEntryId = 0
		return nil, -1, -1, werr.ErrSegmentNotFound.WithCauseErrMsg("last segment doesn't exist yet")
	}

	if err != nil {
		logger.Ctx(ctx).Warn("get last segment handle error",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.Int64("lastSegmentId", lastSegmentId),
			zap.String("readerName", l.readerName),
			zap.Error(err))
		return nil, -1, -1, err
	}

	// get  last confirmed entry ID of the last segment
	lastConfirmedId, err := segHandle.GetLastAddConfirmed(context.Background())
	if err != nil {
		if werr.ErrFileReaderNoBlockFound.Is(err) {
			// No entries in the segment yet, it is a new active segment,start to read it's first entry
			logger.Ctx(ctx).Debug("tail read from last active segment first entry",
				zap.String("logName", l.logName),
				zap.Int64("logId", l.logId),
				zap.Int64("segmentId", segHandle.GetId(ctx)),
				zap.String("readerName", l.readerName))
			l.pendingReadSegmentId = segHandle.GetId(context.Background())
			l.pendingReadEntryId = 0
			return segHandle, segHandle.GetId(context.Background()), 0, nil
		}
		logger.Ctx(ctx).Warn("get segment LAC failed",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.Int64("segmentId", segHandle.GetId(ctx)),
			zap.String("readerName", l.readerName),
			zap.Error(err))
		return nil, -1, -1, err
	}

	logger.Ctx(ctx).Debug("tail read from last active segment lac",
		zap.String("logName", l.logName),
		zap.Int64("logId", l.logId),
		zap.Int64("segmentId", segHandle.GetId(ctx)),
		zap.Int64("lastConfirmedId", lastConfirmedId),
		zap.String("readerName", l.readerName))
	l.pendingReadSegmentId = segHandle.GetId(context.Background())
	l.pendingReadEntryId = lastConfirmedId + 1
	return segHandle, segHandle.GetId(context.Background()), lastConfirmedId + 1, nil
}

// isEntryInCurrentSegment checks if the pending entry is within the current segment's range
func (l *logBatchReaderImpl) isEntryInCurrentSegment(ctx context.Context) bool {
	m := l.currentSegmentHandle.GetMetadata(ctx)

	// For completed segments, fast check if entry ID is within range
	if m.Metadata.State != proto.SegmentState_Active {
		if m.Metadata.LastEntryId >= l.pendingReadEntryId {
			logger.Ctx(ctx).Debug("current completed segment contains the pending read entry",
				zap.String("logName", l.logName),
				zap.Int64("logId", l.logId),
				zap.Int64("segmentId", l.currentSegmentHandle.GetId(ctx)),
				zap.Int64("lastEntryId", m.Metadata.LastEntryId),
				zap.String("readerName", l.readerName),
				zap.Int64("pendingReadEntryId", l.pendingReadEntryId))
			return true
		}
		return false
	}

	// For active segments, always try to read the segment
	return true
}

// findNextReadableSegment finds the next segment that can be read from.
//
// A segment that is logically Truncated but still physically present is readable:
// truncation only adjusts the start position at open time (see
// logHandleImpl.adjustPendingReadPointIfTruncated). The only thing that forces a
// runtime position move is physical GC, detected via ErrSegmentNotFound. (issue #209)
//
// When a segment is missing we distinguish "GC'd" from "not written yet" using the
// truncation point: a missing segment whose id <= truncatedSegmentId has been GC'd
// (cleanup only deletes segments up to the truncation point, and the truncation
// segment itself can be GC'd once the point advances), so we skip forward to the
// oldest segment that still exists; a missing segment beyond the truncation point is
// not written yet, so we stop and let the caller wait. When the log was never
// truncated (truncatedSegmentId < 0) there is no GC region, so a missing segment is
// always treated as not-yet-written.
func (l *logBatchReaderImpl) findNextReadableSegment(ctx context.Context, latestSegmentId int64) (segment.SegmentHandle, int64, int64, error) {
	// Start searching from the next segment (entry ID will be 0)
	nextSegmentId := l.pendingReadSegmentId
	nextEntryId := l.pendingReadEntryId

	// truncatedSegmentId is fetched lazily, only on the first ErrSegmentNotFound, so
	// that idle tail readers (pending > latest, loop body never runs) do not read meta
	// on every poll (cf. #189/#190).
	var truncatedSegmentId int64 = -1
	truncatedFetched := false

	for nextSegmentId <= latestSegmentId {
		segHandle, err := l.logHandle.GetExistsReadonlySegmentHandle(context.Background(), nextSegmentId)
		if err != nil && !werr.ErrSegmentNotFound.Is(err) {
			logger.Ctx(ctx).Warn("get segment handle error",
				zap.String("logName", l.logName),
				zap.Int64("logId", l.logId),
				zap.Int64("segmentId", nextSegmentId),
				zap.String("readerName", l.readerName),
				zap.Error(err))
			return nil, -1, -1, err
		}

		if err != nil && werr.ErrSegmentNotFound.Is(err) {
			// Segment metadata is gone. Decide whether it was physically GC'd (skip
			// forward) or simply not written yet (stop and let the caller wait).
			if !truncatedFetched {
				truncatedSegmentId = l.fetchTruncatedSegmentIdForSkip(ctx)
				truncatedFetched = true
			}
			if truncatedSegmentId >= 0 && nextSegmentId <= truncatedSegmentId {
				// Within the GC-able range and missing -> it has been cleaned. Probe
				// forward to the next segment.
				nextSegmentId++
				continue
			}
			// Beyond the truncation point (or never truncated): treat as not-yet-written
			// and let the caller wait for it without moving the read position.
			break
		}

		// assert segHandle != nil
		if segHandle != nil {
			m := segHandle.GetMetadata(context.Background())

			// NOTE: a Truncated-but-still-present segment is readable and must NOT be
			// skipped here; logical truncation is enforced only at open time. (#209)
			logger.Ctx(ctx).Debug("found readable segment",
				zap.String("logName", l.logName),
				zap.Int64("logId", l.logId),
				zap.Int64("segmentId", segHandle.GetId(ctx)),
				zap.String("state", m.Metadata.State.String()),
				zap.String("readerName", l.readerName))
			if nextSegmentId > l.pendingReadSegmentId {
				// We advanced past one or more physically cleaned (GC'd) segments to
				// satisfy this read. Surface the forced position move for audit. (#209)
				logger.Ctx(ctx).Warn("requested read position is in a cleaned(GC'd) range, skipping forward to the oldest available segment",
					zap.String("logName", l.logName),
					zap.Int64("logId", l.logId),
					zap.String("readerName", l.readerName),
					zap.Int64("requestedSegmentId", l.pendingReadSegmentId),
					zap.Int64("requestedEntryId", l.pendingReadEntryId),
					zap.Int64("resumeSegmentId", nextSegmentId),
					zap.String("resumeSegmentState", m.Metadata.State.String()))
				metrics.WpLogReaderGCSkipsTotal.WithLabelValues(l.logNs, l.logIdStr).Inc()
				// move to nextSegment's first entryId
				nextEntryId = 0
			}
			return segHandle, nextSegmentId, nextEntryId, nil
		}

		// Move to next segment
		nextSegmentId++
	}

	// No existing segment found, wait for future segment (silent: this is the
	// steady-state of an idle tail reader and must not log on every poll, issue #190).
	return nil, -1, -1, werr.ErrSegmentNotFound.WithCauseErrMsg("no existing readable segment found")
}

// fetchTruncatedSegmentIdForSkip returns the current truncation point's segment id,
// used to decide whether a missing segment was physically GC'd. If the truncation
// point cannot be read, it degrades to the legacy bounded scan (skip the missing
// segment within [pending, latest]) instead of blocking, by returning math.MaxInt64.
func (l *logBatchReaderImpl) fetchTruncatedSegmentIdForSkip(ctx context.Context) int64 {
	truncatedId, err := l.logHandle.GetTruncatedRecordId(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("failed to get truncation point while resolving a missing segment, falling back to skip",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.String("readerName", l.readerName),
			zap.Error(err))
		return math.MaxInt64
	}
	return truncatedId.SegmentId
}

func (l *logBatchReaderImpl) GetName() string {
	return l.readerName
}

// unmarshalAndCreateLogMessage is a helper function to reduce code duplication
func (l *logBatchReaderImpl) unmarshalAndCreateLogMessage(ctx context.Context, data []byte, segmentId, entryId int64) (*LogMessage, error) {
	logMsg, err := UnmarshalMessage(data)
	if err != nil {
		logger.Ctx(ctx).Warn("unmarshal message error",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.Int64("segmentId", segmentId),
			zap.Int64("entryId", entryId),
			zap.Error(err))
		return nil, werr.ErrLogReaderReadFailed.WithCauseErr(err)
	}

	logMsg.Id = &LogMessageId{
		SegmentId: segmentId,
		EntryId:   entryId,
	}
	return logMsg, nil
}

// waitWithContext waits for a hint, the next poll, or cancellation.
func (l *logBatchReaderImpl) waitWithContext(ctx context.Context) error {
	select {
	case <-l.notifyCh:
		return ctx.Err()
	case <-time.After(NoDataReadWaitIntervalMs * time.Millisecond):
		return nil
	case <-ctx.Done():
		logger.Ctx(ctx).Debug("wait with context done",
			zap.String("logName", l.logName),
			zap.Int64("logId", l.logId),
			zap.String("readerName", l.readerName),
			zap.Int64("segmentId", l.pendingReadSegmentId),
			zap.Int64("entryId", l.pendingReadEntryId))
		return ctx.Err()
	}
}
