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
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/metrics"
	storageclient "github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/client"
	"github.com/zilliztech/woodpecker/woodpecker/quorum"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

//go:generate mockery --dir=./woodpecker/log --name=LogHandle --structname=LogHandle --output=mocks/mocks_woodpecker/mocks_log_handle --filename=mock_log_handle.go --with-expecter=true  --outpkg=mocks_log_handle
type LogHandle interface {
	// GetName returns the name of the log.
	GetName() string
	// GetId returns the ID of the log.
	GetId() int64
	// GetSegments retrieves the segment metadata for the log.
	GetSegments(ctx context.Context) (map[int64]*meta.SegmentMeta, error)
	// OpenLogWriter opens an appropriate log writer based on fence policy configuration.
	OpenLogWriter(ctx context.Context) (LogWriter, error)
	// OpenLogReader opens a reader for the log with the specified log message ID.
	OpenLogReader(ctx context.Context, from *LogMessageId, readerBaseName string) (LogReader, error)
	// GetLastRecordId returns the last record ID of the log.
	GetLastRecordId(ctx context.Context) (*LogMessageId, error)
	// Truncate truncates the log to the specified record ID (inclusive).
	Truncate(ctx context.Context, recordId *LogMessageId) error
	// GetTruncatedRecordId returns the last truncated record ID of the log.
	GetTruncatedRecordId(ctx context.Context) (*LogMessageId, error)
	// GetSkipRanges returns the entry ranges an operator has declared unreadable for this log,
	// indexed by segment id. Nil when there are none, which is the normal case.
	GetSkipRanges(ctx context.Context) *proto.LogSkipRanges
	// CheckAndSetSegmentTruncatedIfNeed checks if the segment needs to be truncated and sets the truncated flag accordingly.
	CheckAndSetSegmentTruncatedIfNeed(ctx context.Context) error
	// GetNextSegmentId returns the next new segment ID for the log.
	GetNextSegmentId(ctx context.Context) (int64, error)
	// GetMetadataProvider returns the metadata provider instance.
	GetMetadataProvider() meta.MetadataProvider
	// GetOrCreateWritableSegmentHandle returns the writable segment handle for the log, means creating a new one
	GetOrCreateWritableSegmentHandle(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string)) (segment.SegmentHandle, error)
	// GetExistsReadonlySegmentHandle returns the segment handle for the specified segment ID if it exists.
	GetExistsReadonlySegmentHandle(ctx context.Context, segmentId int64) (segment.SegmentHandle, error)
	// GetRecoverableSegmentHandle returns the segment handle for the specified segment ID if it exists and is in recovery state.
	GetRecoverableSegmentHandle(ctx context.Context, segmentId int64) (segment.SegmentHandle, error)
	// CompleteAllActiveSegmentIfExists completes all active segment handles for the log.
	CompleteAllActiveSegmentIfExists(ctx context.Context) error
	// Close closes the log handle.
	Close(ctx context.Context) error
	// GetCurrentWritableSegmentHandle returns the current writable segment handle for the log.
	// TODO Test only
	GetCurrentWritableSegmentHandle(ctx context.Context) segment.SegmentHandle
	// RollWritableSegmentIfDue seals the open writable segment when the rolling policy
	// says it is due. Run from the auditor so a log that has stopped receiving writes
	// still rolls on time; without it the segment stays Active forever and the node
	// holding its data can never drain. Never creates a segment.
	RollWritableSegmentIfDue(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string)) error
}

const (
	LogHandleScopeName = "LogHandle"
)

var _ LogHandle = (*logHandleImpl)(nil)

type logHandleImpl struct {
	sync.RWMutex

	Name           string
	Id             int64
	LastSegmentId  atomic.Int64 // Holds the last segment ID for cache only; only used to fetch the next New segment ID.
	SegmentHandles map[int64]segment.SegmentHandle
	// active writable segment handle index
	WritableSegmentId int64
	Metadata          meta.MetadataProvider
	ClientPool        client.LogStoreClientPool

	// rolling policy
	// atomic so the auditor can read it without the log handle's lock; see
	// RollWritableSegmentIfDue. Written under that lock.
	lastRolloverTimeMs atomic.Int64
	rollingPolicy      segment.RollingPolicy
	cfg                *config.Configuration
	logNs              string

	// Background cleanup goroutine management
	ctx         context.Context
	cancel      context.CancelFunc
	cleanupWg   sync.WaitGroup
	cleanupDone chan struct{}

	// select quorumNode
	selectQuorumFunc func(context.Context) (*proto.QuorumInfo, error)

	// object storage client for direct read of sealed segments (nil if disabled)
	objectStorageClient storageclient.ObjectStorage
}

func NewLogHandle(name string, logId int64, segments map[int64]*meta.SegmentMeta, meta meta.MetadataProvider, clientPool client.LogStoreClientPool,
	cfg *config.Configuration, selectQuorumFunc func(context.Context) (*proto.QuorumInfo, error),
	objectStorageClient storageclient.ObjectStorage,
) LogHandle {
	// default 10min or 64MB rollover segment
	maxInterval := cfg.Woodpecker.Client.SegmentRollingPolicy.MaxInterval.Seconds()
	defaultRollingPolicy := segment.NewDefaultRollingPolicy(int64(maxInterval*1000), cfg.Woodpecker.Client.SegmentRollingPolicy.MaxSize.Int64(), cfg.Woodpecker.Client.SegmentRollingPolicy.MaxBlocks)
	lastSegmentNo := int64(-1)
	for _, segmentMeta := range segments {
		if lastSegmentNo < segmentMeta.Metadata.SegNo {
			lastSegmentNo = segmentMeta.Metadata.SegNo
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	logNs := metrics.BuildLogNs(cfg.Minio.BucketName, cfg.Minio.RootPath)
	logIdStr := strconv.FormatInt(logId, 10)
	l := &logHandleImpl{
		Name:                name,
		Id:                  logId,
		SegmentHandles:      make(map[int64]segment.SegmentHandle),
		WritableSegmentId:   -1,
		Metadata:            meta,
		ClientPool:          clientPool,
		rollingPolicy:       defaultRollingPolicy,
		cfg:                 cfg,
		logNs:               logNs,
		ctx:                 ctx,
		cancel:              cancel,
		cleanupDone:         make(chan struct{}),
		selectQuorumFunc:    selectQuorumFunc,
		objectStorageClient: objectStorageClient,
	}
	l.LastSegmentId.Store(lastSegmentNo)
	seedSegmentFrontierMetrics(logNs, logIdStr, segments)

	l.startBackgroundCleanup()
	return l
}

type frontierCandidate struct {
	segmentID int64
	entryID   int64
	ok        bool
}

func (f *frontierCandidate) observe(segmentID, entryID int64) {
	if !f.ok || segmentID > f.segmentID || (segmentID == f.segmentID && entryID > f.entryID) {
		f.segmentID = segmentID
		f.entryID = entryID
		f.ok = true
	}
}

func seedSegmentFrontierMetrics(logNs, logIdStr string, segments map[int64]*meta.SegmentMeta) {
	var writeFrontier frontierCandidate
	var compactionFrontier frontierCandidate
	for _, segmentMeta := range segments {
		if segmentMeta == nil || segmentMeta.Metadata == nil {
			continue
		}
		md := segmentMeta.Metadata
		writeFrontier.observe(md.SegNo, md.LastEntryId)
		switch md.State {
		case proto.SegmentState_Sealed, proto.SegmentState_Truncated:
			compactionFrontier.observe(md.SegNo, md.LastEntryId)
		}
	}
	if writeFrontier.ok {
		metrics.SetWriteFrontier(logNs, logIdStr, writeFrontier.segmentID, writeFrontier.entryID)
	}
	if compactionFrontier.ok {
		metrics.SetCompactionFrontier(logNs, logIdStr, compactionFrontier.segmentID, compactionFrontier.entryID)
	}
}

func (l *logHandleImpl) GetLastRecordId(ctx context.Context) (*LogMessageId, error) {
	return nil, werr.ErrOperationNotSupported
}

func (l *logHandleImpl) GetName() string {
	return l.Name
}

func (l *logHandleImpl) GetId() int64 {
	return l.Id
}

func (l *logHandleImpl) GetMetadataProvider() meta.MetadataProvider {
	return l.Metadata
}

func (l *logHandleImpl) GetSegments(ctx context.Context) (map[int64]*meta.SegmentMeta, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "GetSegments")
	defer sp.End()
	start := time.Now()
	logIdStr := strconv.FormatInt(l.Id, 10)
	result, err := l.Metadata.GetAllSegmentMetadata(ctx, l.Name)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_segments", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_segments", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("failed to get segments", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(err))
		return nil, err
	}
	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_segments", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_segments", "success").Observe(float64(time.Since(start).Milliseconds()))
	return result, err
}

// A missing parent is conclusive. Other metadata errors can be transient.
func parentLogError(err error) error {
	if errors.Is(err, werr.ErrMetadataKeyNotExists) {
		return werr.ErrLogBeingDeleted.WithCauseErr(err)
	}
	return err
}

// activeLogMeta checks that a handle still refers to the same live log.
func (l *logHandleImpl) activeLogMeta(ctx context.Context) (*meta.LogMeta, error) {
	m, err := l.Metadata.GetLogMeta(ctx, l.Name)
	if err != nil {
		return nil, parentLogError(err)
	}
	if err := m.CheckActive(l.Id); err != nil {
		return nil, err
	}
	return m, nil
}

// OpenLogWriter opens an appropriate log writer based on fence policy configuration.
// Uses distributed lock writer when condition write is disabled, otherwise uses internal writer with condition write.
func (l *logHandleImpl) OpenLogWriter(ctx context.Context) (LogWriter, error) {
	if _, err := l.activeLogMeta(ctx); err != nil {
		return nil, err
	}
	fencePolicy := l.cfg.Woodpecker.Logstore.FencePolicy

	// Use distributed lock writer when condition write is disabled
	if l.cfg.Woodpecker.Storage.IsStorageMinio() && fencePolicy.IsConditionWriteDisabled() {
		logger.Ctx(ctx).Info("opening log writer with distributed locks (condition write disabled)",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id))
		return l.openLogWriterWithDistributedLocks(ctx)
	}

	// Use internal writer with condition write support
	logger.Ctx(ctx).Info("opening internal log writer with condition write support",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.String("fencePolicy", fencePolicy.ConditionWrite))
	return l.openInternalLogWriter(ctx)
}

// OpenLogWriter opens a log writer with distributed locks for the log.
// Used in two scenarios:
// 1. Applications without dedicated exclusive service (multi-instance deployments)
// 2. Embed mode when object storage doesn't support condition write
func (l *logHandleImpl) openLogWriterWithDistributedLocks(ctx context.Context) (LogWriter, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "OpenLogWriter")
	defer sp.End()
	start := time.Now()
	logIdStr := fmt.Sprintf("%d", l.Id)
	logger.Ctx(ctx).Info("open log writer start", zap.String("logName", l.Name), zap.Int64("logId", l.Id))

	sessionLock, acquireLockErr := l.Metadata.AcquireLogWriterLock(ctx, l.Name, l.Id)
	if acquireLockErr != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "lock_error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "lock_error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("failed to acquire log writer lock", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(acquireLockErr))
		return nil, acquireLockErr
	}

	// Fence all active segments to prevent split-brain scenarios
	err := l.prepareLogWriter(ctx)
	if err != nil {
		// Release the acquired lock before returning error
		if releaseErr := l.Metadata.ReleaseLogWriterLock(ctx, l.Name, sessionLock); releaseErr != nil {
			logger.Ctx(ctx).Warn("failed to release log writer lock after fence error",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.Id),
				zap.Error(releaseErr))
		}
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "fence_error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "fence_error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("failed to fence all active segments", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(err))
		return nil, err
	}

	// return LogWriter instance if writableSegmentHandle is created
	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "success").Observe(float64(time.Since(start).Milliseconds()))
	logger.Ctx(ctx).Info("open log writer success", zap.String("logName", l.Name), zap.Int64("logId", l.Id))
	return NewLogWriter(ctx, l, l.cfg, sessionLock), nil
}

func (l *logHandleImpl) openInternalLogWriter(ctx context.Context) (LogWriter, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "OpenInternalLogWriter")
	defer sp.End()
	start := time.Now()
	logIdStr := strconv.FormatInt(l.Id, 10)
	logger.Ctx(ctx).Info("open internal log writer start", zap.String("logName", l.Name), zap.Int64("logId", l.Id))

	// Fence all active segments to prevent split-brain scenarios
	err := l.prepareLogWriter(ctx)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "fence_error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "fence_error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("failed to fence all active segments", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(err))
		return nil, err
	}

	// return LogWriter instance if writableSegmentHandle is created
	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_writer", "success").Observe(float64(time.Since(start).Milliseconds()))
	logger.Ctx(ctx).Info("open log writer success", zap.String("logName", l.Name), zap.Int64("logId", l.Id))
	return NewInternalLogWriter(ctx, l, l.cfg), nil
}

// Lock acquisition and fencing can outlast a concurrent deletion. Revalidate
// before starting a writer and its maintenance goroutines.
func (l *logHandleImpl) prepareLogWriter(ctx context.Context) error {
	if err := l.fenceAllActiveSegments(ctx); err != nil {
		return err
	}
	_, err := l.activeLogMeta(ctx)
	return err
}

// fenceAllActiveSegments fences all active segments to prevent split-brain scenarios
func (l *logHandleImpl) fenceAllActiveSegments(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "fenceAllActiveSegments")
	defer sp.End()

	// Get all segment metadata to find active segments
	segments, err := l.GetSegments(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("failed to get segments for fencing",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id),
			zap.Error(err))
		return err
	}
	if err := l.advanceLastSegmentIdFromSegments(segments); err != nil {
		logger.Ctx(ctx).Warn("failed to advance last segment id from metadata",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id),
			zap.Error(err))
		return err
	}

	// Find all active segments
	var activeSegmentIds []int64
	for segId, segMeta := range segments {
		if segMeta.Metadata.State == proto.SegmentState_Active {
			activeSegmentIds = append(activeSegmentIds, segId)
		}
	}

	// Sort active segment IDs for consistent processing order
	sort.Slice(activeSegmentIds, func(i, j int) bool {
		return activeSegmentIds[i] < activeSegmentIds[j]
	})

	if len(activeSegmentIds) == 0 {
		logger.Ctx(ctx).Debug("no active segments exist, skipping fence operation",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id))
		return nil
	}

	logger.Ctx(ctx).Info("fencing all active segments",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.Int64s("activeSegmentIds", activeSegmentIds))

	// Use concurrent goroutines to fence segments
	type fenceResult struct {
		segmentId   int64
		lastEntryId int64
		err         error
	}

	resultChan := make(chan fenceResult, len(activeSegmentIds))
	var wg sync.WaitGroup

	// Start concurrent fence operations
	for _, segmentId := range activeSegmentIds {
		wg.Add(1)
		go func(segId int64) {
			defer wg.Done()

			result := fenceResult{segmentId: segId}

			// Get segment handle for fencing
			segmentHandle, err := l.GetExistsReadonlySegmentHandle(ctx, segId)
			if err != nil {
				logger.Ctx(ctx).Warn("failed to get segment handle for fencing",
					zap.String("logName", l.Name),
					zap.Int64("segmentId", segId),
					zap.Error(err))
				result.err = fmt.Errorf("failed to get segment handle %d: %w", segId, err)
				resultChan <- result
				return
			}

			if segmentHandle == nil {
				logger.Ctx(ctx).Debug("segment handle not found, skipping fence",
					zap.String("logName", l.Name),
					zap.Int64("segmentId", segId))
				result.err = fmt.Errorf("segment handle %d not found", segId)
				resultChan <- result
				return
			}

			// Fence the segment
			lastEntryId, err := segmentHandle.FenceAndComplete(ctx)
			if err != nil {
				logger.Ctx(ctx).Warn("failed to fence segment",
					zap.String("logName", l.Name),
					zap.Int64("segmentId", segId),
					zap.Error(err))
				result.err = fmt.Errorf("failed to fence segment %d: %w", segId, err)
				resultChan <- result
				return
			}

			logger.Ctx(ctx).Info("successfully fenced segment",
				zap.String("logName", l.Name),
				zap.Int64("segmentId", segId),
				zap.Int64("lastEntryId", lastEntryId))

			result.lastEntryId = lastEntryId
			resultChan <- result
		}(segmentId)
	}

	// Wait for all fence operations to complete
	wg.Wait()
	close(resultChan)

	// Collect results
	var fenceErrors []error
	successfullyFenced := 0

	for result := range resultChan {
		if result.err != nil {
			fenceErrors = append(fenceErrors, result.err)
		} else {
			successfullyFenced++
		}
	}

	// Note: metadata update (Active→Completed) is already handled inside FenceAndComplete,
	// so no additional UpdateSegmentMetadata call is needed here.

	// If we had errors fencing segments, return a combined error
	if len(fenceErrors) > 0 {
		logger.Ctx(ctx).Warn("encountered errors while fencing active segments",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id),
			zap.Int("totalActiveSegments", len(activeSegmentIds)),
			zap.Int("successfullyFenced", successfullyFenced),
			zap.Int("errorCount", len(fenceErrors)))

		// Return standardized error with combined error details
		combinedErr := werr.Combine(fenceErrors...)
		return werr.ErrLogHandleFenceFailed.WithCauseErr(combinedErr)
	}

	logger.Ctx(ctx).Info("successfully fenced all active segments",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.Int("totalFenced", successfullyFenced))

	return nil
}

// unreachableReplicaSource is implemented by segment handles that remember
// which replicas they failed to reach.
type unreachableReplicaSource interface {
	UnreachableReplicas() []string
}

func (l *logHandleImpl) GetOrCreateWritableSegmentHandle(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string)) (segHandle segment.SegmentHandle, retErr error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "GetOrCreateWritableSegmentHandle")
	defer sp.End()

	// Every append passes through here, and the log handle lock makes this the only
	// serialization point on that path. Time it from entry rather than from the
	// point the lock is acquired: a caller parked at the mutex behind a roll then
	// shows up as a slow cached lookup, and that wait is what a blocked append
	// actually experiences -- it is visible nowhere else today.
	//
	// The three paths cost wildly different amounts (a map lookup; an etcd write;
	// an etcd write plus a completion that is synchronous when the append queue
	// happens to be empty), so each carries its own operation label. Averaging them
	// would bury the expensive ones under the cheap path's call volume, which is
	// exactly the mistake that made rolling cost look negligible.
	start := time.Now()
	logIdStr := strconv.FormatInt(l.Id, 10)
	op := "get_or_create_writable_segment"
	defer func() {
		// Registered before `defer l.Unlock()` below, so LIFO ordering runs this
		// after the lock is released: the observation costs the critical section
		// nothing.
		status := "success"
		if retErr != nil {
			status = "error"
		}
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, op, status).Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, op, status).Observe(float64(time.Since(start).Milliseconds()))
	}()

	l.Lock()
	defer l.Unlock()

	writeableSegmentHandle, writableExists := l.SegmentHandles[l.WritableSegmentId]

	// create new segment handle if not exists
	if !writableExists {
		op = "get_or_create_writable_segment_create"
		handle, err := l.createAndCacheWritableSegmentHandle(ctx, writerInvalidationNotifier)
		if err != nil {
			if werr.ErrMetadataSegmentAlreadyExists.Is(err) {
				logger.Ctx(ctx).Warn("aborting segment creation: log has been taken over by another writer",
					zap.String("logName", l.Name),
					zap.Int64("logId", l.Id),
					zap.Int64("expectedSegmentId", l.LastSegmentId.Load()+1),
					zap.Error(err))
				return nil, l.invalidateWriterAndReturnLockLost(ctx, writerInvalidationNotifier, "segment creation conflict", err)
			}
			logger.Ctx(ctx).Warn("get or create writable segment handle failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(err))
			return nil, err
		}
		return handle, nil
	}

	// Check if the writable segment handle needs to be rolling close and create a new one
	if rollNeeded, rollReason := l.shouldRollingCloseAndCreateWritableSegmentHandle(ctx, writeableSegmentHandle); rollNeeded {
		op = "get_or_create_writable_segment_roll"
		return l.rollWritableSegmentUnsafe(ctx, writeableSegmentHandle, rollReason, logIdStr, writerInvalidationNotifier)
	}

	// return existing writable segment handle
	return writeableSegmentHandle, nil
}

// rollWritableSegmentUnsafe seals the current writable segment and creates its successor,
// returning the new handle. It is the single implementation of a roll: the append path
// reaches it through GetOrCreateWritableSegmentHandle and the auditor through
// RollWritableSegmentIfDue, so the two cannot drift apart.
//
// The caller must hold l.Lock(). Both abort paths below mean another writer has taken the
// log over, and each invalidates this writer rather than creating a segment on top of
// someone else's.
func (l *logHandleImpl) rollWritableSegmentUnsafe(ctx context.Context, writeableSegmentHandle segment.SegmentHandle, rollReason string, logIdStr string, writerInvalidationNotifier func(ctx context.Context, reason string)) (segment.SegmentHandle, error) {
	logger.Ctx(ctx).Debug("start to close segment",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.GetId()),
		zap.Int64("segmentId", writeableSegmentHandle.GetId(ctx)))
	// 1. Reject new appends on the old segment and let its completion run in
	// the background after pending appends drain. Completion failures notify
	// the writer directly; rolling does not wait for fencing or finalization.
	logger.Ctx(ctx).Debug("mark segment rolling", zap.String("logName", l.Name), zap.Int64("segmentId", writeableSegmentHandle.GetId(ctx)))
	rollErr := writeableSegmentHandle.SetRollingReady(ctx)

	// If completion hit ErrMetadataRevisionInvalid, another writer has taken over
	// the log. Do NOT create a new segment — the current writer must be invalidated
	// instead. Returning ErrLogWriterLockLost lets the caller propagate the
	// preemption signal to the application.
	if rollErr != nil && werr.ErrMetadataRevisionInvalid.Is(rollErr) {
		logger.Ctx(ctx).Warn("aborting segment rolling: log has been taken over by another writer",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.GetId()),
			zap.Int64("segmentId", writeableSegmentHandle.GetId(ctx)),
			zap.Error(rollErr))
		return nil, l.invalidateWriterAndReturnLockLost(ctx, writerInvalidationNotifier, "segment completion metadata revision invalid", rollErr)
	}

	// 2. create new segMeta(active)
	nextSegmentId := writeableSegmentHandle.GetId(ctx) + 1
	logger.Ctx(ctx).Debug("create new segment handle", zap.String("logName", l.Name), zap.Int64("segmentId", nextSegmentId))
	// Select the next segment's quorum without the replicas this segment
	// could not reach. The membership view can still list a replica that
	// just went away, and selecting it again would fail the new segment
	// the same way.
	selectCtx := ctx
	if src, ok := writeableSegmentHandle.(unreachableReplicaSource); ok {
		if unreachable := src.UnreachableReplicas(); len(unreachable) > 0 {
			logger.Ctx(ctx).Info("rolling away from unreachable replicas",
				zap.String("logName", l.Name), zap.Int64("oldSegmentId", nextSegmentId-1), zap.Strings("unreachable", unreachable))
			selectCtx = quorum.WithExcludedEndpoints(ctx, unreachable)
		}
	}
	newSegmentHandle, err := l.createAndCacheWritableSegmentHandleWithID(selectCtx, nextSegmentId, writerInvalidationNotifier)
	if err != nil {
		if werr.ErrMetadataSegmentAlreadyExists.Is(err) {
			logger.Ctx(ctx).Warn("aborting segment rolling: next segment has been claimed by another writer",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.GetId()),
				zap.Int64("oldSegmentId", writeableSegmentHandle.GetId(ctx)),
				zap.Int64("expectedSegmentId", nextSegmentId),
				zap.Error(err))
			return nil, l.invalidateWriterAndReturnLockLost(ctx, writerInvalidationNotifier, "next segment creation conflict", err)
		}
		return nil, err
	}

	// 3. return new segmentHandle
	// Counted here rather than at the decision above: a roll can still be aborted by
	// another writer taking over the log, and those must not show up as rolls.
	metrics.WpSegmentRolledTotal.WithLabelValues(l.logNs, logIdStr, rollReason).Inc()
	logger.Ctx(ctx).Info("segment rolling completed successfully",
		zap.String("logName", l.Name),
		zap.Int64("oldSegmentId", writeableSegmentHandle.GetId(ctx)),
		zap.Int64("newSegmentId", newSegmentHandle.GetId(ctx)))
	return newSegmentHandle, nil
}

// RollWritableSegmentIfDue evaluates the rolling policy against the segment currently open
// for writing and seals it when the policy says so.
//
// The append path is the only thing that evaluates the policy today, so a log that stops
// receiving writes keeps its Active segment open indefinitely -- and the node holding that
// segment's data can never report has_local_data == false, so it can never drain. Running
// the same check from the auditor closes that gap at the cost of one extra segment per idle
// period: the successor is empty, and the policy's own non-empty guard stops it rolling again.
//
// It never creates a segment. With nothing open there is nothing to roll, and a log that is
// not being written should not acquire a segment merely because something asked about it.
func (l *logHandleImpl) RollWritableSegmentIfDue(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string)) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "RollWritableSegmentIfDue")
	defer sp.End()

	// The interval is checked before taking the lock, because on almost every tick of almost
	// every log it has not elapsed and there is nothing to do. That lock is held across segment
	// creation and across a roll's completion wait, so acquiring it just to answer "not yet"
	// would put the auditor in the way of writes for no reason.
	// Read per tick rather than captured once, so a setting that becomes dynamic takes effect
	// without rebuilding anything. Configuration validation rejects a non-positive interval at
	// load (configuration.go:669), so there is nothing to guard against here.
	intervalMs := int64(l.cfg.Woodpecker.Client.SegmentRollingPolicy.MaxInterval.Seconds() * 1000)
	if !segment.IntervalElapsed(l.lastRolloverTimeMs.Load(), intervalMs) {
		return nil
	}

	l.Lock()
	defer l.Unlock()

	// Re-read under the lock: a write may have rolled the segment in the meantime, which moves
	// lastRolloverTimeMs and leaves nothing here to do.
	if !segment.IntervalElapsed(l.lastRolloverTimeMs.Load(), intervalMs) {
		return nil
	}
	writeableSegmentHandle, writableExists := l.SegmentHandles[l.WritableSegmentId]
	if !writableExists {
		return nil
	}

	// The full policy is deliberately not consulted. It exists for the write path, where size and
	// block count decide whether the append about to happen needs a new segment, and it returns on
	// its first hit -- so an oversize segment always answers "size" and its interval branch is
	// unreachable. The auditor's job is the one trigger no write can deliver: time passing on a
	// log that has stopped being written to.
	if writeableSegmentHandle.IsForceRollingReady(ctx) {
		// A roll is already under way; the segment's completion manager finishes it once the
		// queue drains, and starting another restarts what is in flight.
		return nil
	}
	if writeableSegmentHandle.GetSize(ctx) <= 0 {
		// Nothing was written into it, so there is nothing to seal. This also bounds the cost:
		// the successor of an idle roll is empty, so without this every interval would seal an
		// empty segment and open another.
		return nil
	}

	segmentAgeMs := time.Now().UnixMilli() - l.lastRolloverTimeMs.Load()
	logger.Ctx(ctx).Info("rolling a writable segment whose interval has elapsed",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.Int64("segmentId", writeableSegmentHandle.GetId(ctx)),
		// Age since the segment was created, which is what lastRolloverTimeMs records: it is set
		// from the successor's CreateTime and never moved by an append.
		zap.Int64("segmentAgeMs", segmentAgeMs),
		zap.Int64("intervalMs", intervalMs))
	_, err := l.rollWritableSegmentUnsafe(ctx, writeableSegmentHandle, segment.RollReasonInterval, strconv.FormatInt(l.Id, 10), writerInvalidationNotifier)
	return err
}

// GetRecoverableSegmentHandle get exists segmentHandle for recover, only logWriter can use this method
func (l *logHandleImpl) GetRecoverableSegmentHandle(ctx context.Context, segmentId int64) (segment.SegmentHandle, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "GetRecoverableSegmentHandle")
	defer sp.End()
	start := time.Now()
	logIdStr := fmt.Sprintf("%d", l.Id)

	s, err := l.GetExistsReadonlySegmentHandle(ctx, segmentId)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("get recoverable segment handle failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", segmentId), zap.Error(err))
		return nil, err
	}
	if s == nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "error").Observe(float64(time.Since(start).Milliseconds()))
		errMsg := fmt.Sprintf("segment not found for logName:%s segmentId:%d,it may have been deleted", l.Name, segmentId)
		getSegErr := werr.ErrSegmentNotFound.WithCauseErrMsg(errMsg)
		logger.Ctx(ctx).Warn("get exists read only segment handle failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", segmentId), zap.Error(getSegErr))
		return nil, getSegErr
	}

	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_recoverable_segment", "success").Observe(float64(time.Since(start).Milliseconds()))
	return s, nil
}

func (l *logHandleImpl) GetExistsReadonlySegmentHandle(ctx context.Context, segmentId int64) (segment.SegmentHandle, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "GetExistsReadonlySegmentHandle")
	defer sp.End()

	l.Lock()
	defer l.Unlock()

	// get from cache directly
	readableSegmentHandle, exists := l.SegmentHandles[segmentId]
	if exists {
		// Update last access time
		return readableSegmentHandle, nil
	}
	// get segment meta and create handle
	segMeta, err := l.Metadata.GetSegmentMetadata(ctx, l.Name, segmentId)
	if err != nil && werr.ErrSegmentNotFound.Is(err) {
		logger.Ctx(ctx).Warn("get exists read only segment handle failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", segmentId), zap.Error(err))
		return nil, err
	}
	if err != nil {
		logger.Ctx(ctx).Warn("get exists read only segment handle failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", segmentId), zap.Error(err))
		return nil, err
	}
	if segMeta != nil {
		handle := segment.NewSegmentHandle(ctx, l.Id, l.Name, segMeta, l.Metadata, l.ClientPool, l.cfg, false, l.objectStorageClient)
		l.SegmentHandles[segmentId] = handle
		return handle, nil
	}
	logger.Ctx(ctx).Warn("get exists read only segment handle failed, no segmentMeta found", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", segmentId))
	return nil, werr.ErrSegmentNotFound.WithCauseErrMsg("no segment meta found")
}

func (l *logHandleImpl) createAndCacheWritableSegmentHandle(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string)) (segment.SegmentHandle, error) {
	return l.createAndCacheWritableSegmentHandleWithID(ctx, l.LastSegmentId.Load()+1, writerInvalidationNotifier)
}

func (l *logHandleImpl) createAndCacheWritableSegmentHandleWithID(ctx context.Context, segmentID int64, writerInvalidationNotifier func(ctx context.Context, reason string)) (segment.SegmentHandle, error) {
	newSegMeta, err := l.createNewSegmentMetaWithID(ctx, segmentID)
	if err != nil {
		return nil, err
	}
	if err := l.advanceLastSegmentId(newSegMeta.Metadata.SegNo); err != nil {
		return nil, l.invalidateWriterAndReturnLockLost(ctx, writerInvalidationNotifier, "last segment id changed concurrently", err)
	}
	newSegHandle := segment.NewSegmentHandle(ctx, l.Id, l.Name, newSegMeta, l.Metadata, l.ClientPool, l.cfg, true, l.objectStorageClient)
	newSegHandle.SetWriterInvalidationNotifier(ctx, writerInvalidationNotifier)
	l.SegmentHandles[newSegMeta.Metadata.SegNo] = newSegHandle
	l.WritableSegmentId = newSegMeta.Metadata.SegNo
	l.lastRolloverTimeMs.Store(newSegMeta.Metadata.CreateTime)
	logger.Ctx(ctx).Info("new writable segment created", zap.String("logName", l.Name), zap.Int64("segmentId", newSegMeta.Metadata.SegNo))
	return newSegHandle, nil
}

// TODO It also depends on the number of segments that are rolling but not yet completed.
// If there are too many, it can no longer be rolled and we have to wait for a while
// shouldRollingCloseAndCreateWritableSegmentHandle also reports which limit decided the
// roll, so the caller can label the counter once the roll actually completes. The reason is
// empty when no roll is due.
func (l *logHandleImpl) shouldRollingCloseAndCreateWritableSegmentHandle(ctx context.Context, segmentHandle segment.SegmentHandle) (bool, string) {
	if segmentHandle.IsForceRollingReady(ctx) {
		// force rolling is set
		return true, segment.RollReasonForce
	}
	size := segmentHandle.GetSize(ctx)
	blocksCount := segmentHandle.GetBlocksCount(ctx)
	last := l.lastRolloverTimeMs.Load()
	return l.rollingPolicy.ShouldRollover(ctx, size, blocksCount, last)
}

func (l *logHandleImpl) createNewSegmentMetaWithID(ctx context.Context, segmentNo int64) (*meta.SegmentMeta, error) {
	quorumInfo, selectQuorumErr := l.selectQuorumFunc(ctx)
	if selectQuorumErr != nil {
		return nil, selectQuorumErr
	}
	return l.storeNewSegmentMeta(ctx, segmentNo, quorumInfo)
}

func (l *logHandleImpl) storeNewSegmentMeta(ctx context.Context, segmentNo int64, quorumInfo *proto.QuorumInfo) (*meta.SegmentMeta, error) {
	// construct new segment metadata
	newSegmentMetadata := &proto.SegmentMetadata{
		SegNo:       segmentNo,
		CreateTime:  time.Now().UnixMilli(),
		State:       proto.SegmentState_Active,
		LastEntryId: -1,
		Size:        0,
		Quorum:      quorumInfo,
	}
	segMeta := &meta.SegmentMeta{
		Metadata: newSegmentMetadata,
		Revision: 0,
	}
	// create segment metadata
	err := l.Metadata.StoreSegmentMetadata(ctx, l.Name, l.Id, segMeta)
	if err != nil {
		return nil, parentLogError(err)
	}

	return segMeta, nil
}

func (l *logHandleImpl) advanceLastSegmentIdFromSegments(segments map[int64]*meta.SegmentMeta) error {
	maxSegmentID := int64(-1)
	for _, segmentMeta := range segments {
		if segmentMeta == nil || segmentMeta.Metadata == nil {
			continue
		}
		if maxSegmentID < segmentMeta.Metadata.SegNo {
			maxSegmentID = segmentMeta.Metadata.SegNo
		}
	}
	return l.advanceLastSegmentId(maxSegmentID)
}

// advanceLastSegmentId advances the cached last segment id monotonically.
func (l *logHandleImpl) advanceLastSegmentId(segmentID int64) error {
	current := l.LastSegmentId.Load()
	if segmentID <= current {
		return nil
	}
	if !l.LastSegmentId.CompareAndSwap(current, segmentID) {
		return werr.ErrInternalError.WithCauseErrMsg(
			fmt.Sprintf("last segment id changed concurrently for logName:%s logId:%d expected:%d target:%d actual:%d",
				l.Name, l.Id, current, segmentID, l.LastSegmentId.Load()),
		)
	}
	return nil
}

func (l *logHandleImpl) invalidateWriterAndReturnLockLost(ctx context.Context, writerInvalidationNotifier func(ctx context.Context, reason string), reason string, cause error) error {
	if writerInvalidationNotifier != nil {
		writerInvalidationNotifier(ctx, reason)
	}
	return werr.ErrLogWriterLockLost.WithCauseErr(cause)
}

// TODO To be optimized, reduce meta access, maybe use a param to indicate whether to refresh lastSegmentId, most of the time, the lastSegmentId is not changed
// GetNextSegmentId get the next id according to max seq No
func (l *logHandleImpl) GetNextSegmentId(ctx context.Context) (int64, error) {
	// try get dynamic max seqNo
	existsSeg, err := l.GetSegments(ctx)
	if err != nil {
		return -1, err
	}
	maxSegNo := int64(-1)
	for _, seg := range existsSeg {
		if maxSegNo < seg.Metadata.SegNo {
			maxSegNo = seg.Metadata.SegNo
		}
	}
	return maxSegNo + 1, nil
}

func (l *logHandleImpl) OpenLogReader(ctx context.Context, from *LogMessageId, readerBaseName string) (LogReader, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "OpenLogReader")
	defer sp.End()
	start := time.Now()
	logIdStr := strconv.FormatInt(l.Id, 10)

	readerName := fmt.Sprintf("%s-r-%d", l.Name, time.Now().UnixNano())
	if len(readerBaseName) > 0 {
		readerName = fmt.Sprintf("%s-r-%s-%d", l.Name, readerBaseName, time.Now().UnixNano())
	}
	startPoint, err := l.adjustPendingReadPointIfTruncated(ctx, readerName, from)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "error").Observe(float64(time.Since(start).Milliseconds()))
		return nil, err
	}

	// Register the reader temp info first: the session it returns is owned by
	// the reader created below and lives exactly as long as that reader.
	readerTempSession, err := l.Metadata.CreateReaderTempInfo(ctx, readerName, l.Id, startPoint.SegmentId, startPoint.EntryId)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("open log reader failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", startPoint.SegmentId), zap.Int64("entryId", startPoint.EntryId), zap.String("readerName", readerName), zap.Error(err))
		return nil, werr.ErrLogReaderTempInfoError.WithCauseErr(err)
	}

	r, err := NewLogBatchReader(ctx, l, nil, startPoint, readerName, readerTempSession, l.cfg)
	if err != nil {
		// No reader owns the session; retire it instead of leaking its keepalive
		if delErr := l.Metadata.DeleteReaderTempInfo(ctx, readerTempSession); delErr != nil {
			logger.Ctx(ctx).Warn("failed to delete reader temp info after open log batch reader error",
				zap.String("logName", l.Name),
				zap.String("readerName", readerName),
				zap.Error(delErr))
		}
		logger.Ctx(ctx).Warn("open log batch reader failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", startPoint.SegmentId), zap.Int64("entryId", startPoint.EntryId), zap.String("readerName", readerName), zap.Error(err))
		return nil, err
	}

	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "open_log_reader", "success").Observe(float64(time.Since(start).Milliseconds()))
	logger.Ctx(ctx).Info("open log reader success", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", startPoint.SegmentId), zap.Int64("entryId", startPoint.EntryId), zap.String("readerName", readerName))
	return r, nil
}

// Truncate truncate log by recordId
func (l *logHandleImpl) Truncate(ctx context.Context, recordId *LogMessageId) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "Truncate")
	defer sp.End()
	start := time.Now()
	logIdStr := fmt.Sprintf("%d", l.Id)

	l.Lock()
	defer l.Unlock()

	logger.Ctx(ctx).Info("Request truncation",
		zap.String("logName", l.Name),
		zap.Int64("truncationSegmentId", recordId.SegmentId),
		zap.Int64("truncationEntryId", recordId.EntryId))

	// 1. Get current LogMeta
	logMeta, err := l.activeLogMeta(ctx)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Observe(float64(time.Since(start).Milliseconds()))
		if werr.IsSegmentNotWritableErr(err) {
			return err
		}
		return werr.ErrLogHandleTruncateFailed.WithCauseErr(err)
	}

	// 2. Check if the requested truncation point is valid
	// If we're going backward, that's fine, but we should log a warning
	if logMeta.Metadata.TruncatedSegmentId > recordId.SegmentId ||
		(logMeta.Metadata.TruncatedSegmentId == recordId.SegmentId && logMeta.Metadata.TruncatedEntryId > recordId.EntryId) {
		logger.Ctx(ctx).Warn("Truncation point is behind current truncation position",
			zap.String("logName", l.Name),
			zap.Int64("currentTruncSegId", logMeta.Metadata.TruncatedSegmentId),
			zap.Int64("currentTruncEntryId", logMeta.Metadata.TruncatedEntryId),
			zap.Int64("requestedTruncSegId", recordId.SegmentId),
			zap.Int64("requestedTruncEntryId", recordId.EntryId))
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "behind_current").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "success").Observe(float64(time.Since(start).Milliseconds()))
		return nil
	}

	// 3. Check if the requested truncation point exists
	segMeta, err := l.Metadata.GetSegmentMetadata(ctx, l.Name, recordId.SegmentId)
	if err != nil {
		if werr.ErrSegmentNotFound.Is(err) {
			logger.Ctx(ctx).Warn("Requested truncation point does not exist, skip", zap.String("logName", l.Name), zap.Int64("logId", l.Id))
			metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "segment_not_found").Inc()
			metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Observe(float64(time.Since(start).Milliseconds()))
			return nil
		}
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "segment_error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("Requested truncation failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id))
		return werr.ErrLogHandleTruncateFailed.WithCauseErr(err)
	}

	// 4. Validate entry ID is within valid range
	if (segMeta.Metadata.State == proto.SegmentState_Completed || segMeta.Metadata.State == proto.SegmentState_Sealed) &&
		(recordId.EntryId > segMeta.Metadata.LastEntryId || recordId.EntryId < 0) {
		logger.Ctx(ctx).Warn("Request truncation failed, entry ID invalid",
			zap.String("logName", l.Name),
			zap.Int64("currentTruncSegId", logMeta.Metadata.TruncatedSegmentId),
			zap.Int64("currentTruncEntryId", logMeta.Metadata.TruncatedEntryId),
			zap.Int64("requestedTruncSegId", recordId.SegmentId),
			zap.Int64("requestedTruncEntryId", recordId.EntryId))
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "invalid_entry_id").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Observe(float64(time.Since(start).Milliseconds()))
		invalidErr := werr.ErrLogHandleTruncateFailed.WithCauseErrMsg(
			fmt.Sprintf("truncation entry ID %d exceeds last entry ID %d for segment %d",
				recordId.EntryId, segMeta.Metadata.LastEntryId, recordId.SegmentId),
		)
		return invalidErr
	}

	// 5. Update LogMeta with new truncation point
	logMeta.Metadata.TruncatedSegmentId = recordId.SegmentId
	logMeta.Metadata.TruncatedEntryId = recordId.EntryId
	logMeta.Metadata.ModificationTimestamp = uint64(time.Now().Unix())

	// 6. Store the updated metadata
	err = l.Metadata.UpdateLogMeta(ctx, l.Name, logMeta)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "update_error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("Request truncation failed",
			zap.String("logName", l.Name),
			zap.Int64("currentTruncSegId", logMeta.Metadata.TruncatedSegmentId),
			zap.Int64("currentTruncEntryId", logMeta.Metadata.TruncatedEntryId),
			zap.Int64("requestedTruncSegId", recordId.SegmentId),
			zap.Int64("requestedTruncEntryId", recordId.EntryId),
			zap.Error(err))
		return werr.ErrLogHandleTruncateFailed.WithCauseErr(err)
	}

	// 7. Update logMetaCache
	logger.Ctx(ctx).Info("Request Truncation completed",
		zap.String("logName", l.Name),
		zap.Int64("truncatedSegmentId", recordId.SegmentId),
		zap.Int64("truncatedEntryId", recordId.EntryId))

	metrics.SetTruncationFrontier(l.logNs, logIdStr, recordId.SegmentId, recordId.EntryId)
	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "truncate", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "truncate", "success").Observe(float64(time.Since(start).Milliseconds()))
	return nil
}

func (l *logHandleImpl) CheckAndSetSegmentTruncatedIfNeed(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "CheckAndSetSegmentTruncatedIfNeed")
	defer sp.End()
	start := time.Now()
	logIdStr := strconv.FormatInt(l.Id, 10)

	// 1. Get current LogMeta
	logMeta, err := l.activeLogMeta(ctx)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("check segment truncated state failed", zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Error(err))
		if werr.IsSegmentNotWritableErr(err) {
			return err
		}
		return werr.ErrLogHandleTruncateFailed.WithCauseErr(err)
	}

	// 2. Check if the requested truncation point is set
	if logMeta.Metadata.TruncatedSegmentId <= 0 {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Observe(float64(time.Since(start).Milliseconds()))
		return nil
	}
	metrics.SetTruncationFrontier(l.logNs, logIdStr, logMeta.Metadata.TruncatedSegmentId, logMeta.Metadata.TruncatedEntryId)

	// 3. Mark segments as truncated in metadata
	// Get all segments that are before the truncation point
	segments, err := l.GetSegments(ctx)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "error").Observe(float64(time.Since(start).Milliseconds()))
		return werr.ErrLogHandleTruncateFailed.WithCauseErr(err)
	}

	serviceMode := l.cfg.Woodpecker.Storage.IsStorageService()
	ttlCutoffMs := retentionCutoffMs(l.cfg.Woodpecker.Logstore.RetentionPolicy.TTL)
	segmentsTruncated := 0
	var truncatedSegments []struct {
		segId    int64
		oldState proto.SegmentState
	}
	for segId, segMetadata := range segments {
		// Skip segments at or after truncation point
		if segId > logMeta.Metadata.TruncatedSegmentId {
			continue
		}

		// Skip current truncation segment (we'll keep it, but read from the entry ID)
		if segId == logMeta.Metadata.TruncatedSegmentId {
			continue
		}

		// Only a finalized segment may be truncated. Truncated is already done, and an
		// Active segment still has an in-flight completion holding the revision the
		// segment was created with: marking it here bumps that revision, so completion's
		// CAS fails with ErrMetadataRevisionInvalid, which it reads as a writer takeover
		// and answers by fencing its own LogWriter. Such a segment exists whenever a roll
		// found a non-empty append queue -- the new segment starts taking writes, and the
		// truncation frontier can reach past the old one, while its completion is still
		// running fence/complete RPCs. A later pass can reconsider it after completion
		// publishes LastEntryId and CompletionTime.
		if segMetadata.Metadata.State != proto.SegmentState_Completed &&
			segMetadata.Metadata.State != proto.SegmentState_Sealed {
			continue
		}

		// Service replicas need compaction (Completed) and compacted marks (Sealed)
		// to reclaim local WAL during retention. Once it expires, even a segment
		// that never compacted can enter the usual reader-protected GC path.
		if serviceMode && withinRetention(segMetadata.Metadata, ttlCutoffMs) {
			continue
		}

		// Capture old state before changing
		oldState := segMetadata.Metadata.State

		// Mark this segment as truncated
		segMetadata.Metadata.State = proto.SegmentState_Truncated
		err = l.Metadata.UpdateSegmentMetadata(ctx, l.Name, l.Id, segMetadata, oldState)
		if err != nil {
			logger.Ctx(ctx).Warn("Failed to update segment metadata during truncation",
				zap.String("logName", l.Name),
				zap.Int64("segmentId", segId),
				zap.Error(err))
			// Losing the parent invalidates the whole pass. Other errors are local
			// to this segment and can be retried during the next audit.
			if err = parentLogError(err); werr.IsSegmentNotWritableErr(err) {
				return err
			}
		} else {
			segmentsTruncated++
			truncatedSegments = append(truncatedSegments, struct {
				segId    int64
				oldState proto.SegmentState
			}{segId, oldState})
		}
	}
	if segmentsTruncated > 0 {
		sort.Slice(truncatedSegments, func(i, j int) bool { return truncatedSegments[i].segId < truncatedSegments[j].segId })
		segmentIds := make([]int64, 0, len(truncatedSegments))
		fromStates := make([]string, 0, len(truncatedSegments))
		for _, s := range truncatedSegments {
			segmentIds = append(segmentIds, s.segId)
			fromStates = append(fromStates, s.oldState.String())
		}
		logger.Ctx(ctx).Info("Marked segments as truncated",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id),
			zap.Int64s("segmentIds", segmentIds),
			zap.Strings("fromStates", fromStates),
			zap.Int64("truncationPointSegmentId", logMeta.Metadata.TruncatedSegmentId))
	}

	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "check_segment_truncated", "success").Observe(float64(time.Since(start).Milliseconds()))
	return nil
}

func (l *logHandleImpl) adjustPendingReadPointIfTruncated(ctx context.Context, readerName string, from *LogMessageId) (*LogMessageId, error) {
	truncatedId, err := l.GetTruncatedRecordId(ctx)
	if werr.IsSegmentNotWritableErr(err) {
		return nil, err
	}
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get truncated record ID, continuing open reader without truncation check",
			zap.String("logName", l.GetName()),
			zap.String("readerName", readerName),
			zap.Int64("pendingReadSegmentId", from.SegmentId),
			zap.Int64("pendingReadEntryId", from.EntryId),
			zap.Error(err))
	} else if truncatedId != nil {
		// Adjust read position to truncation point if reading from earliest and truncation exists
		if l.shouldMoveToTruncationPoint(from, truncatedId) {
			newPoint := &LogMessageId{
				SegmentId: from.SegmentId,
				EntryId:   from.EntryId,
			}
			// If we're trying to read from a truncated segment that's been completely truncated,
			// move to the next segment
			if newPoint.SegmentId < truncatedId.SegmentId {
				newPoint.SegmentId = truncatedId.SegmentId
				newPoint.EntryId = 0
			}

			// If we're in the truncation segment but before truncation point, move to after it
			if newPoint.SegmentId == truncatedId.SegmentId && newPoint.EntryId <= truncatedId.EntryId {
				newPoint.EntryId = truncatedId.EntryId + 1
			}

			logger.Ctx(ctx).Info("Adjusting opening reader start position to after truncation point",
				zap.String("logName", l.GetName()),
				zap.String("readerName", readerName),
				zap.Int64("originalPendingReadSegmentId", from.SegmentId),
				zap.Int64("originalPendingReadEntryId", from.EntryId),
				zap.Int64("truncatedSegmentId", truncatedId.SegmentId),
				zap.Int64("truncatedEntryId", truncatedId.EntryId),
				zap.Int64("pendingReadSegmentId", newPoint.SegmentId),
				zap.Int64("pendingReadEntryId", newPoint.EntryId))

			return newPoint, nil
		}
	}

	return from, nil
}

// shouldMoveToTruncationPoint checks if reading position should move to truncated point
// Note: Only when specifying earliest and truncated segId != -1 will the position be moved to the truncated point to start reading.
// Otherwise, it allows reading directly from the provided specific position, even if the data at that position has been marked as truncated.
func (l *logHandleImpl) shouldMoveToTruncationPoint(from *LogMessageId, truncatedId *LogMessageId) bool {
	if from.SegmentId == EarliestLogMessageID().SegmentId && from.EntryId == EarliestLogMessageID().EntryId && truncatedId.SegmentId >= 0 {
		return true
	}
	return false
}

func (l *logHandleImpl) GetTruncatedRecordId(ctx context.Context) (*LogMessageId, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "GetTruncatedRecordId")
	defer sp.End()
	start := time.Now()
	logIdStr := fmt.Sprintf("%d", l.Id)

	l.RLock()
	defer l.RUnlock()
	// fetch the latest metadata
	logMeta, err := l.activeLogMeta(ctx)
	if err != nil {
		metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_truncated_record_id", "error").Inc()
		metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_truncated_record_id", "error").Observe(float64(time.Since(start).Milliseconds()))
		if werr.IsSegmentNotWritableErr(err) {
			return nil, err
		}
		return nil, werr.ErrLogHandleGetTruncationPointFailed.WithCauseErr(err)
	}

	// Return the truncation point
	metrics.WpLogHandleOperationsTotal.WithLabelValues(l.logNs, logIdStr, "get_truncated_record_id", "success").Inc()
	metrics.WpLogHandleOperationLatency.WithLabelValues(l.logNs, logIdStr, "get_truncated_record_id", "success").Observe(float64(time.Since(start).Milliseconds()))
	return &LogMessageId{
		SegmentId: logMeta.Metadata.TruncatedSegmentId,
		EntryId:   logMeta.Metadata.TruncatedEntryId,
	}, nil
}

// GetSkipRanges returns the entry ranges an operator has declared unreadable for this log. A nil
// result is the normal case and costs one map lookup, so a reader can consult it freely.
func (l *logHandleImpl) GetSkipRanges(ctx context.Context) *proto.LogSkipRanges {
	return l.Metadata.GetLogSkipRanges(ctx, l.Id)
}

// completeAllSegmentHandlesUnsafe completes all segment handles. Must be called with lock held.
func (l *logHandleImpl) completeAllSegmentHandlesUnsafe(ctx context.Context) error {
	var lastError error
	for _, segmentHandle := range l.SegmentHandles {
		err := segmentHandle.ForceCompleteAndClose(ctx)
		if err != nil {
			logger.Ctx(ctx).Warn("ForceCompleteAndClose segment failed",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.Id),
				zap.Int64("segId", segmentHandle.GetId(ctx)),
				zap.Error(err))
			if lastError == nil {
				lastError = err
			}
		}
	}
	return lastError
}

func (l *logHandleImpl) CompleteAllActiveSegmentIfExists(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "CompleteAllActiveSegmentIfExists")
	defer sp.End()
	l.Lock()
	defer l.Unlock()
	return l.completeAllSegmentHandlesUnsafe(ctx)
}

func (l *logHandleImpl) Close(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, LogHandleScopeName, "Close")
	defer sp.End()
	// Stop background cleanup first
	l.stopBackgroundCleanup()

	// Cancel the context to signal shutdown
	l.cancel()

	l.Lock()
	defer l.Unlock()

	lastError := l.completeAllSegmentHandlesUnsafe(ctx)

	// Clear the segment handles map to prevent memory leaks
	l.SegmentHandles = make(map[int64]segment.SegmentHandle)
	l.WritableSegmentId = -1

	return lastError
}

// startBackgroundCleanup starts the background cleanup goroutine
func (l *logHandleImpl) startBackgroundCleanup() {
	logger.Ctx(l.ctx).Info("Starting background segment handle cleanup goroutine",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id))

	l.cleanupWg.Add(1)
	go l.backgroundCleanupLoop()
}

// stopBackgroundCleanup stops the background cleanup goroutine and waits for it to finish
func (l *logHandleImpl) stopBackgroundCleanup() {
	// Check if cleanup is already stopped
	select {
	case <-l.cleanupDone:
		// Already closed, just return
		logger.Ctx(l.ctx).Debug("Background segment handle cleanup already stopped",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id))
		return
	default:
		// Channel is still open, proceed with shutdown
	}

	logger.Ctx(l.ctx).Info("Stopping background segment handle cleanup goroutine",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id))

	close(l.cleanupDone)
	l.cleanupWg.Wait()

	logger.Ctx(l.ctx).Info("Background segment handle cleanup goroutine stopped",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id))
}

// backgroundCleanupLoop runs the background cleanup logic
func (l *logHandleImpl) backgroundCleanupLoop() {
	defer l.cleanupWg.Done()

	// Cleanup configuration
	const cleanupInterval = 30 * time.Second // How often to check for cleanup
	const maxIdleTime = 1 * time.Minute      // How long a segment can be idle before cleanup

	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	logger.Ctx(l.ctx).Info("Background segment handle cleanup goroutine started",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.Duration("cleanupInterval", cleanupInterval),
		zap.Duration("maxIdleTime", maxIdleTime))

	for {
		select {
		case <-l.cleanupDone:
			logger.Ctx(l.ctx).Info("Background segment handle cleanup goroutine received shutdown signal",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.Id))
			return
		case <-l.ctx.Done():
			logger.Ctx(l.ctx).Info("Background segment handle cleanup goroutine context cancelled",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.Id))
			return
		case <-ticker.C:
			l.performBackgroundCleanup(maxIdleTime)
		}
	}
}

// performBackgroundCleanup performs the actual cleanup logic
func (l *logHandleImpl) performBackgroundCleanup(maxIdleTime time.Duration) {
	l.Lock()
	defer l.Unlock()

	logger.Ctx(l.ctx).Debug("Starting background segment handle cleanup cycle",
		zap.String("logName", l.Name),
		zap.Int64("logId", l.Id),
		zap.Int("totalHandles", len(l.SegmentHandles)),
		zap.Duration("maxIdleTime", maxIdleTime))

	l.cleanupIdleSegmentHandlesUnsafe(l.ctx, maxIdleTime)
}

// cleanupIdleSegmentHandlesUnsafe removes segment handles that haven't been accessed for the specified duration
// This method should be called while holding the write lock
func (l *logHandleImpl) cleanupIdleSegmentHandlesUnsafe(ctx context.Context, maxIdleTime time.Duration) {
	now := time.Now()
	var toRemove []int64

	// Check each segment for cleanup eligibility
	for segmentId, handle := range l.SegmentHandles {
		// Always protect the current writable segment
		if segmentId == l.WritableSegmentId {
			continue
		}

		// Get last access time from segment handle
		lastAccessTimeMs := handle.GetLastAccessTime()
		lastAccessTime := time.UnixMilli(lastAccessTimeMs)

		// Check if idle time exceeds threshold
		if now.Sub(lastAccessTime) > maxIdleTime {
			toRemove = append(toRemove, segmentId)
		}
	}

	// Perform cleanup
	for _, segmentId := range toRemove {
		if handle, exists := l.SegmentHandles[segmentId]; exists {
			// Close the segment handle
			_ = handle.ForceCompleteAndClose(ctx)

			// Remove from map
			delete(l.SegmentHandles, segmentId)

			logger.Ctx(ctx).Debug("cleaned up idle segment handle",
				zap.String("logName", l.Name),
				zap.Int64("logId", l.Id),
				zap.Int64("segmentId", segmentId))
		}
	}

	if len(toRemove) > 0 {
		logger.Ctx(ctx).Info("Idle segment handle cleanup completed",
			zap.String("logName", l.Name),
			zap.Int64("logId", l.Id),
			zap.Int("cleanedCount", len(toRemove)),
			zap.Int("remainingHandles", len(l.SegmentHandles)))
	}
}

// Test only
func (l *logHandleImpl) GetCurrentWritableSegmentHandle(ctx context.Context) segment.SegmentHandle {
	l.RLock()
	defer l.RUnlock()
	return l.SegmentHandles[l.WritableSegmentId]
}
