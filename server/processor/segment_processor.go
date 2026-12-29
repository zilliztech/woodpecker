// Copyright (C) 2025 Zilliz. All rights reserved.
//
// This file is part of the Woodpecker project.
//
// Woodpecker is dual-licensed under the GNU Affero General Public License v3.0
// (AGPLv3) and the Server Side Public License v1 (SSPLv1). You may use this
// file under either license, at your option.
//
// AGPLv3 License: https://www.gnu.org/licenses/agpl-3.0.html
// SSPLv1 License: https://www.mongodb.com/licensing/server-side-public-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under these licenses is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the license texts for specific language governing permissions and
// limitations under the licenses.

package processor

import (
	"context"
	"fmt"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/channel"
	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	storageclient "github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/disk"
	"github.com/zilliztech/woodpecker/server/storage/objectstorage"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

const (
	ProcessorScopeName = "SegmentProcessor"
)

// SegmentProcessor for segment processing in server side
//
//go:generate mockery --dir=./server/processor --name=SegmentProcessor --structname=SegmentProcessor --output=mocks/mocks_server/mocks_segment --filename=mock_segment_processor.go --with-expecter=true  --outpkg=mocks_segment
type SegmentProcessor interface {
	GetLogId() int64
	GetSegmentId() int64
	AddEntry(ctx context.Context, entry *proto.LogEntry, resultCh channel.ResultChannel) (int64, error)
	// AddEntryBatch buffers a run of consecutive entries in a single call,
	// amortizing per-entry span/metrics/lock overhead. Returns the buffered id
	// per entry (same order as input).
	AddEntryBatch(ctx context.Context, entries []*proto.LogEntry, resultChs []channel.ResultChannel) ([]int64, error)
	ReadBatchEntriesAdv(ctx context.Context, fromEntryId int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error)
	Fence(ctx context.Context) (storage.FenceResult, error)
	Complete(ctx context.Context, lac int64) (int64, error)
	Compact(ctx context.Context, expectedLastEntryId int64) (*proto.SegmentMetadata, error)
	GetSegmentLastAddConfirmed(ctx context.Context) (int64, error)
	GetBlocksCount(ctx context.Context) (int64, error)
	GetLastAccessTime() int64
	Clean(ctx context.Context, flag int) error
	UpdateSegmentLastAddConfirmed(ctx context.Context, lac int64) error
	Close(ctx context.Context) error
	// InvalidateReader drops the cached segment reader (if any) so the next read
	// rebuilds it from scratch (e.g. after its local data.log has been reclaimed).
	InvalidateReader(ctx context.Context)
	// InvalidateWriter closes and drops the cached segment writer (if any), releasing its
	// open fd on the local data.log so an unlinked file's blocks are actually reclaimed.
	InvalidateWriter(ctx context.Context)

	// GetWriterSnapshot returns a snapshot of the writer state, or nil if no writer is active.
	GetWriterSnapshot() *storage.WriterSnapshot
	// GetWriterSnapshotDetailed returns a detailed snapshot, or nil if no writer is active.
	GetWriterSnapshotDetailed() *storage.WriterSnapshotDetailed
}

// SegmentProcessorOption injects one of the node-scoped schedulers a processor shares with every
// other processor on the node. They are options rather than parameters because only the logstore
// has them: every other caller, tests included, wants a processor with neither.
type SegmentProcessorOption func(*segmentProcessor)

// WithSyncScheduler shares the node's staged-writer flush pool with this processor.
func WithSyncScheduler(scheduler *stagedstorage.SyncScheduler) SegmentProcessorOption {
	return func(s *segmentProcessor) { s.syncScheduler = scheduler }
}

// WithCompactionAdmission puts this processor's compactions behind the node's admission control.
// Without it the processor compacts unbounded, which is the behaviour every caller had before.
func WithCompactionAdmission(admission *MemoryAdmission) SegmentProcessorOption {
	return func(s *segmentProcessor) { s.compactionAdmission = admission }
}

func NewSegmentProcessor(ctx context.Context, cfg *config.Configuration, userBucketName string, userRootPath string, logId int64, segId int64, storageClient storageclient.ObjectStorage, opts ...SegmentProcessorOption) SegmentProcessor {
	ctime := time.Now().UnixMilli()
	logger.Ctx(ctx).Info("new segment processor created", zap.Int64("ctime", ctime), zap.Int64("logId", logId), zap.Int64("segId", segId))
	s := &segmentProcessor{
		cfg:           cfg,
		bucketName:    userBucketName,
		rootPath:      userRootPath,
		logId:         logId,
		segId:         segId,
		storageClient: storageClient,
		createTime:    ctime,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.lastAccessTime.Store(ctime)
	return s
}

var _ SegmentProcessor = (*segmentProcessor)(nil)

type segmentProcessor struct {
	sync.RWMutex
	cfg           *config.Configuration
	bucketName    string // user bucket name
	rootPath      string // user root path
	logId         int64
	segId         int64
	storageClient storageclient.ObjectStorage
	syncScheduler *stagedstorage.SyncScheduler
	// compactionAdmission decides whether this node takes on another compaction; nil means always.
	compactionAdmission *MemoryAdmission

	createTime     int64
	lastAccessTime atomic.Int64
	compacting     atomic.Bool
	corruptionWarn logger.Cooldown

	// for segment Impl
	currentSegmentImpl   storage.Segment
	currentSegmentWriter storage.Writer
	currentSegmentReader storage.Reader
}

func (s *segmentProcessor) GetWriterSnapshot() *storage.WriterSnapshot {
	s.RLock()
	w := s.currentSegmentWriter
	s.RUnlock()
	if w == nil {
		return nil
	}
	snap := w.Snapshot()
	return &snap
}

func (s *segmentProcessor) GetWriterSnapshotDetailed() *storage.WriterSnapshotDetailed {
	s.RLock()
	w := s.currentSegmentWriter
	s.RUnlock()
	if w == nil {
		return nil
	}
	snap := w.SnapshotDetailed()
	return &snap
}

func (s *segmentProcessor) GetLogId() int64 {
	return s.logId
}

func (s *segmentProcessor) GetSegmentId() int64 {
	return s.segId
}

// Service writers can report a durable fence and any existing footer together.
type fenceResultWriter interface {
	FenceWithResult(context.Context) (storage.FenceResult, error)
}

func (s *segmentProcessor) Fence(ctx context.Context) (storage.FenceResult, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "Fenced")
	defer sp.End()
	s.updateAccessTime()
	start := time.Now()
	logger.Ctx(ctx).Info("Starting segment processor fence operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId))

	// open a writer in recover mode if necessary
	writer, err := s.getOrCreateSegmentWriter(ctx, true)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get segment writer for recovery",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Error(err))
		return storage.FenceResult{LastEntryID: -1}, err
	}

	var result storage.FenceResult
	if fw, ok := writer.(fenceResultWriter); ok {
		result, err = fw.FenceWithResult(ctx)
	} else {
		result.LastEntryID, err = writer.Fence(ctx)
	}
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to fence segment",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Error(err))
		return storage.FenceResult{LastEntryID: -1}, err
	}

	logger.Ctx(ctx).Info("Segment processor fence operation completed successfully",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int64("lastEntryID", result.LastEntryID),
		zap.Duration("duration", time.Since(start)))
	return result, nil
}

func (s *segmentProcessor) Complete(ctx context.Context, lac int64) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "Complete")
	defer sp.End()
	s.updateAccessTime()
	logger.Ctx(ctx).Debug("segment processor call complete", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Int64("lac", lac), zap.String("segmentProcessorInstance", fmt.Sprintf("%p", s)))

	writer, err := s.getSegmentWriter(ctx)
	if err != nil {
		return -1, err
	}
	return writer.Finalize(ctx, lac)
}

func (s *segmentProcessor) AddEntry(ctx context.Context, entry *proto.LogEntry, resultCh channel.ResultChannel) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "AddEntry")
	defer sp.End()
	s.updateAccessTime()
	logger.Ctx(ctx).Debug("segment processor add entry", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Int64("entryId", entry.EntryId), zap.String("ch", fmt.Sprintf("%p", resultCh)), zap.String("inst", fmt.Sprintf("%p", s)))

	writer, err := s.getOrCreateSegmentWriter(ctx, false)
	if err != nil {
		return -1, err
	}

	bufferedSeqNo, err := writer.WriteDataAsync(ctx, entry.EntryId, entry.Values, resultCh)
	if err != nil {
		logger.Ctx(ctx).Warn("failed to append to log file", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Error(err))
		return -1, err
	} else if bufferedSeqNo == -1 {
		logger.Ctx(ctx).Warn("failed to append to log file", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId))
		return -1, fmt.Errorf("failed to append to log file")
	}

	return bufferedSeqNo, nil
}

// batchWriter is implemented by writers that support a batched buffer append
// (currently the staged writer). Declared here so the processor can use the
// batched path without widening the storage.Writer interface for every impl.
type batchWriter interface {
	WriteDataBatchAsync(ctx context.Context, entryIds []int64, datas [][]byte, resultChs []channel.ResultChannel) ([]int64, error)
}

func (s *segmentProcessor) AddEntryBatch(ctx context.Context, entries []*proto.LogEntry, resultChs []channel.ResultChannel) ([]int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "AddEntryBatch")
	defer sp.End()
	s.updateAccessTime()

	writer, err := s.getOrCreateSegmentWriter(ctx, false)
	if err != nil {
		return nil, err
	}

	// Fast path: staged writer buffers the whole batch under one lock.
	if bw, ok := writer.(batchWriter); ok {
		ids := make([]int64, len(entries))
		datas := make([][]byte, len(entries))
		for i, e := range entries {
			ids[i] = e.EntryId
			datas[i] = e.Values
		}
		return bw.WriteDataBatchAsync(ctx, ids, datas, resultChs)
	}

	// Fallback: writers without a batch path (disk/object) loop per entry.
	results := make([]int64, len(entries))
	for i, e := range entries {
		id, werr := writer.WriteDataAsync(ctx, e.EntryId, e.Values, resultChs[i])
		if werr != nil {
			results[i] = id
			return results, werr
		}
		results[i] = id
	}
	return results, nil
}

func (s *segmentProcessor) ReadBatchEntriesAdv(ctx context.Context, fromEntryId int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "ReadBatchEntries")
	defer sp.End()
	s.updateAccessTime()
	reader, err := s.getOrCreateSegmentReader(ctx)
	if err != nil {
		return nil, err
	}

	// apply last read blocks state if possible
	var lastState *proto.LastReadState
	if lastReadState != nil && lastReadState.SegmentId == s.segId {
		lastState = lastReadState
	}

	readerOpt := storage.ReaderOpt{
		StartEntryID:    fromEntryId,
		EndEntryID:      0, // means no stop point, currently not use
		MaxBatchEntries: maxEntries,
	}

	// read batch entries
	batch, err := reader.ReadNextBatchAdv(ctx, readerOpt, lastState)
	if err != nil && werr.ErrFileReaderAlreadyClosed.Is(err) {
		// The cached reader was invalidated concurrently (e.g. its local data.log was
		// reclaimed after compaction). Drop it and rebuild once: the rebuild path falls
		// back to minio when the local file is gone (R1). Retry exactly once.
		logger.Ctx(ctx).Info("cached segment reader already closed, rebuilding and retrying once",
			zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Int64("fromEntryId", fromEntryId))
		// Identity-checked: only clear the cache if it still holds the instance that failed.
		// The unconditional InvalidateReader would close whatever is cached NOW — a
		// replacement reader another request already rebuilt — cascading AlreadyClosed
		// through every concurrent reader that has spent its single retry.
		s.invalidateReaderIfCurrent(ctx, reader)
		reader, err = s.getOrCreateSegmentReader(ctx)
		if err != nil {
			return nil, err
		}
		batch, err = reader.ReadNextBatchAdv(ctx, readerOpt, lastState)
	}
	if err != nil {
		// ErrEntryNotFound is the steady-state of a caught-up tail reader; stay
		// silent on it (issue #190) and only log genuine EOF/errors.
		if werr.ErrFileReaderEndOfFile.Is(err) {
			logger.Ctx(ctx).Info("failed to read entry", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Int64("fromEntryId", fromEntryId), zap.Error(err))
		} else if werr.ErrFileReaderCorrupted.Is(err) {
			// Limit this warning per replica even if many readers hit the
			// same bad segment. A healthy peer can mask it at the client.
			if s.corruptionWarn.Allow(time.Minute) {
				logger.Ctx(ctx).Warn("get batch entries failed", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId),
					zap.Int64("fromEntryId", fromEntryId), zap.Int64("maxEntries", maxEntries), zap.Error(err))
			}
		} else if !werr.ErrEntryNotFound.Is(err) {
			logger.Ctx(ctx).Warn("failed to read entry", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Int64("fromEntryId", fromEntryId), zap.Error(err))
		}
		return nil, err
	}
	return batch, nil
}

// InvalidateReader drops the cached segment reader (if any) so the next
// getOrCreateSegmentReader call rebuilds it from scratch. Used when the cached
// reader's underlying local data.log has been reclaimed and it starts returning
// ErrFileReaderAlreadyClosed, or by maintenance tasks that need to force a rebuild.
func (s *segmentProcessor) InvalidateReader(ctx context.Context) {
	s.Lock()
	r := s.currentSegmentReader
	s.currentSegmentReader = nil
	s.Unlock()
	if r != nil {
		// Close takes r's own lock, so it waits for any read already inside its locked
		// section; a read that loses the race instead observes closed under the lock and
		// returns ErrFileReaderAlreadyClosed, which the read path handles by rebuilding.
		// Close is idempotent, so this is safe even if the reader already closed itself.
		_ = r.Close(ctx)
	}
}

// InvalidateWriter closes and drops the cached segment writer (if any) so its open fd on the
// local data.log is released. The compacted-file cleanup calls this before unlinking the
// data.log: the node that ran the compaction still holds the file open O_APPEND in its cached
// writer, and an unlinked inode's blocks are not reclaimed while any fd is open — without
// this, the "prompt" reclaim would silently wait for the idle cleanup (MaxIdleTime) to close
// the writer. The segment is sealed and durably compacted by then, so the writer is inert;
// Close is idempotent and has nothing left to sync.
func (s *segmentProcessor) InvalidateWriter(ctx context.Context) {
	s.Lock()
	w := s.currentSegmentWriter
	s.currentSegmentWriter = nil
	s.Unlock()
	if w != nil {
		if err := w.Close(ctx); err != nil {
			logger.Ctx(ctx).Warn("failed to close evicted segment writer",
				zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Error(err))
		}
	}
}

// invalidateReaderIfCurrent drops the cached reader ONLY when it is still the given failed
// instance. Concurrent retriers that lost the race (the cache already holds a replacement)
// must leave the replacement alone — closing it would invalidate other requests' reads in a
// cascade. The failed instance itself is already closed (that is why the read failed), so no
// extra Close is needed here; maintenance paths keep using the unconditional
// InvalidateReader.
func (s *segmentProcessor) invalidateReaderIfCurrent(ctx context.Context, failed storage.Reader) {
	s.Lock()
	if s.currentSegmentReader != failed {
		s.Unlock()
		return
	}
	s.currentSegmentReader = nil
	s.Unlock()
	// Close is idempotent; harmless on an already-closed reader.
	_ = failed.Close(ctx)
}

func (s *segmentProcessor) GetSegmentLastAddConfirmed(ctx context.Context) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "GetSegmentLastAddConfirmed")
	defer sp.End()
	s.updateAccessTime()
	readerImpl, err := s.getOrCreateSegmentReader(ctx)
	if err != nil {
		return -1, err
	}

	lastEntryId, err := readerImpl.GetLastEntryID(ctx)
	if err != nil {
		return -1, err
	}

	return lastEntryId, nil
}

func (s *segmentProcessor) GetBlocksCount(ctx context.Context) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "GetBlocksCount")
	defer sp.End()
	s.updateAccessTime()

	// get exists file writer
	writer, err := s.getSegmentWriter(ctx)
	if err != nil {
		return -1, err
	}

	return writer.GetBlockCount(ctx), nil
}

func (s *segmentProcessor) getOrCreateSegmentImpl(ctx context.Context) (storage.Segment, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "getOrCreateSegmentImpl")
	defer sp.End()
	// First check with read lock to avoid data race
	s.RLock()
	if s.currentSegmentImpl != nil {
		s.RUnlock()
		return s.currentSegmentImpl, nil
	}
	s.RUnlock()

	// Need to initialize, acquire write lock
	s.Lock()
	defer s.Unlock()

	// Double-check after acquiring lock
	if s.currentSegmentImpl != nil {
		return s.currentSegmentImpl, nil
	}

	// use local FileSystem or local FileSystem + minio-compatible
	if s.cfg.Woodpecker.Storage.IsStorageService() {
		s.currentSegmentImpl = stagedstorage.NewStagedSegmentImpl(
			ctx,
			s.getInstanceBucket(), // bucketName
			s.getLogBaseDir(),     // rootPath
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getInstanceBucket(), s.getLogBaseDir()), // local file baseDir
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg)
		return s.currentSegmentImpl, nil
	} else if s.cfg.Woodpecker.Storage.IsStorageLocal() {
		s.currentSegmentImpl = disk.NewDiskSegmentImpl(
			ctx,
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getLogBaseDir()),
			s.logId,
			s.segId,
			s.cfg)
		logger.Ctx(ctx).Info("create segment impl for local", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", s.currentSegmentImpl)))
		return s.currentSegmentImpl, nil
	} else {
		s.currentSegmentImpl = objectstorage.NewSegmentImpl(
			ctx,
			s.getInstanceBucket(),
			s.getLogBaseDir(),
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg)
		logger.Ctx(ctx).Info("create segment impl for object", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", s.currentSegmentImpl)))
	}
	return s.currentSegmentImpl, nil
}

func (s *segmentProcessor) getOrCreateSegmentReader(ctx context.Context) (storage.Reader, error) {
	// First check with read lock to avoid data race
	s.RLock()
	if s.currentSegmentReader != nil {
		reader := s.currentSegmentReader
		s.RUnlock()
		return reader, nil
	}
	s.RUnlock()

	// Need to initialize, acquire write lock
	s.Lock()
	defer s.Unlock()

	// Double-check after acquiring lock
	if s.currentSegmentReader != nil {
		return s.currentSegmentReader, nil
	}

	// Initialize reader
	if s.cfg.Woodpecker.Storage.IsStorageService() {
		stagedReader, err := stagedstorage.NewStagedFileReaderAdv(
			ctx,
			s.getInstanceBucket(),
			s.getLogBaseDir(),
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getInstanceBucket(), s.getLogBaseDir()),
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg)
		if err != nil {
			return nil, err
		}
		logger.Ctx(ctx).Info("created segment reader", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", stagedReader)))
		s.currentSegmentReader = stagedReader
		return stagedReader, nil
	} else if s.cfg.Woodpecker.Storage.IsStorageLocal() {
		// use local FileSystem or local FileSystem + minio-compatible
		localReader, err := disk.NewLocalFileReaderAdv(
			ctx,
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getLogBaseDir()),
			s.logId,
			s.segId,
			s.cfg)
		if err != nil {
			return nil, err
		}
		logger.Ctx(ctx).Info("created segment local reader", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", localReader)))
		s.currentSegmentReader = localReader
		return localReader, nil
	} else {
		minioReader, getReaderErr := objectstorage.NewMinioFileReaderAdv(
			ctx,
			s.getInstanceBucket(),
			s.getLogBaseDir(),
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg.Woodpecker.Logstore.SegmentReadPolicy.MaxBatchSize.Int64(),
			s.cfg.Woodpecker.Logstore.SegmentReadPolicy.MaxFetchThreads)
		if getReaderErr != nil {
			return nil, getReaderErr
		}
		logger.Ctx(ctx).Info("created segment reader", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", minioReader)))
		s.currentSegmentReader = minioReader
		return minioReader, nil
	}
}

func (s *segmentProcessor) getSegmentWriter(ctx context.Context) (storage.Writer, error) {
	// First check with read lock to avoid data race
	s.RLock()
	defer s.RUnlock()
	if s.currentSegmentWriter != nil {
		writer := s.currentSegmentWriter
		return writer, nil
	}
	return nil, werr.ErrSegmentProcessorNoWriter.WithCauseErrMsg("current segment writer not exists")
}

func (s *segmentProcessor) getOrCreateSegmentWriter(ctx context.Context, recoverMode bool) (storage.Writer, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "getOrCreateSegmentWriter")
	defer sp.End()
	// First check with read lock to avoid data race
	s.RLock()
	if s.currentSegmentWriter != nil {
		writer := s.currentSegmentWriter
		s.RUnlock()
		return writer, nil
	}
	s.RUnlock()

	// Need to initialize, acquire write lock
	s.Lock()
	defer s.Unlock()

	// Double-check after acquiring lock
	if s.currentSegmentWriter != nil {
		return s.currentSegmentWriter, nil
	}

	// Initialize writer
	if s.cfg.Woodpecker.Storage.IsStorageService() {
		writerFile, getWriterErr := stagedstorage.NewStagedFileWriterWithMode(
			ctx,
			s.getInstanceBucket(), // user instance bucket
			s.getLogBaseDir(),     // user instance rootPath
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getInstanceBucket(), s.getLogBaseDir()),
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg,
			recoverMode,
			s.syncScheduler)
		if getWriterErr != nil {
			return nil, getWriterErr
		}
		s.currentSegmentWriter = writerFile
		logger.Ctx(ctx).Info("create segment writer", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", writerFile)))
		return s.currentSegmentWriter, nil
	} else if s.cfg.Woodpecker.Storage.IsStorageLocal() {
		// use local FileSystem or local FileSystem + minio-compatible
		writerFile, getWriterErr := disk.NewLocalFileWriterWithMode(
			ctx,
			path.Join(s.cfg.Woodpecker.Storage.RootPath, s.getLogBaseDir()),
			s.logId,
			s.segId,
			s.cfg,
			recoverMode)
		if getWriterErr != nil {
			return nil, getWriterErr
		}
		s.currentSegmentWriter = writerFile
		logger.Ctx(ctx).Info("create segment local writer", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", writerFile)))
		return s.currentSegmentWriter, nil
	} else {
		// use object storage
		w, getWriterErr := objectstorage.NewMinioFileWriterWithMode(
			ctx,
			s.getInstanceBucket(),
			s.getLogBaseDir(),
			s.logId,
			s.segId,
			s.storageClient,
			s.cfg,
			recoverMode)
		if getWriterErr != nil {
			return nil, getWriterErr
		}
		s.currentSegmentWriter = w
		logger.Ctx(ctx).Info("create segment writer", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.String("logBaseDir", s.getLogBaseDir()), zap.String("inst", fmt.Sprintf("%p", s.currentSegmentWriter)))
		return s.currentSegmentWriter, nil
	}
}

// get user instance bucketName
func (s *segmentProcessor) getInstanceBucket() string {
	return s.bucketName
}

// get user instance minio rootPath
func (s *segmentProcessor) getLogBaseDir() string {
	return s.rootPath
}

func (s *segmentProcessor) Compact(ctx context.Context, expectedLastEntryId int64) (*proto.SegmentMetadata, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "Compact")
	defer sp.End()
	s.updateAccessTime()

	// Atomic guard: prevent concurrent compaction on the same segment processor.
	if !s.compacting.CompareAndSwap(false, true) {
		logger.Ctx(ctx).Info("Compact already in progress, skipping",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId))
		return nil, werr.ErrSegmentProcessorAlreadyCompacting
	}
	defer s.compacting.Store(false)

	// Apply compaction timeout from config.
	timeout := time.Duration(s.cfg.Woodpecker.Logstore.SegmentCompactionPolicy.Timeout.Seconds()) * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	logger.Ctx(ctx).Info("Starting segment processor compact operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Duration("timeout", timeout))

	writer, err := s.getOrCreateSegmentWriter(ctx, true)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get segment reader for compaction",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Error(err))
		return nil, err
	}

	// Charge this compaction against the node's memory budget, using what this segment's plan
	// will actually hold rather than a fixed worst case -- a segment with a few small blocks
	// would otherwise be billed like a full one, and a node draining a backlog of small segments
	// would run a fraction of the compactions its memory could carry. The writer has to exist
	// first, since it is what knows the block layout; opening it reads the index and footer, not
	// the payload, and it stays cached for the next cycle if this attempt is refused.
	//
	// Refusing is cheap and correct: the caller walks on to the next replica, and if every replica
	// is out of budget the auditor retries next cycle with the segment still Completed. Queuing
	// instead would spend the caller's per-attempt deadline waiting.
	compactionEstimate := writer.CompactionMemoryEstimate(expectedLastEntryId)
	if !s.compactionAdmission.TryAcquire(compactionEstimate) {
		// The counter is incremented inside TryAcquire, which is the only place that knows
		// which of the two gates declined it.
		logger.Ctx(ctx).Info("node declined the compaction, it is at capacity",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Int64("estimateBytes", compactionEstimate),
			zap.Int64("reservedBytes", s.compactionAdmission.ReservedBytes()),
			zap.Int64("maxInflightBytes", s.compactionAdmission.MaxInflightBytes()))
		return nil, werr.ErrSegmentCompactionNodeBusy
	}
	defer s.compactionAdmission.Release(compactionEstimate)

	logger.Ctx(ctx).Info("Starting segment merge operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int64("compactionEstimateBytes", compactionEstimate))

	// The behind/empty-replica completeness guard lives in the writer: the staged writer refuses
	// (ErrSegmentCompactionDataBehind) when its local data is behind expectedLastEntryId, before
	// merging or uploading; minio mode is a single authoritative copy and ignores it. This keeps
	// the compaction-completeness decision next to the other footer/LAC validation.
	segmentSizeAfterCompact, mergedErr := writer.Compact(ctx, expectedLastEntryId)
	if mergedErr != nil {
		logger.Ctx(ctx).Warn("Segment merge operation failed",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Duration("duration", time.Since(start)),
			zap.Error(mergedErr))
		return nil, mergedErr
	}

	compactionDuration := time.Since(start)
	logger.Ctx(ctx).Info("Segment processor compact operation completed successfully",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Duration("totalDuration", compactionDuration),
		zap.Int64("segmentSizeAfterCompact", segmentSizeAfterCompact),
		zap.String("finalState", "Sealed"))

	return &proto.SegmentMetadata{
		State:      proto.SegmentState_Sealed,
		SealedTime: time.Now().UnixMilli(),
		Size:       segmentSizeAfterCompact,
	}, nil
}

func (s *segmentProcessor) GetLastAccessTime() int64 {
	return s.lastAccessTime.Load()
}

func (s *segmentProcessor) Clean(ctx context.Context, flag int) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "Clean")
	defer sp.End()
	s.updateAccessTime()
	start := time.Now()
	logger.Ctx(ctx).Info("Starting segment processor clean operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int("cleanupFlag", flag))

	impl, err := s.getOrCreateSegmentImpl(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get segment reader for cleanup",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Int("cleanupFlag", flag),
			zap.Error(err))
		return err
	}

	logger.Ctx(ctx).Info("Starting fragment deletion operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int("cleanupFlag", flag))

	deleteCount, err := impl.DeleteFileData(ctx, flag)
	if err != nil {
		logger.Ctx(ctx).Warn("Fragment deletion operation failed",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Int("cleanupFlag", flag),
			zap.Int("deleteCount", deleteCount),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err))
		return err
	}

	cleanupDuration := time.Since(start)
	logger.Ctx(ctx).Info("Segment processor clean operation completed successfully",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int("cleanupFlag", flag),
		zap.Duration("totalDuration", cleanupDuration))

	return nil
}

func (s *segmentProcessor) UpdateSegmentLastAddConfirmed(ctx context.Context, lac int64) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "UpdateSegmentLAC")
	defer sp.End()
	s.updateAccessTime()
	start := time.Now()
	logger.Ctx(ctx).Debug("Starting segment processor update lac operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int64("lac", lac))

	reader, err := s.getOrCreateSegmentReader(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to update segment lac for cleanup",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Int64("lac", lac),
			zap.Error(err))
		return err
	}

	logger.Ctx(ctx).Debug("Segment reader acquired for LAC update",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int64("lac", lac))

	err = reader.UpdateLastAddConfirmed(ctx, lac)
	if err != nil {
		logger.Ctx(ctx).Warn("segment update lac operation failed",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err))
		return err
	}

	cleanupDuration := time.Since(start)
	logger.Ctx(ctx).Debug("Segment processor update lac operation completed successfully",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Int64("lac", lac),
		zap.Duration("totalDuration", cleanupDuration))
	return nil
}

func (s *segmentProcessor) Close(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, ProcessorScopeName, "Close")
	defer sp.End()
	start := time.Now()
	logger.Ctx(ctx).Info("Starting segment processor close operation",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId))
	s.Lock()
	defer s.Unlock()

	var writerErr, readerErr error

	// close writer
	if s.currentSegmentWriter != nil {
		logger.Ctx(ctx).Info("Closing segment writer",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId))

		writerErr = s.currentSegmentWriter.Close(ctx)
		if writerErr != nil {
			logger.Ctx(ctx).Warn("close segment writer failed", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Error(writerErr))
		} else {
			logger.Ctx(ctx).Info("Successfully closed segment writer",
				zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segId))
		}
	} else {
		logger.Ctx(ctx).Info("No segment writer to close",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId))
	}
	s.currentSegmentWriter = nil

	// close reader
	if s.currentSegmentReader != nil {
		logger.Ctx(ctx).Info("Closing segment reader",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId))

		readerErr = s.currentSegmentReader.Close(ctx)
		if readerErr != nil {
			logger.Ctx(ctx).Warn("close segment reader failed", zap.Int64("logId", s.logId), zap.Int64("segId", s.segId), zap.Error(readerErr))
		} else {
			logger.Ctx(ctx).Info("Successfully closed segment reader",
				zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segId))
		}
	} else {
		logger.Ctx(ctx).Info("No segment reader to close",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId))
	}
	s.currentSegmentReader = nil

	// Determine the final error to return (writer error takes priority)
	closeDuration := time.Since(start)
	closeErr := writerErr
	if closeErr == nil {
		closeErr = readerErr
	}
	if closeErr != nil {
		logger.Ctx(ctx).Warn("Segment processor close operation completed with errors",
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segId),
			zap.Duration("totalDuration", closeDuration),
			zap.NamedError("writerErr", writerErr),
			zap.NamedError("readerErr", readerErr))
		return closeErr
	}

	logger.Ctx(ctx).Info("Segment processor close operation completed successfully",
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segId),
		zap.Duration("totalDuration", closeDuration))
	return nil
}

// updateAccessTime updates the last access time to current time
func (s *segmentProcessor) updateAccessTime() {
	s.lastAccessTime.Store(time.Now().UnixMilli())
}
