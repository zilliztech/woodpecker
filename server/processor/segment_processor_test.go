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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/channel"
	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/mocks/mocks_objectstorage"
	"github.com/zilliztech/woodpecker/mocks/mocks_server/mocks_storage"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/server/storage"
)

func TestNewSegmentProcessor(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 2, nil)
	assert.NotNil(t, sp)

	impl := sp.(*segmentProcessor)
	assert.Equal(t, int64(1), impl.logId)
	assert.Equal(t, int64(2), impl.segId)
	assert.Equal(t, "bucket", impl.bucketName)
	assert.Equal(t, "root", impl.rootPath)
	assert.Nil(t, impl.storageClient)
}

func TestSegmentProcessor_GetLogId(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 42, 7, nil)
	assert.Equal(t, int64(42), sp.GetLogId())
}

func TestSegmentProcessor_GetSegmentId(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 42, 7, nil)
	assert.Equal(t, int64(7), sp.GetSegmentId())
}

func TestSegmentProcessor_GetLastAccessTime(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	before := time.Now().UnixMilli()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 1, 1, nil)
	after := time.Now().UnixMilli()

	accessTime := sp.GetLastAccessTime()
	assert.GreaterOrEqual(t, accessTime, before)
	assert.LessOrEqual(t, accessTime, after)
}

func TestSegmentProcessor_UpdateAccessTime(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 1, 1, nil)
	impl := sp.(*segmentProcessor)

	oldTime := impl.GetLastAccessTime()
	time.Sleep(2 * time.Millisecond)
	impl.updateAccessTime()
	newTime := impl.GetLastAccessTime()

	assert.Greater(t, newTime, oldTime)
}

func TestSegmentProcessor_GetInstanceBucket(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "my-bucket", "r", 1, 1, nil)
	impl := sp.(*segmentProcessor)
	assert.Equal(t, "my-bucket", impl.getInstanceBucket())
}

func TestSegmentProcessor_GetLogBaseDir(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "my-root", 1, 1, nil)
	impl := sp.(*segmentProcessor)
	assert.Equal(t, "my-root", impl.getLogBaseDir())
}

func TestSegmentProcessor_Close_NilWriterReader(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 1, 1, nil)

	// Close with nil writer and reader should succeed
	err := sp.Close(context.Background())
	assert.NoError(t, err)
}

func TestSegmentProcessor_Close_Idempotent(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "b", "r", 1, 1, nil)

	// Double close should be fine
	assert.NoError(t, sp.Close(context.Background()))
	assert.NoError(t, sp.Close(context.Background()))
}

// helper to create a segmentProcessor with injected mocks
func newTestProcessor(t *testing.T) *segmentProcessor {
	cfg, _ := config.NewConfiguration()
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 2, nil)
	return sp.(*segmentProcessor)
}

// === InvalidateWriter Tests ===

func TestSegmentProcessor_InvalidateWriter_ClosesAndDrops(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Close(mock.Anything).Return(nil).Once()
	sp.currentSegmentWriter = mockWriter

	sp.InvalidateWriter(context.Background())
	assert.Nil(t, sp.currentSegmentWriter)
	// nothing cached anymore: a second call must be a no-op (the strict mock would fail
	// on a second Close)
	sp.InvalidateWriter(context.Background())
}

func TestSegmentProcessor_InvalidateWriter_CloseErrorStillDrops(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Close(mock.Anything).Return(fmt.Errorf("close failed")).Once()
	sp.currentSegmentWriter = mockWriter

	sp.InvalidateWriter(context.Background())
	assert.Nil(t, sp.currentSegmentWriter, "writer must be dropped even when Close errors")
}

// === invalidateReaderIfCurrent Tests ===

// TestSegmentProcessor_InvalidateReaderIfCurrent_StaleFailedLeavesReplacement pins the
// cascade fix: a retrier whose failed reader has ALREADY been replaced must not clear (or
// close) the replacement — otherwise concurrent retriers close each other's rebuilt readers
// in a chain and surface non-retryable AlreadyClosed errors.
func TestSegmentProcessor_InvalidateReaderIfCurrent_StaleFailedLeavesReplacement(t *testing.T) {
	sp := newTestProcessor(t)
	replacement := mocks_storage.NewReader(t) // strict: any Close call fails the test
	failed := mocks_storage.NewReader(t)
	failed.EXPECT().Close(mock.Anything).Return(nil).Maybe()
	sp.currentSegmentReader = replacement

	sp.invalidateReaderIfCurrent(context.Background(), failed)
	assert.Same(t, replacement, sp.currentSegmentReader, "the replacement reader must survive a stale invalidation")
}

func TestSegmentProcessor_InvalidateReaderIfCurrent_MatchingFailedClears(t *testing.T) {
	sp := newTestProcessor(t)
	failed := mocks_storage.NewReader(t)
	failed.EXPECT().Close(mock.Anything).Return(nil).Once()
	sp.currentSegmentReader = failed

	sp.invalidateReaderIfCurrent(context.Background(), failed)
	assert.Nil(t, sp.currentSegmentReader)
}

// === Fence Tests ===

func TestSegmentProcessor_Fence_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Fence(mock.Anything).Return(int64(42), nil)
	sp.currentSegmentWriter = mockWriter

	result, err := sp.Fence(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, int64(42), result.LastEntryID)
}

func TestSegmentProcessor_Fence_WriterFenceError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Fence(mock.Anything).Return(int64(-1), fmt.Errorf("fence failed"))
	sp.currentSegmentWriter = mockWriter

	result, err := sp.Fence(context.Background())
	assert.Error(t, err)
	assert.Equal(t, int64(-1), result.LastEntryID)
}

// === Complete Tests ===

func TestSegmentProcessor_Complete_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Finalize(mock.Anything, int64(10)).Return(int64(10), nil)
	sp.currentSegmentWriter = mockWriter

	lac, err := sp.Complete(context.Background(), 10)
	assert.NoError(t, err)
	assert.Equal(t, int64(10), lac)
}

func TestSegmentProcessor_Complete_NoWriter(t *testing.T) {
	sp := newTestProcessor(t)
	// No writer set

	lac, err := sp.Complete(context.Background(), 10)
	assert.Error(t, err)
	assert.Equal(t, int64(-1), lac)
	assert.True(t, werr.ErrSegmentProcessorNoWriter.Is(err))
}

func TestSegmentProcessor_Complete_FinalizeError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().Finalize(mock.Anything, int64(5)).Return(int64(-1), fmt.Errorf("finalize err"))
	sp.currentSegmentWriter = mockWriter

	lac, err := sp.Complete(context.Background(), 5)
	assert.Error(t, err)
	assert.Equal(t, int64(-1), lac)
}

// === AddEntry Tests ===

func TestSegmentProcessor_AddEntry_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().WriteDataAsync(mock.Anything, int64(1), []byte("data"), nil).Return(int64(100), nil)
	sp.currentSegmentWriter = mockWriter

	entry := &proto.LogEntry{EntryId: 1, Values: []byte("data")}
	seqNo, err := sp.AddEntry(context.Background(), entry, nil)
	assert.NoError(t, err)
	assert.Equal(t, int64(100), seqNo)
}

func TestSegmentProcessor_AddEntry_WriteError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().WriteDataAsync(mock.Anything, int64(1), []byte("data"), nil).Return(int64(-1), fmt.Errorf("write err"))
	sp.currentSegmentWriter = mockWriter

	entry := &proto.LogEntry{EntryId: 1, Values: []byte("data")}
	seqNo, err := sp.AddEntry(context.Background(), entry, nil)
	assert.Error(t, err)
	assert.Equal(t, int64(-1), seqNo)
}

func TestSegmentProcessor_AddEntry_ReturnsMinusOne(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().WriteDataAsync(mock.Anything, int64(1), []byte("data"), nil).Return(int64(-1), nil)
	sp.currentSegmentWriter = mockWriter

	entry := &proto.LogEntry{EntryId: 1, Values: []byte("data")}
	seqNo, err := sp.AddEntry(context.Background(), entry, nil)
	assert.Error(t, err)
	assert.Equal(t, int64(-1), seqNo)
	assert.Contains(t, err.Error(), "failed to append to log file")
}

// === ReadBatchEntriesAdv Tests ===

func TestSegmentProcessor_ReadBatchEntriesAdv_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	expectedBatch := &proto.BatchReadResult{
		Entries: []*proto.LogEntry{{EntryId: 1, Values: []byte("data")}},
	}
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).Return(expectedBatch, nil)
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.NoError(t, err)
	assert.Equal(t, expectedBatch, batch)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_WithMatchingLastReadState(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	expectedBatch := &proto.BatchReadResult{}
	// When lastReadState.SegmentId matches sp.segId (2), it should be passed through
	lastState := &proto.LastReadState{SegmentId: 2}
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.MatchedBy(func(opt storage.ReaderOpt) bool {
		return opt.StartEntryID == 5 && opt.MaxBatchEntries == 50
	}), lastState).Return(expectedBatch, nil)
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 5, 50, lastState)
	assert.NoError(t, err)
	assert.Equal(t, expectedBatch, batch)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_WithNonMatchingLastReadState(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	expectedBatch := &proto.BatchReadResult{}
	// When lastReadState.SegmentId doesn't match sp.segId (2), nil should be passed
	lastState := &proto.LastReadState{SegmentId: 999}
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, (*proto.LastReadState)(nil)).Return(expectedBatch, nil)
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, lastState)
	assert.NoError(t, err)
	assert.Equal(t, expectedBatch, batch)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_EntryNotFoundError(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).Return(nil, werr.ErrEntryNotFound)
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.Error(t, err)
	assert.Nil(t, batch)
	assert.True(t, werr.ErrEntryNotFound.Is(err))
}

func TestSegmentProcessor_ReadBatchEntriesAdv_EOFError(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).Return(nil, werr.ErrFileReaderEndOfFile)
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.Error(t, err)
	assert.Nil(t, batch)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_OtherError(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).Return(nil, fmt.Errorf("some error"))
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.Error(t, err)
	assert.Nil(t, batch)
}

// === InvalidateReader Tests ===

func TestSegmentProcessor_InvalidateReader_ClosesAndClearsCachedReader(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().Close(mock.Anything).Return(nil).Once()
	sp.currentSegmentReader = mockReader

	sp.InvalidateReader(context.Background())

	sp.RLock()
	cached := sp.currentSegmentReader
	sp.RUnlock()
	assert.Nil(t, cached, "currentSegmentReader must be nil after InvalidateReader")
}

func TestSegmentProcessor_InvalidateReader_NilReaderIsNoop(t *testing.T) {
	sp := newTestProcessor(t)
	// No reader cached; must not panic and must remain nil.
	sp.InvalidateReader(context.Background())

	sp.RLock()
	cached := sp.currentSegmentReader
	sp.RUnlock()
	assert.Nil(t, cached)
}

func TestSegmentProcessor_InvalidateReader_DoesNotHoldLockAcrossClose(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	closeCalled := make(chan struct{})
	mockReader.EXPECT().Close(mock.Anything).RunAndReturn(func(ctx context.Context) error {
		// If InvalidateReader still held s.Lock() here, this attempt to take the
		// read lock (from another goroutine, simulated inline) would deadlock.
		// We assert this indirectly: a concurrent RLock attempt must succeed
		// promptly while Close is executing.
		locked := make(chan struct{})
		go func() {
			sp.RLock()
			_ = sp.currentSegmentReader // read the guarded field so the critical section isn't empty (SA2001)
			sp.RUnlock()
			close(locked)
		}()
		select {
		case <-locked:
			// lock was available: s.Lock() was already released before Close ran.
		case <-time.After(time.Second):
			t.Error("timed out acquiring RLock while Close was executing; s.Lock() may still be held")
		}
		close(closeCalled)
		return nil
	}).Once()
	sp.currentSegmentReader = mockReader

	sp.InvalidateReader(context.Background())
	<-closeCalled
}

// === ReadBatchEntriesAdv single-retry-on-closed-reader Tests ===

// TestSegmentProcessor_ReadBatchEntriesAdv_RetriesOnceAfterReaderClosed proves the
// staged->minio handoff recovery end-to-end: the cached reader reports
// ErrFileReaderAlreadyClosed on its first read, ReadBatchEntriesAdv invalidates it,
// rebuilds a REAL reader against the on-disk segment (via the real
// getOrCreateSegmentReader path), and returns the real entries from the rebuilt
// reader -- not just mock mechanics.
func TestSegmentProcessor_ReadBatchEntriesAdv_RetriesOnceAfterReaderClosed(t *testing.T) {
	sp := newLocalStorageProcessor(t)
	ctx := context.Background()

	// Write real entries to a real on-disk segment and finalize/close the writer so
	// the rebuilt reader can open a completed file.
	const numEntries = 5
	writer, err := sp.getOrCreateSegmentWriter(ctx, false)
	require.NoError(t, err)
	for i := int64(0); i < numEntries; i++ {
		_, err = writer.WriteDataAsync(ctx, i, []byte(fmt.Sprintf("entry-%d", i)), nil)
		require.NoError(t, err)
	}
	_, err = writer.Finalize(ctx, numEntries-1)
	require.NoError(t, err)
	require.NoError(t, writer.Close(ctx))
	sp.Lock()
	sp.currentSegmentWriter = nil
	sp.Unlock()

	// Prime the cache with a mock reader whose first ReadNextBatchAdv call reports
	// the reader as already closed (simulating a stale cached reader after its
	// local data.log was reclaimed).
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).
		Return(nil, werr.ErrFileReaderAlreadyClosed).Once()
	mockReader.EXPECT().Close(mock.Anything).Return(nil).Once()
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(ctx, 0, 100, nil)
	require.NoError(t, err, "the retry must recover by rebuilding a real reader")
	require.NotNil(t, batch)
	require.Len(t, batch.Entries, numEntries)
	for i := int64(0); i < numEntries; i++ {
		assert.Equal(t, i, batch.Entries[i].EntryId)
		assert.Equal(t, []byte(fmt.Sprintf("entry-%d", i)), batch.Entries[i].Values)
	}

	// The cached reader must now be the rebuilt real reader, not the mock.
	sp.RLock()
	rebuilt := sp.currentSegmentReader
	sp.RUnlock()
	assert.NotEqual(t, mockReader, rebuilt)
	assert.NotNil(t, rebuilt)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_OnlyRetriesOnce(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	// Both the original call AND the retry after rebuild report the reader as
	// closed; ReadBatchEntriesAdv must give up after exactly one retry rather
	// than looping. Close's callback re-seeds the same mock as the "rebuilt"
	// reader (getOrCreateSegmentReader only builds a new one if the slot is nil),
	// so the retry deterministically exercises the same mock again.
	mockReader.EXPECT().ReadNextBatchAdv(mock.Anything, mock.Anything, mock.Anything).
		Return(nil, werr.ErrFileReaderAlreadyClosed).Twice()
	mockReader.EXPECT().Close(mock.Anything).RunAndReturn(func(ctx context.Context) error {
		sp.Lock()
		sp.currentSegmentReader = mockReader
		sp.Unlock()
		return nil
	}).Once()
	sp.currentSegmentReader = mockReader

	batch, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.Error(t, err)
	assert.Nil(t, batch)
	assert.True(t, werr.ErrFileReaderAlreadyClosed.Is(err))
}

// === GetSegmentLastAddConfirmed Tests ===

func TestSegmentProcessor_GetSegmentLastAddConfirmed_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().GetLastEntryID(mock.Anything).Return(int64(99), nil)
	sp.currentSegmentReader = mockReader

	lac, err := sp.GetSegmentLastAddConfirmed(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, int64(99), lac)
}

func TestSegmentProcessor_GetSegmentLastAddConfirmed_Error(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().GetLastEntryID(mock.Anything).Return(int64(-1), fmt.Errorf("read error"))
	sp.currentSegmentReader = mockReader

	lac, err := sp.GetSegmentLastAddConfirmed(context.Background())
	assert.Error(t, err)
	assert.Equal(t, int64(-1), lac)
}

// === GetBlocksCount Tests ===

func TestSegmentProcessor_GetBlocksCount_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().GetBlockCount(mock.Anything).Return(int64(5))
	sp.currentSegmentWriter = mockWriter

	count, err := sp.GetBlocksCount(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, int64(5), count)
}

func TestSegmentProcessor_GetBlocksCount_NoWriter(t *testing.T) {
	sp := newTestProcessor(t)
	// No writer set

	count, err := sp.GetBlocksCount(context.Background())
	assert.Error(t, err)
	assert.Equal(t, int64(-1), count)
	assert.True(t, werr.ErrSegmentProcessorNoWriter.Is(err))
}

// === Compact Tests ===

func TestSegmentProcessor_Compact_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).Return(int64(1024), nil)
	sp.currentSegmentWriter = mockWriter

	meta, err := sp.Compact(context.Background(), -1)
	assert.NoError(t, err)
	assert.NotNil(t, meta)
	assert.Equal(t, proto.SegmentState_Sealed, meta.State)
	assert.Equal(t, int64(1024), meta.Size)
	assert.Greater(t, meta.SealedTime, int64(0))
}

func TestSegmentProcessor_Compact_MergeError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).Return(int64(0), fmt.Errorf("compact failed"))
	sp.currentSegmentWriter = mockWriter

	meta, err := sp.Compact(context.Background(), -1)
	assert.Error(t, err)
	assert.Nil(t, meta)
}

func TestSegmentProcessor_Compact_Timeout(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	// Set a very short compaction timeout (1 second)
	cfg.Woodpecker.Logstore.SegmentCompactionPolicy.Timeout = config.NewDurationSecondsFromInt(1)
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 2, nil)
	impl := sp.(*segmentProcessor)

	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ int64) (int64, error) {
		// Block until the context is cancelled (should happen after 1s timeout)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	impl.currentSegmentWriter = mockWriter

	start := time.Now()
	meta, err := impl.Compact(context.Background(), -1)
	elapsed := time.Since(start)

	assert.Nil(t, meta)
	assert.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	// Should complete within ~1s, not hang forever
	assert.Less(t, elapsed, 3*time.Second)
}

func TestSegmentProcessor_Compact_ConcurrentRejectsSecond(t *testing.T) {
	sp := newTestProcessor(t)
	// Use a channel to hold the first Compact call so the second overlaps.
	started := make(chan struct{})
	proceed := make(chan struct{})
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ int64) (int64, error) {
		close(started) // signal that first compact is running
		<-proceed      // block until test releases
		return int64(1024), nil
	})
	sp.currentSegmentWriter = mockWriter

	// Launch first Compact in a goroutine
	errCh := make(chan error, 1)
	metaCh := make(chan *proto.SegmentMetadata, 1)
	go func() {
		meta, err := sp.Compact(context.Background(), -1)
		metaCh <- meta
		errCh <- err
	}()

	// Wait until the first Compact is inside writer.Compact
	<-started

	// Second Compact should be rejected immediately
	meta2, err2 := sp.Compact(context.Background(), -1)
	assert.Nil(t, meta2)
	assert.Error(t, err2)
	assert.True(t, werr.ErrSegmentProcessorAlreadyCompacting.Is(err2))

	// Release the first Compact
	close(proceed)
	meta1 := <-metaCh
	err1 := <-errCh
	assert.NoError(t, err1)
	assert.NotNil(t, meta1)
	assert.Equal(t, proto.SegmentState_Sealed, meta1.State)

	// After first completes, a new Compact should succeed again
	mockWriter2 := mocks_storage.NewWriter(t)
	mockWriter2.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter2.EXPECT().Compact(mock.Anything, mock.Anything).Return(int64(512), nil)
	sp.currentSegmentWriter = mockWriter2

	meta3, err3 := sp.Compact(context.Background(), -1)
	assert.NoError(t, err3)
	assert.NotNil(t, meta3)
	assert.Equal(t, int64(512), meta3.Size)
}

// TestSegmentProcessor_Compact_ForwardsExpectedLastEntryId pins that the processor passes the
// coordinator-confirmed LastEntryId straight through to the writer, which owns the behind/empty
// replica completeness check (see the StagedFileWriter Compact tests).
func TestSegmentProcessor_Compact_ForwardsExpectedLastEntryId(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, int64(7)).Return(int64(2048), nil)
	sp.currentSegmentWriter = mockWriter

	meta, err := sp.Compact(context.Background(), 7)
	assert.NoError(t, err)
	assert.NotNil(t, meta)
	assert.Equal(t, proto.SegmentState_Sealed, meta.State)
	assert.Equal(t, int64(2048), meta.Size)
}

// TestSegmentProcessor_Compact_PropagatesDataBehind confirms the writer's refuse-to-compact (a
// behind/empty replica) surfaces to the caller unchanged, so compactSegmentQuorum moves on to
// the next quorum node.
func TestSegmentProcessor_Compact_PropagatesDataBehind(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, int64(1)).Return(int64(-1), werr.ErrSegmentCompactionDataBehind)
	sp.currentSegmentWriter = mockWriter

	meta, err := sp.Compact(context.Background(), 1)
	assert.Error(t, err)
	assert.Nil(t, meta)
	assert.True(t, werr.ErrSegmentCompactionDataBehind.Is(err), "expected ErrSegmentCompactionDataBehind, got %v", err)
}

// === Clean Tests ===

func TestSegmentProcessor_Clean_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockSegment := mocks_storage.NewSegment(t)
	mockSegment.EXPECT().DeleteFileData(mock.Anything, 1).Return(3, nil)
	sp.currentSegmentImpl = mockSegment

	err := sp.Clean(context.Background(), 1)
	assert.NoError(t, err)
}

func TestSegmentProcessor_Clean_DeleteError(t *testing.T) {
	sp := newTestProcessor(t)
	mockSegment := mocks_storage.NewSegment(t)
	mockSegment.EXPECT().DeleteFileData(mock.Anything, 1).Return(0, fmt.Errorf("delete failed"))
	sp.currentSegmentImpl = mockSegment

	err := sp.Clean(context.Background(), 1)
	assert.Error(t, err)
}

// === UpdateSegmentLastAddConfirmed Tests ===

func TestSegmentProcessor_UpdateSegmentLastAddConfirmed_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().UpdateLastAddConfirmed(mock.Anything, int64(50)).Return(nil)
	sp.currentSegmentReader = mockReader

	err := sp.UpdateSegmentLastAddConfirmed(context.Background(), 50)
	assert.NoError(t, err)
}

func TestSegmentProcessor_UpdateSegmentLastAddConfirmed_Error(t *testing.T) {
	sp := newTestProcessor(t)
	mockReader := mocks_storage.NewReader(t)
	mockReader.EXPECT().UpdateLastAddConfirmed(mock.Anything, int64(50)).Return(fmt.Errorf("update failed"))
	sp.currentSegmentReader = mockReader

	err := sp.UpdateSegmentLastAddConfirmed(context.Background(), 50)
	assert.Error(t, err)
}

// === Close with mock writer/reader Tests ===

func TestSegmentProcessor_Close_WithWriterAndReader_Success(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockReader := mocks_storage.NewReader(t)
	mockWriter.EXPECT().Close(mock.Anything).Return(nil)
	mockReader.EXPECT().Close(mock.Anything).Return(nil)
	sp.currentSegmentWriter = mockWriter
	sp.currentSegmentReader = mockReader

	err := sp.Close(context.Background())
	assert.NoError(t, err)
	assert.Nil(t, sp.currentSegmentWriter)
	assert.Nil(t, sp.currentSegmentReader)
}

func TestSegmentProcessor_Close_WriterCloseError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockReader := mocks_storage.NewReader(t)
	mockWriter.EXPECT().Close(mock.Anything).Return(fmt.Errorf("writer close err"))
	mockReader.EXPECT().Close(mock.Anything).Return(nil)
	sp.currentSegmentWriter = mockWriter
	sp.currentSegmentReader = mockReader

	err := sp.Close(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "writer close err")
}

func TestSegmentProcessor_Close_ReaderCloseError(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	mockReader := mocks_storage.NewReader(t)
	mockWriter.EXPECT().Close(mock.Anything).Return(nil)
	mockReader.EXPECT().Close(mock.Anything).Return(fmt.Errorf("reader close err"))
	sp.currentSegmentWriter = mockWriter
	sp.currentSegmentReader = mockReader

	// Writer succeeded but reader failed, Close now returns reader error
	err := sp.Close(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "reader close err")
}

// === getSegmentWriter Tests ===

func TestSegmentProcessor_GetSegmentWriter_NoWriter(t *testing.T) {
	sp := newTestProcessor(t)

	_, err := sp.getSegmentWriter(context.Background())
	assert.Error(t, err)
	assert.True(t, werr.ErrSegmentProcessorNoWriter.Is(err))
}

func TestSegmentProcessor_GetSegmentWriter_WithWriter(t *testing.T) {
	sp := newTestProcessor(t)
	mockWriter := mocks_storage.NewWriter(t)
	sp.currentSegmentWriter = mockWriter

	w, err := sp.getSegmentWriter(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, mockWriter, w)
}

// === Tests using local storage mode to cover getOrCreate* creation branches ===

func newLocalStorageProcessor(t *testing.T) *segmentProcessor {
	cfg, _ := config.NewConfiguration()
	cfg.Woodpecker.Storage.Type = "local"
	cfg.Woodpecker.Storage.RootPath = t.TempDir()
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 0, nil)
	return sp.(*segmentProcessor)
}

func TestSegmentProcessor_GetOrCreateSegmentImpl_Local(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	impl, err := sp.getOrCreateSegmentImpl(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, impl)

	// Second call should return cached impl (double-check path)
	impl2, err := sp.getOrCreateSegmentImpl(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, impl, impl2)
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Local(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.NoError(t, err)
	assert.NotNil(t, writer)

	// Second call should return cached writer (double-check path)
	writer2, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.NoError(t, err)
	assert.Equal(t, writer, writer2)
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Local_RecoverMode(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), true)
	assert.NoError(t, err)
	assert.NotNil(t, writer)
}

func TestSegmentProcessor_GetOrCreateSegmentReader_Local_NoFile(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// No data file exists yet, should return error
	reader, err := sp.getOrCreateSegmentReader(context.Background())
	assert.Error(t, err)
	assert.Nil(t, reader)
}

func TestSegmentProcessor_Fence_WithLocalStorage(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// Writer is created on-the-fly via getOrCreateSegmentWriter
	result, err := sp.Fence(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), result.LastEntryID) // no data written, LAC is -1
}

func TestSegmentProcessor_Compact_WithLocalStorage(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// Local storage does not support compact, should return error
	meta, err := sp.Compact(context.Background(), -1)
	assert.Error(t, err)
	assert.Nil(t, meta)
	assert.Contains(t, err.Error(), "not need to compact local file currently")
}

func TestSegmentProcessor_Clean_WithLocalStorage(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// Clean creates segment impl if needed, then deletes
	err := sp.Clean(context.Background(), 0)
	assert.NoError(t, err)
}

func TestSegmentProcessor_GetBlocksCount_WithLocalStorage(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// Create writer first
	_, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.NoError(t, err)

	count, err := sp.GetBlocksCount(context.Background())
	assert.NoError(t, err)
	// local writer may return -1 for block count (not applicable for local storage)
	assert.Equal(t, int64(-1), count)
}

func TestSegmentProcessor_AddEntry_WithLocalStorage(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	entry := &proto.LogEntry{EntryId: 0, Values: []byte("hello")}
	seqNo, err := sp.AddEntry(context.Background(), entry, nil)
	assert.NoError(t, err)
	assert.GreaterOrEqual(t, seqNo, int64(0))
}

func TestSegmentProcessor_GetOrCreateSegmentImpl_Service(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	cfg.Woodpecker.Storage.Type = "service"
	cfg.Woodpecker.Storage.RootPath = t.TempDir()
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 0, nil)
	impl := sp.(*segmentProcessor)

	segImpl, err := impl.getOrCreateSegmentImpl(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, segImpl)
}

func TestSegmentProcessor_GetOrCreateSegmentImpl_Minio(t *testing.T) {
	cfg, _ := config.NewConfiguration()
	// default type is minio (empty or "minio" or "default")
	cfg.Woodpecker.Storage.Type = "minio"
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 0, nil)
	impl := sp.(*segmentProcessor)

	segImpl, err := impl.getOrCreateSegmentImpl(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, segImpl)

	// Second call returns cached
	segImpl2, err := impl.getOrCreateSegmentImpl(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, segImpl, segImpl2)
}

func newServiceStorageProcessor(t *testing.T) *segmentProcessor {
	cfg, _ := config.NewConfiguration()
	cfg.Woodpecker.Storage.Type = "service"
	cfg.Woodpecker.Storage.RootPath = t.TempDir()
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 0, nil)
	return sp.(*segmentProcessor)
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Service(t *testing.T) {
	sp := newServiceStorageProcessor(t)

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.NoError(t, err)
	assert.NotNil(t, writer)

	// Close the writer to clean up goroutines
	writer.Close(context.Background())
}

func TestSegmentProcessor_GetOrCreateSegmentReader_Service_NoFile(t *testing.T) {
	sp := newServiceStorageProcessor(t)

	// No data file exists, should return error
	reader, err := sp.getOrCreateSegmentReader(context.Background())
	assert.Error(t, err)
	assert.Nil(t, reader)
}

// === Tests for MinIO storage mode to cover the object storage reader/writer branches ===

func newMinioStorageProcessor(t *testing.T) (*segmentProcessor, *mocks_objectstorage.ObjectStorage) {
	cfg, _ := config.NewConfiguration()
	cfg.Woodpecker.Storage.Type = "minio"
	mockObjStorage := mocks_objectstorage.NewObjectStorage(t)
	sp := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 0, mockObjStorage)
	return sp.(*segmentProcessor), mockObjStorage
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Minio(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)

	// Non-recovery mode: writer tries to create a segment lock via PutObjectIfNoneMatch
	mockStorage.EXPECT().PutObjectIfNoneMatch(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(fmt.Errorf("lock creation failed")).Maybe()
	// May also call StatObject for footer check
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("not found")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(true).Maybe()

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.Error(t, err)
	assert.Nil(t, writer)
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Minio_RecoverMode(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)

	// Recovery mode: first StatObject for footer, then IsObjectNotExistsError,
	// then recoverFromFullListing with WalkWithObjects
	// With no footer and empty walk, recovery succeeds (nothing to recover)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("not found")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(true).Maybe()
	mockStorage.EXPECT().WalkWithObjects(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).Maybe()

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), true)
	assert.NoError(t, err)
	assert.NotNil(t, writer)
	// Clean up
	writer.Close(context.Background())
}

func TestSegmentProcessor_GetOrCreateSegmentWriter_Minio_RecoverMode_GetObjectError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)

	// Recovery mode: StatObject returns error but not "not exists" -> goes to recoverFromFooter
	// recoverFromFooter calls GetObject which fails
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("network error")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()
	mockStorage.EXPECT().GetObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, fmt.Errorf("get object failed")).Maybe()

	writer, err := sp.getOrCreateSegmentWriter(context.Background(), true)
	assert.Error(t, err)
	assert.Nil(t, writer)
}

func TestSegmentProcessor_GetOrCreateSegmentReader_Minio(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)

	// Reader tries to read footer via StatObject; if it fails, IsObjectNotExistsError is checked
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("stat failed")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()

	reader, err := sp.getOrCreateSegmentReader(context.Background())
	assert.Error(t, err)
	assert.Nil(t, reader)
}

func TestSegmentProcessor_GetOrCreateSegmentReader_Minio_NoFooter(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)

	// StatObject returns not-found error, IsObjectNotExistsError returns true (no footer yet)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("not found")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(true).Maybe()
	mockStorage.EXPECT().WalkWithObjects(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).Maybe()
	mockStorage.EXPECT().GetObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, fmt.Errorf("not found")).Maybe()

	reader, err := sp.getOrCreateSegmentReader(context.Background())
	// May succeed (no data, no footer) or fail
	if err != nil {
		assert.Nil(t, reader)
	} else {
		assert.NotNil(t, reader)
		reader.Close(context.Background())
	}
}

func TestSegmentProcessor_Fence_GetOrCreateWriterError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("storage unavailable")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()
	mockStorage.EXPECT().GetObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, fmt.Errorf("get object failed")).Maybe()

	result, err := sp.Fence(context.Background())
	assert.Error(t, err)
	assert.Equal(t, int64(-1), result.LastEntryID)
}

func TestSegmentProcessor_Compact_GetOrCreateWriterError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("storage unavailable")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()
	mockStorage.EXPECT().GetObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, fmt.Errorf("get object failed")).Maybe()

	meta, err := sp.Compact(context.Background(), -1)
	assert.Error(t, err)
	assert.Nil(t, meta)
}

func TestSegmentProcessor_Clean_GetOrCreateImplError(t *testing.T) {
	sp := newTestProcessor(t)
	mockSegment := mocks_storage.NewSegment(t)
	mockSegment.EXPECT().DeleteFileData(mock.Anything, 2).Return(1, fmt.Errorf("partial delete error"))
	sp.currentSegmentImpl = mockSegment

	err := sp.Clean(context.Background(), 2)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "partial delete error")
}

func TestSegmentProcessor_UpdateSegmentLastAddConfirmed_GetReaderError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("stat failed")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()

	err := sp.UpdateSegmentLastAddConfirmed(context.Background(), 10)
	assert.Error(t, err)
}

func TestSegmentProcessor_GetSegmentLastAddConfirmed_GetReaderError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("stat failed")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()

	_, err := sp.GetSegmentLastAddConfirmed(context.Background())
	assert.Error(t, err)
}

func TestSegmentProcessor_ReadBatchEntriesAdv_GetReaderError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("stat failed")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(false).Maybe()

	_, err := sp.ReadBatchEntriesAdv(context.Background(), 0, 100, nil)
	assert.Error(t, err)
}

func TestSegmentProcessor_AddEntry_GetWriterError(t *testing.T) {
	sp, mockStorage := newMinioStorageProcessor(t)
	mockStorage.EXPECT().PutObjectIfNoneMatch(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(fmt.Errorf("lock creation failed")).Maybe()
	mockStorage.EXPECT().StatObject(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(int64(0), false, fmt.Errorf("not found")).Maybe()
	mockStorage.EXPECT().IsObjectNotExistsError(mock.Anything).Return(true).Maybe()

	entry := &proto.LogEntry{EntryId: 0, Values: []byte("data")}
	_, err := sp.AddEntry(context.Background(), entry, nil)
	assert.Error(t, err)
}

func TestSegmentProcessor_Close_WithLocalWriterAndReader(t *testing.T) {
	sp := newLocalStorageProcessor(t)

	// Create writer
	_, err := sp.getOrCreateSegmentWriter(context.Background(), false)
	assert.NoError(t, err)
	assert.NotNil(t, sp.currentSegmentWriter)

	err = sp.Close(context.Background())
	assert.NoError(t, err)
	assert.Nil(t, sp.currentSegmentWriter)
	assert.Nil(t, sp.currentSegmentReader)
}

// TestSegmentProcessor_Compact_HonoursTheCallerDeadline pins how the two compaction bounds
// combine. The client sends its own deadline with the request and the node applies its ceiling
// (segmentCompactionPolicy.timeout) on top, so the shorter of the two is what the compaction
// actually gets.
//
// They are separate for a reason: one logstore serves many bucket/rootPath tenants from a single
// configuration, so the node's ceiling is a property of the node and cannot express what any one
// tenant wants. The tenant's half has to arrive over the wire, which is exactly what this checks.
func TestSegmentProcessor_Compact_HonoursTheCallerDeadline(t *testing.T) {
	nodeCeiling := time.Duration(0)

	t.Run("a shorter caller deadline wins over the node ceiling", func(t *testing.T) {
		sp := newTestProcessor(t)
		nodeCeiling = time.Duration(sp.cfg.Woodpecker.Logstore.SegmentCompactionPolicy.Timeout.Seconds()) * time.Second
		require.Positive(t, nodeCeiling)

		var seen time.Duration
		mockWriter := mocks_storage.NewWriter(t)
		mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
		mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ int64) (int64, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "the compaction must run under a deadline")
			seen = time.Until(deadline)
			return int64(1024), nil
		})
		sp.currentSegmentWriter = mockWriter

		callerCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := sp.Compact(callerCtx, -1)
		require.NoError(t, err)

		assert.Less(t, seen, 3*time.Second, "the caller's 2s deadline must reach the compaction")
		assert.Less(t, seen, nodeCeiling, "the node ceiling must not override a shorter caller deadline")
	})

	t.Run("without a caller deadline the node ceiling applies", func(t *testing.T) {
		sp := newTestProcessor(t)

		var seen time.Duration
		mockWriter := mocks_storage.NewWriter(t)
		mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
		mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ int64) (int64, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "the node bounds its own work even when the caller does not")
			seen = time.Until(deadline)
			return int64(1024), nil
		})
		sp.currentSegmentWriter = mockWriter

		// context.Background() carries no deadline, exactly as the auditor's context does not.
		_, err := sp.Compact(context.Background(), -1)
		require.NoError(t, err)

		assert.InDelta(t, nodeCeiling.Seconds(), seen.Seconds(), 5,
			"the node ceiling is what bounds an otherwise unbounded caller")
	})
}

// TestSegmentProcessor_Compact_RefusedWhenNodeOutOfBudget covers the node-wide bound: the work
// runs here, the auditor's bounds are per log, and a node serves many logs, so admission has to be
// decided on this side. A refusal is not a failure -- the client tries the next replica, and the
// auditor retries next cycle -- so it must leave the processor exactly as it found it.
func TestSegmentProcessor_Compact_RefusedWhenNodeOutOfBudget(t *testing.T) {
	const estimate = int64(4 << 20)
	sp := newTestProcessor(t)

	// A budget with room for one compaction of this size, already spent by another segment.
	admission := noPressureGate(estimate)
	sp.compactionAdmission = admission
	require.True(t, admission.TryAcquire(estimate))

	mockWriter := mocks_storage.NewWriter(t)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(estimate)
	sp.currentSegmentWriter = mockWriter

	meta, err := sp.Compact(context.Background(), -1)
	assert.Nil(t, meta)
	require.Error(t, err)
	assert.True(t, werr.ErrSegmentCompactionNodeBusy.Is(err))

	meta, err = sp.Compact(context.Background(), -1)
	assert.Nil(t, meta)
	assert.True(t, werr.ErrSegmentCompactionNodeBusy.Is(err),
		"a refusal must not leave the per-segment guard held, which would report AlreadyCompacting forever")

	// Once the node frees budget the same processor compacts normally.
	admission.Release(estimate)
	mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(int64(0)).Maybe()
	mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).Return(int64(1024), nil)
	meta, err = sp.Compact(context.Background(), -1)
	require.NoError(t, err)
	assert.Equal(t, int64(1024), meta.Size)
	assert.Zero(t, admission.ReservedBytes(), "a completed compaction returns its charge")
}

// TestSegmentProcessor_Compact_SmallSegmentChargesLess is the reason the estimate comes from the
// writer's plan rather than from a fixed worst case. A segment holding a few hundred KB must not
// be billed like a full one: a node draining a backlog of small segments would otherwise run a
// fraction of the compactions its memory could actually carry.
func TestSegmentProcessor_Compact_SmallSegmentChargesLess(t *testing.T) {
	const budget = int64(4 << 20)
	const tiny = int64(200 << 10)

	admission := noPressureGate(budget)
	inFlight := make([]int64, 0, 3)

	for range 3 {
		sp := newTestProcessor(t)
		sp.compactionAdmission = admission
		mockWriter := mocks_storage.NewWriter(t)
		mockWriter.EXPECT().CompactionMemoryEstimate(mock.Anything).Return(tiny)
		mockWriter.EXPECT().Compact(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, int64) (int64, error) {
			inFlight = append(inFlight, admission.ReservedBytes())
			return int64(1024), nil
		})
		sp.currentSegmentWriter = mockWriter

		_, err := sp.Compact(context.Background(), -1)
		require.NoError(t, err)
	}

	require.Len(t, inFlight, 3)
	for _, charged := range inFlight {
		assert.Equal(t, tiny, charged, "each small segment is charged what its own plan holds")
	}
	bySize, byMem := admission.Rejected()
	assert.Zero(t, bySize, "a ceiling this size fits many segments this small")
	assert.Zero(t, byMem)
}

// TestNewSegmentProcessor_AdmissionOption pins the wiring: a processor built without the options
// is unbounded, which is what every caller other than the logstore wants.
func TestNewSegmentProcessor_AdmissionOption(t *testing.T) {
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)

	bare := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 2, nil).(*segmentProcessor)
	assert.Nil(t, bare.compactionAdmission)
	assert.Nil(t, bare.syncScheduler)
	assert.True(t, bare.compactionAdmission.TryAcquire(1<<30), "no scheduler means no bound")

	admission := noPressureGate(1 << 20)
	wired := NewSegmentProcessor(context.Background(), cfg, "bucket", "root", 1, 2, nil,
		WithCompactionAdmission(admission)).(*segmentProcessor)
	assert.Same(t, admission, wired.compactionAdmission)
}

func TestSegmentProcessorAppendAndReopenBelowExecuteOnlyParent(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("execute-only directory permissions require an unprivileged user")
	}
	parent := t.TempDir()
	root := filepath.Join(parent, "volume")
	require.NoError(t, os.Mkdir(root, 0o700))
	require.NoError(t, os.Chmod(parent, 0o111))
	t.Cleanup(func() { require.NoError(t, os.Chmod(parent, 0o700)) })
	_, err := os.ReadDir(parent)
	require.ErrorIs(t, err, os.ErrPermission)

	for _, mode := range []string{"local", "service"} {
		t.Run(mode, func(t *testing.T) {
			cfg, err := config.NewConfiguration()
			require.NoError(t, err)
			cfg.Woodpecker.Storage.Type = mode
			cfg.Woodpecker.Storage.RootPath = root
			ctx := t.Context()
			open := func() SegmentProcessor {
				return NewSegmentProcessor(ctx, cfg, "bucket", "instance/wp", 7, 2, nil)
			}

			writer := open()
			ack := channel.NewLocalResultChannel("append")
			entry := &proto.LogEntry{EntryId: 0, Values: []byte("durable")}
			_, err = writer.AddEntry(ctx, entry, ack)
			require.NoError(t, err)
			wait, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			result, err := ack.ReadResult(wait)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.Equal(t, entry.EntryId, result.SyncedId)
			_, err = writer.Complete(ctx, entry.EntryId)
			require.NoError(t, err)
			require.NoError(t, writer.Close(ctx))

			reader := open()
			t.Cleanup(func() { require.NoError(t, reader.Close(context.Background())) })
			batch, err := reader.ReadBatchEntriesAdv(ctx, 0, 1, nil)
			require.NoError(t, err)
			require.Len(t, batch.Entries, 1)
			require.Equal(t, entry.EntryId, batch.Entries[0].EntryId)
			require.Equal(t, entry.Values, batch.Entries[0].Values)
		})
	}
}
