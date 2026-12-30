package objectstorage

import (
	"github.com/zilliztech/woodpecker/server/storage"
)

func (f *MinioFileWriter) Snapshot() storage.WriterSnapshot {
	first, last := f.firstEntryID.Load(), f.lastEntryID.Load()
	var entryCount int64
	if first >= 0 && last >= first {
		entryCount = last - first + 1
	}
	return storage.WriterSnapshot{
		LogID:      f.logId,
		SegmentID:  f.segmentId,
		Backend:    "objectstorage",
		Writable:   f.storageWritable.Load(),
		Fenced:     f.fenced.Load(),
		Finalized:  f.finalized.Load(),
		Closed:     f.closed.Load(),
		EntryCount: entryCount,
		FirstEntry: first,
		LastEntry:  last,
		BlockCount: f.lastBlockID.Load(),
	}
}

func (f *MinioFileWriter) SnapshotDetailed() storage.WriterSnapshotDetailed {
	snap := f.Snapshot()

	var bufBytes, bufEntries int64
	if buf := f.buffer.Load(); buf != nil {
		bufBytes = buf.DataSize.Load()
		bufEntries = int64(len(buf.Entries))
	}

	return storage.WriterSnapshotDetailed{
		WriterSnapshot:               snap,
		BufferBytes:                  bufBytes,
		BufferEntries:                bufEntries,
		FlushQueueDepth:              len(f.flushingTaskList),
		FlushQueueCapacity:           cap(f.flushingTaskList),
		LastSubmittedFlushingEntryID: f.lastSubmittedUploadingEntryID.Load(),
		LastSubmittedFlushingBlockID: f.lastSubmittedUploadingBlockID.Load(),
		LastModifiedMS:               f.lastModifiedTime.Load(),
	}
}
