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

package objectstorage

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/mocks/mocks_objectstorage"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/codec"
)

func footerObjectClient(t *testing.T, data []byte) *mocks_objectstorage.ObjectStorage {
	t.Helper()
	client := mocks_objectstorage.NewObjectStorage(t)
	const key = "test-base/1/0/footer.blk"
	size := int64(len(data))
	client.EXPECT().StatObject(mock.Anything, "test-bucket", key, mock.Anything, mock.Anything).
		Return(size, false, nil).Once()
	client.EXPECT().GetObject(mock.Anything, "test-bucket", key, int64(0), size, mock.Anything, mock.Anything).
		Return(&writerMockFileReader{data: data}, nil).Once()
	return client
}

func TestMinioEmptyV5Segment(t *testing.T) {
	// A complete footer.blk from the v0.1.13 layout, with no indexes or LAC.
	data, err := hex.DecodeString("670caff80424000000000000000000000000000000000000000000000000000000000000000500000046545201")
	require.NoError(t, err)
	require.Len(t, data, 45)

	t.Run("reader", func(t *testing.T) {
		ctx := t.Context()
		r, err := NewMinioFileReaderAdv(ctx, "test-bucket", "test-base", 1, 0, footerObjectClient(t, data), 4096, 1)
		require.NoError(t, err)
		defer r.Close(ctx)
		require.NotNil(t, r.GetFooter())
		assert.EqualValues(t, 5, r.GetFooter().Version)
		assert.EqualValues(t, -1, r.GetFooter().LAC)
		_, err = r.ReadNextBatchAdv(ctx, storage.ReaderOpt{StartEntryID: 0}, nil)
		require.ErrorIs(t, err, werr.ErrFileReaderEndOfFile)
	})

	t.Run("writer recovery", func(t *testing.T) {
		ctx := t.Context()
		w, err := NewMinioFileWriterWithMode(ctx, "test-bucket", "test-base", 1, 0, footerObjectClient(t, data), newTestConfig(), true)
		require.NoError(t, err)
		defer w.Close(ctx)
		state := w.Snapshot()
		assert.True(t, state.Finalized)
		assert.False(t, state.Writable)
		assert.Zero(t, w.GetBlockCount(ctx))
		assert.EqualValues(t, -1, w.GetLastEntryId(ctx))
	})
}

func TestDecodeFooterBlockRejectsShortV6(t *testing.T) {
	data := codec.EncodeRecord(&codec.FooterRecord{Version: 6, LAC: -1})
	for size := codec.RecordHeaderSize + codec.FooterRecordSizeV5; size < len(data); size++ {
		_, _, err := codec.DecodeFooterBlock(data[:size])
		require.Error(t, err, "truncated V6 footer of %d bytes", size)
	}

	// The payload declares V6 but omits the LAC. Its length field and CRC are valid.
	short, err := hex.DecodeString("840b20760424000000000000000000000000000000000000000000000000000000000000000600000046545201")
	require.NoError(t, err)
	_, _, err = codec.DecodeFooterBlock(short)
	require.Error(t, err)
}

// A segment finalized with zero blocks uploads a footer.blk that carries only
// the footer record: TotalBlocks=0, IndexLength=0. Recovery has to accept it,
// or the segment can never be fenced -- the failure that left a local-storage
// WAL unopenable in #306.
func TestMinioFileWriter_RecoverFromFooter_EmptyFinalizedSegment(t *testing.T) {
	ctx := context.Background()
	mockClient := mocks_objectstorage.NewObjectStorage(t)
	w := newTestMinioFileWriter()
	w.client = mockClient

	footerData, footer := serializeFooterAndIndexes(ctx, nil)
	require.EqualValues(t, 0, footer.TotalBlocks)
	require.EqualValues(t, 0, footer.IndexLength)
	require.Len(t, footerData, codec.RecordHeaderSize+codec.GetFooterRecordSize(footer.Version),
		"an empty finalized segment uploads the footer record and nothing else")

	footerBlockKey := "test-base/1/0/footer.blk"
	mockReader := &writerMockFileReader{data: footerData}
	mockClient.EXPECT().GetObject(mock.Anything, "test-bucket", footerBlockKey, int64(0), int64(len(footerData)), mock.Anything, mock.Anything).
		Return(mockReader, nil).Once()

	err := w.recoverFromFooter(ctx, footerBlockKey, int64(len(footerData)))
	require.NoError(t, err, "recovery of a finalized empty segment")
	assert.True(t, w.finalized.Load(), "a footer means the segment is finalized")
	assert.False(t, w.storageWritable.Load())
	assert.Empty(t, w.blockIndexes)
	assert.EqualValues(t, -1, w.lastEntryID.Load())
}

// This backend keeps its index at offset 0 of a separate footer.blk, so
// IndexOffset=0 is its normal value -- the opposite of the local-file backends,
// where it marks a corrupt footer. codec.ValidateIndexSection encodes the
// local-file rule, so object-storage footers must never be routed through it.
// If someone ever "unifies" recoverFromFooter onto the shared codec helper,
// this fails instead of every object-storage segment being declared corrupt.
func TestObjectStorageFooterIsNotValidatedAsInlineIndex(t *testing.T) {
	ctx := context.Background()

	_, empty := serializeFooterAndIndexes(ctx, nil)
	_, populated := serializeFooterAndIndexes(ctx, []*codec.IndexRecord{
		{BlockNumber: 0, StartOffset: 0, BlockSize: 100, FirstEntryID: 0, LastEntryID: 9},
	})

	for name, footer := range map[string]*codec.FooterRecord{"empty": empty, "populated": populated} {
		t.Run(name, func(t *testing.T) {
			require.EqualValues(t, 0, footer.IndexOffset,
				"index records start at offset 0 of footer.blk")
			assert.Error(t, codec.ValidateIndexSection(footer),
				"the inline-index validator rejects this backend's footers by design")
		})
	}
}

func TestDamagedFooterIndex(t *testing.T) {
	for _, version := range []uint16{5, 6} {
		t.Run(fmt.Sprintf("V%d", version), func(t *testing.T) {
			ctx := t.Context()
			first := codec.EncodeRecord(&codec.IndexRecord{BlockNumber: 0, FirstEntryID: 0, LastEntryID: 9, BlockSize: 100})
			second := codec.EncodeRecord(&codec.IndexRecord{BlockNumber: 1, FirstEntryID: 10, LastEntryID: 19, BlockSize: 100})
			second[codec.RecordHeaderSize+1] ^= 1
			footer := &codec.FooterRecord{Version: version, TotalBlocks: 2, IndexLength: uint32(len(first) + len(second)), LAC: 19}
			object := func() *mocks_objectstorage.ObjectStorage {
				data := bytes.Join([][]byte{first, second, codec.EncodeRecord(footer)}, nil)
				return footerObjectClient(t, data)
			}

			w := newTestMinioFileWriter()
			defer w.pool.Release()
			w.client = object()
			assert.ErrorIs(t, w.recoverFromStorageUnsafe(ctx), werr.ErrFileWriterCorrupted)
			assert.False(t, w.finalized.Load())
			assert.Nil(t, w.footerRecord)
			assert.Empty(t, w.blockIndexes)
			assert.EqualValues(t, -1, w.lastEntryID.Load())

			r := newTestReader(object())
			defer r.Close(ctx)
			_, err := r.ReadNextBatchAdv(ctx, storage.ReaderOpt{StartEntryID: 10}, nil)
			assert.ErrorIs(t, err, werr.ErrFileReaderCorrupted)
			assert.False(t, r.isCompleted.Load())
			assert.Empty(t, r.blocks)
			assert.Nil(t, r.footer)

			// An existing reader discovers a new compacted layout after a block goes missing.
			footer.Flags = codec.SetCompacted(0)
			r.client = object()
			old := &codec.FooterRecord{Version: version, TotalBlocks: 1}
			r.footer = old
			r.blocks = []*codec.IndexRecord{{BlockNumber: 0, LastEntryID: 19}}
			r.isCompleted.Store(true)
			err = r.handleBlockNotFoundByCompaction(ctx, 0, "StatObject")
			require.ErrorIs(t, err, werr.ErrFileReaderCorrupted)
			assert.Same(t, old, r.footer)
			assert.EqualValues(t, 19, r.blocks[0].LastEntryID)
			assert.False(t, r.isCompacted.Load())
		})
	}
}
