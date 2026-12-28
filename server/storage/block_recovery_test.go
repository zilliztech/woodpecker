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

package storage_test

import (
	"bytes"
	"context"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/codec"
	"github.com/zilliztech/woodpecker/server/storage/disk"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

func recoveryBlock(number int32, first int64, payloads ...[]byte) []byte {
	var data []byte
	for _, p := range payloads {
		data = append(data, codec.EncodeRecord(&codec.DataRecord{Payload: p})...)
	}
	header := codec.EncodeRecord(&codec.BlockHeaderRecord{
		BlockNumber: number, FirstEntryID: first, LastEntryID: first + int64(len(payloads)) - 1,
		BlockLength: uint32(len(data)), BlockCrc: crc32.ChecksumIEEE(data),
	})
	return append(header, data...)
}

func newRecoveryReader(t *testing.T, backend, dir string, cfg *config.Configuration) storage.Reader {
	t.Helper()
	var r storage.Reader
	var err error
	if backend == "local" {
		r, err = disk.NewLocalFileReaderAdv(t.Context(), dir, 1, 0, cfg)
	} else {
		r, err = stagedstorage.NewStagedFileReaderAdv(t.Context(), "bucket", "root", dir, 1, 0, nil, cfg)
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	return r
}

func requireReaderTail(t *testing.T, r storage.Reader, last int64) {
	t.Helper()
	got, err := r.GetLastEntryID(t.Context())
	if last == -1 {
		require.ErrorIs(t, err, werr.ErrFileReaderNoBlockFound)
	} else {
		require.NoError(t, err)
	}
	require.Equal(t, last, got)
}

func TestRecoveryFinalizesOnlyCompleteBlocks(t *testing.T) {
	// A short read of the torn block must stay short even after the index
	// and footer are appended. A resumed read would otherwise mask stale bytes.
	values := [][]byte{[]byte("first"), []byte("one"), []byte("two"), bytes.Repeat([]byte("x"), 512)}
	header := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
	prefix := append(bytes.Clone(header), recoveryBlock(0, 0, values[0])...)
	full := append(bytes.Clone(prefix), recoveryBlock(1, 1, values[1:]...)...)
	const blockHeaderSize = codec.RecordHeaderSize + codec.BlockHeaderRecordSize
	tailStart := len(prefix) + blockHeaderSize
	middle := tailStart + codec.RecordHeaderSize + len(values[1])
	badCRC := bytes.Clone(full)
	badCRC[middle] ^= 1

	for backend, newWriter := range fenceBackends {
		for _, tc := range []struct {
			name   string
			raw    []byte
			blocks int
			last   int64
		}{
			{"first block header only", prefix[:len(header)+blockHeaderSize], 0, -1},
			{"tail header only", full[:tailStart], 1, 0},
			{"partial payload", full[:middle+codec.RecordHeaderSize+1], 1, 0},
			{"middle record CRC", badCRC, 1, 0},
			{"complete", full, 2, 3},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				cfg, err := config.NewConfiguration()
				require.NoError(t, err)
				dir := t.TempDir()
				cfg.Woodpecker.Storage.RootPath = dir
				path := filepath.Join(dir, "1", "0", "data.log")
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				require.NoError(t, os.WriteFile(path, tc.raw, 0o644))

				active := newRecoveryReader(t, backend, dir, cfg)
				requireReaderTail(t, active, tc.last)
				lac := tc.last
				if backend == "service" && tc.name != "tail header only" {
					// A quorum can have confirmed entries missing on this replica.
					lac = 3
				}
				for _, pass := range []string{"raw scan", "footer reopen"} {
					w, err := newWriter(ctx, dir, cfg, true)
					require.NoError(t, err)
					t.Cleanup(func() { _ = w.Close(context.Background()) })
					last, err := w.Fence(ctx)
					require.NoError(t, err)
					assert.Equal(t, tc.last, last, "%s Fence", pass)
					last, err = w.Finalize(ctx, lac)
					require.NoError(t, err)
					assert.Equal(t, tc.last, last, "%s Finalize", pass)
					require.NoError(t, w.Close(ctx))
				}

				data, err := os.ReadFile(path)
				require.NoError(t, err)
				footer, err := codec.ParseFooterFromBytes(data)
				require.NoError(t, err)
				assert.Equal(t, lac, footer.LAC)
				assert.EqualValues(t, len(tc.raw), footer.IndexOffset)
				assert.True(t, bytes.HasPrefix(data, tc.raw), "recovery must preserve the original file bytes")
				indexes, err := codec.ReadIndexSection(bytes.NewReader(data), footer)
				require.NoError(t, err)
				assert.EqualValues(t, tc.blocks, footer.TotalBlocks)
				assert.Len(t, indexes, tc.blocks)
				if len(indexes) > 0 {
					assert.Equal(t, tc.last, indexes[len(indexes)-1].LastEntryID)
				}

				r := newRecoveryReader(t, backend, dir, cfg)
				next := storage.ReaderOpt{StartEntryID: tc.last + 1}
				wantErr := werr.ErrFileReaderEndOfFile
				if next.StartEntryID <= lac {
					wantErr = werr.ErrEntryNotFound
				}
				_, err = r.ReadNextBatchAdv(ctx, next, nil)
				assert.ErrorIs(t, err, wantErr)
				if tc.last >= 0 {
					batch, err := r.ReadNextBatchAdv(ctx, storage.ReaderOpt{}, nil)
					require.NoError(t, err)
					require.Len(t, batch.Entries, int(tc.last+1))
					for i, entry := range batch.Entries {
						assert.EqualValues(t, i, entry.EntryId)
						assert.Equal(t, values[i], entry.Values)
					}
					require.NotNil(t, batch.LastReadState)
					_, err = r.ReadNextBatchAdv(ctx, next, batch.LastReadState)
					assert.ErrorIs(t, err, wantErr)
					require.NoError(t, active.UpdateLastAddConfirmed(ctx, lac))
					_, err = active.ReadNextBatchAdv(ctx, next, batch.LastReadState)
					assert.ErrorIs(t, err, wantErr, "reader opened before finalize")
				}
				requireReaderTail(t, r, tc.last)
			})
		}
	}
}

// Older writers could persist an index with a valid CRC and an invalid tail.
// Opening the file must not change the agreed target or rewrite the evidence.
func TestRecoveryOfPreviouslyFinalizedTornBlock(t *testing.T) {
	header := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
	good := recoveryBlock(0, 0, []byte("zero"))
	bad := recoveryBlock(1, 1, []byte("one"), []byte("two"))
	const headerSize = codec.RecordHeaderSize + codec.BlockHeaderRecordSize
	for backend, newWriter := range fenceBackends {
		for _, tc := range []struct {
			name string
			size int
			end  int64
		}{
			{"header only", headerSize, 2},
			{"first record only", headerSize + codec.RecordHeaderSize + 3, 1},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				cfg, err := config.NewConfiguration()
				require.NoError(t, err)
				dir := t.TempDir()
				cfg.Woodpecker.Storage.RootPath = dir
				path := filepath.Join(dir, "1", "0", "data.log")
				require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
				raw := append(bytes.Clone(header), good...)
				secondStart := len(raw)
				raw = append(raw, bad[:tc.size]...)
				offset := len(raw)
				raw = append(raw, codec.EncodeRecord(&codec.IndexRecord{StartOffset: int64(len(header)), BlockSize: uint32(len(good))})...)
				raw = append(raw, codec.EncodeRecord(&codec.IndexRecord{BlockNumber: 1, StartOffset: int64(secondStart), BlockSize: uint32(tc.size), FirstEntryID: 1, LastEntryID: tc.end})...)
				raw = append(raw, codec.EncodeRecord(&codec.FooterRecord{
					TotalBlocks: 2, TotalRecords: 2, TotalSize: uint64(len(raw)), Version: codec.FormatVersion,
					IndexOffset: uint64(offset), IndexLength: uint32(len(raw) - offset), LAC: tc.end,
				})...)
				require.NoError(t, os.WriteFile(path, raw, 0o644))
				w, err := newWriter(ctx, dir, cfg, true)
				require.NoError(t, err)
				defer w.Close(ctx)
				last, err := w.Fence(ctx)
				require.NoError(t, err)
				require.EqualValues(t, 0, last)
				last, err = w.Finalize(ctx, tc.end)
				require.NoError(t, err)
				require.EqualValues(t, 0, last)
				r := newRecoveryReader(t, backend, dir, cfg)
				requireReaderTail(t, r, 0)
				batch, err := r.ReadNextBatchAdv(ctx, storage.ReaderOpt{}, nil)
				require.NoError(t, err)
				require.Len(t, batch.Entries, 1)
				require.Equal(t, []byte("zero"), batch.Entries[0].Values)
				if backend == "service" {
					_, err = r.ReadNextBatchAdv(ctx, storage.ReaderOpt{StartEntryID: 1}, nil)
					require.ErrorIs(t, err, werr.ErrEntryNotFound)
				}
				after, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, raw, after)
			})
		}
	}
}

func TestLocalRecoveryResumesAtLastCompleteBlock(t *testing.T) {
	ctx := t.Context()
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	dir := t.TempDir()
	cfg.Woodpecker.Storage.RootPath = dir
	path := filepath.Join(dir, "1", "0", "data.log")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	raw := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
	raw = append(raw, recoveryBlock(0, 0, []byte("zero"))...)
	raw = append(raw, recoveryBlock(1, 1, []byte("old"), []byte("torn"))...)
	require.NoError(t, os.WriteFile(path, raw[:len(raw)-1], 0o644))
	w, err := disk.NewLocalFileWriterWithMode(ctx, dir, 1, 0, cfg, true)
	require.NoError(t, err)
	defer w.Close(ctx)
	require.EqualValues(t, 0, w.GetLastEntryId(ctx))
	_, err = w.WriteDataAsync(ctx, 1, []byte("new"), nil)
	require.NoError(t, err)
	end, err := w.Finalize(ctx, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, end)
	r := newRecoveryReader(t, "local", dir, cfg)
	requireReaderTail(t, r, 1)
	batch, err := r.ReadNextBatchAdv(ctx, storage.ReaderOpt{}, nil)
	require.NoError(t, err)
	require.Len(t, batch.Entries, 2)
	require.Equal(t, []byte("zero"), batch.Entries[0].Values)
	require.Equal(t, []byte("new"), batch.Entries[1].Values)
}
