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
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/minio"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/mocks/mocks_objectstorage"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/codec"
	"github.com/zilliztech/woodpecker/server/storage/disk"
	"github.com/zilliztech/woodpecker/server/storage/objectstorage"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

// The same finalized segment has a healthy index and a damaged middle block.
// In particular, a concurrent fetch of block 2 must never bridge the gap.
func TestReaderStopsAtCorruptBlock(t *testing.T) {
	for _, backend := range []string{"disk", "staged-local", "embedded", "direct", "staged-remote"} {
		for _, damage := range []string{"payload", "header"} {
			t.Run(backend+"/"+damage, func(t *testing.T) {
				ctx := t.Context()
				r := openDamagedSegment(t, backend, damage)
				defer r.Close(ctx)
				opt := storage.ReaderOpt{MaxBatchEntries: 50}
				batch, err := r.ReadNextBatchAdv(ctx, opt, nil)
				require.NoError(t, err)
				require.Len(t, batch.Entries, 10)
				for i, entry := range batch.Entries {
					require.EqualValues(t, i, entry.EntryId)
				}
				require.NotNil(t, batch.LastReadState)
				require.Zero(t, batch.LastReadState.LastBlockId)

				opt.StartEntryID = 10
				next, err := r.ReadNextBatchAdv(ctx, opt, batch.LastReadState)
				require.ErrorIs(t, err, werr.ErrFileReaderCorrupted)
				require.Nil(t, next)
				for _, id := range []int64{10, 13} {
					opt.StartEntryID = id
					next, err = r.ReadNextBatchAdv(ctx, opt, nil)
					require.ErrorIs(t, err, werr.ErrFileReaderCorrupted)
					require.Nil(t, next)
				}

				// An explicit seek to a later intact block remains possible.
				opt.StartEntryID = 20
				next, err = r.ReadNextBatchAdv(ctx, opt, nil)
				require.NoError(t, err)
				require.Len(t, next.Entries, 10)
				require.EqualValues(t, 20, next.Entries[0].EntryId)
				opt.StartEntryID = 30
				_, err = r.ReadNextBatchAdv(ctx, opt, next.LastReadState)
				require.ErrorIs(t, err, werr.ErrFileReaderEndOfFile)
			})
		}
	}
}

type blockObject struct{ *bytes.Reader }

func (o blockObject) Close() error         { return nil }
func (o blockObject) Size() (int64, error) { return o.Reader.Size(), nil }

func openDamagedSegment(t *testing.T, backend, damage string) storage.Reader {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.RootPath = dir
	local := backend == "disk" || backend == "staged-local"
	footer := &codec.FooterRecord{Version: codec.FormatVersion, TotalBlocks: 3, TotalRecords: 30, LAC: 29}
	prefix := "root/1/0/"
	if backend == "direct" || backend == "staged-remote" {
		footer.Flags = codec.SetCompacted(0)
		prefix += "m_"
	}

	store := mocks_objectstorage.NewObjectStorage(t)
	addObject := func(key string, data []byte) {
		size := int64(len(data))
		store.EXPECT().StatObject(mock.Anything, "bucket", key, mock.Anything, mock.Anything).
			Return(size, false, nil).Maybe()
		store.EXPECT().GetObject(mock.Anything, "bucket", key, int64(0), size, mock.Anything, mock.Anything).
			RunAndReturn(func(context.Context, string, string, int64, int64, string, string) (minio.FileReader, error) {
				return blockObject{bytes.NewReader(data)}, nil
			})
	}
	fileHeader := codec.EncodeRecord(&codec.HeaderRecord{Version: footer.Version, Flags: footer.Flags})
	file := fileHeader
	var indexes []byte
	for n := range 3 {
		first := int64(n * 10)
		var body []byte
		for i := range 10 {
			body = append(body, codec.EncodeRecord(&codec.DataRecord{Payload: []byte{byte(first) + byte(i)}})...)
		}
		header := codec.EncodeRecord(&codec.BlockHeaderRecord{
			BlockNumber: int32(n), FirstEntryID: first, LastEntryID: first + 9,
			BlockLength: uint32(len(body)), BlockCrc: crc32.ChecksumIEEE(body),
		})
		if n == 1 {
			if damage == "header" {
				header[0] ^= 1
			} else {
				// Flip entry 13 after encoding both record and block CRCs.
				body[3*(codec.RecordHeaderSize+1)+codec.RecordHeaderSize] ^= 1
			}
		}
		block := append(header, body...)
		idx := &codec.IndexRecord{BlockNumber: int32(n), FirstEntryID: first, LastEntryID: first + 9}
		if local {
			idx.StartOffset = int64(len(file))
			file = append(file, block...)
		} else {
			if n == 0 {
				block = append(fileHeader, block...)
			}
			if backend == "embedded" {
				idx.StartOffset = int64(n)
			}
			addObject(fmt.Sprintf("%s%d.blk", prefix, n), block)
		}
		idx.BlockSize = uint32(len(block))
		footer.TotalSize += uint64(len(block))
		indexes = append(indexes, codec.EncodeRecord(idx)...)
	}
	footer.IndexLength = uint32(len(indexes))
	path := filepath.Join(dir, "1", "0")
	require.NoError(t, os.MkdirAll(path, 0o755))
	if local {
		footer.IndexOffset = uint64(len(file))
		footer.TotalSize = footer.IndexOffset
		file = append(file, indexes...)
		file = append(file, codec.EncodeRecord(footer)...)
		require.NoError(t, os.WriteFile(filepath.Join(path, "data.log"), file, 0o600))
	} else {
		addObject("root/1/0/footer.blk", append(indexes, codec.EncodeRecord(footer)...))
	}
	var r storage.Reader
	switch backend {
	case "disk":
		r, err = disk.NewLocalFileReaderAdv(ctx, dir, 1, 0, cfg)
	case "staged-local":
		r, err = stagedstorage.NewStagedFileReaderAdv(ctx, "bucket", "root", dir, 1, 0, nil, cfg)
	case "staged-remote":
		require.NoError(t, os.WriteFile(filepath.Join(path, stagedstorage.CompactedMarkFileName), nil, 0o600))
		r, err = stagedstorage.NewStagedFileReaderAdv(ctx, "bucket", "root", dir, 1, 0, store, cfg)
	default:
		r, err = objectstorage.NewMinioFileReaderAdv(ctx, "bucket", "root", 1, 0, store, 4096, 3)
	}
	require.NoError(t, err)
	return r
}
