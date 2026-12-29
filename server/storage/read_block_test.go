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

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/codec"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

func openStagedWAL(t *testing.T, data []byte) *stagedstorage.StagedFileReaderAdv {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "1", "0")
	require.NoError(t, os.MkdirAll(path, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(path, "data.log"), data, 0o600))
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.RootPath = dir
	ctx := t.Context()
	r, err := stagedstorage.NewStagedFileReaderAdv(ctx, "bucket", "root", dir, 1, 0, nil, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close(ctx)) })
	require.NoError(t, r.UpdateLastAddConfirmed(ctx, 0))
	return r
}

func TestLocalBlockReaderIndexedTornTail(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint16
		lac     int64
		want    error
	}{
		{"past final LAC", 6, -1, werr.ErrFileReaderEndOfFile},
		{"at final LAC", 6, 0, werr.ErrFileReaderCorrupted},
		{"V5 has no LAC", 5, -1, werr.ErrFileReaderCorrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Start with the legacy index already cached. Reopening the file
			// can trim the torn block before it reaches the batch reader.
			const offset = codec.RecordHeaderSize + codec.HeaderRecordSize
			block := codec.EncodeRecord(&codec.BlockHeaderRecord{BlockLength: 70})
			reader := storage.LocalBlockReader{
				Footer:  &codec.FooterRecord{Version: tc.version, TotalBlocks: 1, LAC: tc.lac},
				Indexes: []*codec.IndexRecord{{StartOffset: offset, BlockSize: uint32(len(block))}},
				ReadAt: func(_ context.Context, pos int64, length int) ([]byte, error) {
					require.EqualValues(t, offset, pos)
					require.Equal(t, len(block), length)
					return block, nil
				},
			}
			_, _, records, err := reader.Read(t.Context(), 0, offset)
			require.Nil(t, records)
			require.ErrorIs(t, err, werr.ErrFileReaderCorrupted)
			err = reader.EmptyBatchError(t.Context(), err, offset, 0)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestLocalBlockReaderResumeBeforeFooter(t *testing.T) {
	header := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
	body := codec.EncodeRecord(&codec.DataRecord{Payload: []byte("committed")})
	block := codec.EncodeRecord(&codec.BlockHeaderRecord{BlockLength: uint32(len(body)), BlockCrc: crc32.ChecksumIEEE(body)})
	index := codec.EncodeRecord(&codec.IndexRecord{StartOffset: int64(len(header)), BlockSize: uint32(len(block) + len(body))})
	footer := codec.EncodeRecord(&codec.FooterRecord{Version: codec.FormatVersion, TotalBlocks: 1})
	badIndex := bytes.Clone(index)
	badIndex[len(badIndex)-1] ^= 1
	badHeader := bytes.Clone(block)
	badHeader[4] = codec.IndexRecordType
	for _, tc := range []struct {
		name string
		tail []byte
		want error
	}{
		{"index only", index, werr.ErrEntryNotFound},
		{"partial index", index[:len(index)-1], werr.ErrEntryNotFound},
		{"partial footer", append(bytes.Clone(index), footer[:len(footer)-1]...), werr.ErrEntryNotFound},
		{"bad index CRC", badIndex, werr.ErrFileReaderCorrupted},
		{"damaged header with index type", badHeader, werr.ErrFileReaderCorrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := openStagedWAL(t, bytes.Join([][]byte{header, block, body, tc.tail}, nil))
			batch, err := reader.ReadNextBatchAdv(t.Context(), storage.ReaderOpt{MaxBatchEntries: 1}, nil)
			require.NoError(t, err)
			require.Len(t, batch.Entries, 1)
			require.NotNil(t, batch.LastReadState)
			next, err := reader.ReadNextBatchAdv(t.Context(), storage.ReaderOpt{StartEntryID: 1}, batch.LastReadState)
			require.Nil(t, next)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestLocalBlockReaderInlineIndexIOFailure(t *testing.T) {
	index := codec.EncodeRecord(&codec.IndexRecord{})
	reader := storage.LocalBlockReader{ReadAt: func(_ context.Context, _ int64, length int) ([]byte, error) {
		if length == len(index) {
			return nil, os.ErrClosed
		}
		return index[:length], nil
	}}
	_, _, _, err := reader.Read(t.Context(), 1, 100)
	err = reader.EmptyBatchError(t.Context(), err, 100, 1)
	require.ErrorIs(t, err, werr.ErrEntryNotFound)
	require.ErrorIs(t, err, os.ErrClosed)
}
