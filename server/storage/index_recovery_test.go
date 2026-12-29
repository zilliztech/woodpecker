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
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/codec"
	"github.com/zilliztech/woodpecker/server/storage/disk"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

// All three data blocks are intact. The footer names three blocks but
// only two indexes were written, both with valid checksums.
func TestIncompleteInlineIndex(t *testing.T) {
	raw := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
	var indexes []byte
	for i := int32(0); i < 3; i++ {
		body := codec.EncodeRecord(&codec.DataRecord{Payload: []byte{byte(i)}})
		header := codec.EncodeRecord(&codec.BlockHeaderRecord{
			BlockNumber: i, FirstEntryID: int64(i), LastEntryID: int64(i),
			BlockLength: uint32(len(body)), BlockCrc: crc32.ChecksumIEEE(body),
		})
		if i < 2 {
			indexes = append(indexes, codec.EncodeRecord(&codec.IndexRecord{
				BlockNumber: i, FirstEntryID: int64(i), LastEntryID: int64(i),
				StartOffset: int64(len(raw)), BlockSize: uint32(len(header) + len(body)),
			})...)
		}
		raw = append(raw, header...)
		raw = append(raw, body...)
	}
	footer := &codec.FooterRecord{
		Version: codec.FormatVersion, LAC: 2, TotalBlocks: 3,
		IndexOffset: uint64(len(raw)), IndexLength: uint32(len(indexes)), TotalSize: uint64(len(raw) + len(indexes)),
	}
	raw = append(raw, indexes...)
	raw = append(raw, codec.EncodeRecord(footer)...)
	for name, newWriter := range fenceBackends {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			cfg, err := config.NewConfiguration()
			require.NoError(t, err)
			cfg.Woodpecker.Storage.RootPath = dir
			path := filepath.Join(dir, "1", "0", "data.log")
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			require.NoError(t, os.WriteFile(path, raw, 0o644))

			var r storage.Reader
			if name == "local" {
				r, err = disk.NewLocalFileReaderAdv(ctx, dir, 1, 0, cfg)
			} else {
				r, err = stagedstorage.NewStagedFileReaderAdv(ctx, "bucket", "root", dir, 1, 0, nil, cfg)
			}
			require.NoError(t, err)
			defer r.Close(ctx)
			last, err := r.GetLastEntryID(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 2, last, "reader must scan the intact data")
			w, err := newWriter(ctx, dir, cfg, true)
			if err == nil {
				defer w.Close(ctx)
				t.Fatalf("writer accepted incomplete index with tail %d", w.GetLastEntryId(ctx))
			}
			require.ErrorContains(t, err, "TotalBlocks=3")
		})
	}
}

// Older O_APPEND recovery writers reset writtenBytes after a torn header.
// Finalize appends a new header and an empty footer with IndexOffset set to
// the header size, excluding the torn bytes that remain on disk.
func TestTornHeaderInlineIndex(t *testing.T) {
	for name, newWriter := range fenceBackends {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			cfg, err := config.NewConfiguration()
			require.NoError(t, err)
			cfg.Woodpecker.Storage.RootPath = dir
			path := filepath.Join(dir, "1", "0", "data.log")
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			header := codec.EncodeRecord(&codec.HeaderRecord{Version: codec.FormatVersion})
			require.NoError(t, os.WriteFile(path, header[:5], 0o644))

			w, err := newWriter(ctx, dir, cfg, true)
			require.NoError(t, err)
			_, err = w.Finalize(ctx, -1)
			require.NoError(t, err)
			require.NoError(t, w.Close(ctx))

			reopened, err := newWriter(ctx, dir, cfg, true)
			require.NoError(t, err)
			defer reopened.Close(ctx)
			require.True(t, reopened.Snapshot().Finalized)
			require.EqualValues(t, -1, reopened.GetLastEntryId(ctx))
		})
	}
}
