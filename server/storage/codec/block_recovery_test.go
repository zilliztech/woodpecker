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

package codec

import (
	"bytes"
	"hash/crc32"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanLocalBlocksRequiresCompleteDataRecords(t *testing.T) {
	var b segmentBuilder
	b.buf.Write(EncodeRecord(&HeaderRecord{Version: 5}))
	b.addBlock(1)
	data := EncodeRecord(&DataRecord{Payload: []byte("one")})
	damaged := bytes.Clone(data)
	damaged[RecordHeaderSize] ^= 1
	for _, tc := range []struct {
		name        string
		first, last int64
		body        []byte
	}{
		{"inner checksum", 1, 1, damaged},
		{"missing entry", 1, 2, data},
		{"entry gap", 2, 2, data},
		{"extra record", 1, 1, bytes.Repeat(data, 2)},
		{"non-data record", 1, 1, EncodeRecord(&IndexRecord{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The outer CRC passes in every case.
			raw := append(bytes.Clone(b.buf.Bytes()), EncodeRecord(&BlockHeaderRecord{
				BlockNumber: 1, FirstEntryID: tc.first, LastEntryID: tc.last,
				BlockLength: uint32(len(tc.body)), BlockCrc: crc32.ChecksumIEEE(tc.body),
			})...)
			header, idx, err := ScanLocalBlocks(append(raw, tc.body...))
			require.Error(t, err)
			require.EqualValues(t, 5, header.Version)
			require.Equal(t, b.indexes, idx)
		})
	}
}

func TestVerifiedLocalTail(t *testing.T) {
	var b segmentBuilder
	b.buf.Write(EncodeRecord(&HeaderRecord{Version: FormatVersion}))
	b.addBlock(2)
	size := b.indexes[0].BlockSize
	// Old LocalFS recovery counted the first record header of an
	// interrupted index as part of the last data block.
	b.buf.Write(EncodeRecord(b.indexes[0]))
	b.indexes[0].BlockSize += RecordHeaderSize
	indexes, err := VerifiedLocalTail(bytes.NewReader(b.buf.Bytes()), b.indexes, int64(b.buf.Len()))
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	require.Equal(t, size, indexes[0].BlockSize)
	_, err = VerifiedLocalTail(bytes.NewReader(nil), indexes, int64(b.buf.Len()))
	require.ErrorIs(t, err, io.EOF)
}
