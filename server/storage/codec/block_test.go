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
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeBlockDataRejectsInvalidRecords(t *testing.T) {
	one := EncodeRecord(&DataRecord{Payload: []byte("first")})
	two := EncodeRecord(&DataRecord{Payload: []byte("second")})
	body := bytes.Join([][]byte{one, two}, nil)
	damaged := bytes.Clone(body)
	damaged[len(damaged)-1] ^= 1
	oversized := bytes.Clone(body)
	binary.LittleEndian.PutUint32(oversized[len(one)+5:], math.MaxUint32)

	// The tolerant decoder intentionally exposes the good prefix.
	prefix, err := DecodeRecordList(damaged)
	require.NoError(t, err)
	require.Len(t, prefix, 1)

	for _, tc := range []struct {
		name        string
		first, last int64
		body        []byte
	}{
		{"negative first entry", -1, 0, body},
		{"reversed range", 1, 0, body},
		{"overflowing count", 0, math.MaxInt64, body},
		{"no records", 1, 1, nil},
		{"missing record", 1, 3, body},
		{"extra record", 1, 1, body},
		{"record CRC", 1, 2, damaged},
		{"oversized record", 1, 2, oversized},
		{"truncated payload", 1, 2, body[:len(body)-1]},
		{"wrong record type", 1, 2, append(one, EncodeRecord(&IndexRecord{})...)},
		{"trailing bytes", 1, 2, append(bytes.Clone(body), 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Even invalid records have a matching outer length and checksum.
			h := &BlockHeaderRecord{
				FirstEntryID: tc.first, LastEntryID: tc.last,
				BlockLength: uint32(len(tc.body)), BlockCrc: crc32.ChecksumIEEE(tc.body),
			}
			records, err := DecodeBlockData(h, tc.body)
			require.Error(t, err)
			require.Nil(t, records)
		})
	}
}

func TestDecodeBlockHeaderRequiresExactFraming(t *testing.T) {
	file := EncodeRecord(&HeaderRecord{Version: FormatVersion})
	header := EncodeRecord(&BlockHeaderRecord{BlockLength: RecordHeaderSize})
	for _, tc := range []struct {
		data  []byte
		first bool
	}{
		{file[:len(file)-1], true},
		{header, true},
		{append(file, header...), false},
		{append(bytes.Clone(header), 0), false},
	} {
		_, _, err := DecodeBlockHeader(tc.data, tc.first)
		require.Error(t, err)
	}
}

func TestDecodeObjectBlock(t *testing.T) {
	records := []*DataRecord{{Payload: []byte{}}, {Payload: []byte("value")}}
	body := append(EncodeRecord(records[0]), EncodeRecord(records[1])...)
	for _, tc := range []struct {
		name   string
		number int32
		file   *HeaderRecord
	}{
		{"v5", 0, &HeaderRecord{Version: 5, FirstEntryID: 10}},
		{"v6 compacted", 0, &HeaderRecord{Version: 6, Flags: SetCompacted(0), FirstEntryID: 10}},
		{"first without file header", 0, nil},
		{"later block", 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &BlockHeaderRecord{
				BlockNumber: tc.number, FirstEntryID: 10, LastEntryID: 11,
				BlockLength: uint32(len(body)), BlockCrc: crc32.ChecksumIEEE(body),
			}
			var object []byte
			if tc.file != nil {
				object = EncodeRecord(tc.file)
			}
			object = append(object, EncodeRecord(h)...)
			object = append(object, body...)
			index := &IndexRecord{BlockNumber: tc.number, FirstEntryID: 10, LastEntryID: 11, BlockSize: uint32(len(object))}
			for _, idx := range []*IndexRecord{nil, index} {
				file, block, got, err := DecodeObjectBlock(object, tc.number, idx)
				require.NoError(t, err)
				require.Equal(t, tc.file, file)
				require.Equal(t, h, block)
				require.Equal(t, records, got)
			}
		})
	}
}

func TestDecodeObjectBlockRejectsCorruption(t *testing.T) {
	body := EncodeRecord(&DataRecord{Payload: []byte("value")})
	h := BlockHeaderRecord{BlockLength: uint32(len(body)), BlockCrc: crc32.ChecksumIEEE(body)}
	block := append(EncodeRecord(&h), body...)
	file := EncodeRecord(&HeaderRecord{Version: FormatVersion})
	badHeader := bytes.Clone(block)
	badHeader[0] ^= 1
	badFile := bytes.Clone(file)
	badFile[0] ^= 1
	// Keep both the header record CRC and the data record CRC valid.
	badCRC, badLength := h, h
	badCRC.BlockCrc ^= 1
	badLength.BlockLength++
	h.BlockNumber = 1
	later := append(EncodeRecord(&h), body...)
	for _, tc := range []struct {
		name   string
		number int32
		object []byte
		index  *IndexRecord
	}{
		{"missing block header", 0, file, nil},
		{"file header CRC", 0, append(badFile, block...), nil},
		{"invalid version", 0, append(EncodeRecord(&HeaderRecord{Version: 4}), block...), nil},
		{"mismatched file range", 0, append(EncodeRecord(&HeaderRecord{Version: 5, FirstEntryID: 1}), block...), nil},
		{"unexpected file header", 1, append(file, later...), nil},
		{"wrong header type", 0, EncodeRecord(&DataRecord{Payload: make([]byte, BlockHeaderRecordSize)}), nil},
		{"block header CRC", 0, badHeader, nil},
		{"missing body", 0, block[:len(block)-len(body)], nil},
		{"wrong length", 0, append(EncodeRecord(&badLength), body...), nil},
		{"block CRC", 0, append(EncodeRecord(&badCRC), body...), nil},
		{"requested number", 1, block, nil},
		{"index number", 0, block, &IndexRecord{BlockNumber: 1}},
		{"index first entry", 0, block, &IndexRecord{FirstEntryID: 1}},
		{"index last entry", 0, block, &IndexRecord{LastEntryID: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file, block, records, err := DecodeObjectBlock(tc.object, tc.number, tc.index)
			require.Error(t, err)
			require.Nil(t, file)
			require.Nil(t, block)
			require.Nil(t, records)
		})
	}
}
