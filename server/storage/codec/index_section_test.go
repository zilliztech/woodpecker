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
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func indexRecords(n int) []*IndexRecord {
	out := make([]*IndexRecord, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, &IndexRecord{
			BlockNumber: int32(i), StartOffset: int64(100 * (i + 1)), BlockSize: 100,
			FirstEntryID: int64(10 * i), LastEntryID: int64(10*i + 9),
		})
	}
	return out
}

func encodeIndex(records []*IndexRecord) []byte {
	var buf bytes.Buffer
	for _, r := range records {
		buf.Write(EncodeRecord(r))
	}
	return buf.Bytes()
}

func TestValidateIndexSection(t *testing.T) {
	headerSize := uint64(RecordHeaderSize + HeaderRecordSize)

	assert.Error(t, ValidateIndexSection(nil))
	assert.Error(t, ValidateIndexSection(&FooterRecord{IndexOffset: 0, IndexLength: 41, TotalBlocks: 1}), "index at offset 0 is impossible")
	assert.Error(t, ValidateIndexSection(&FooterRecord{IndexOffset: headerSize, IndexLength: 0, TotalBlocks: 3}), "zero-length index cannot describe 3 blocks")

	// The footer Finalize writes for a segment completed with zero blocks.
	assert.NoError(t, ValidateIndexSection(&FooterRecord{IndexOffset: headerSize, IndexLength: 0, TotalBlocks: 0, TotalSize: headerSize}))
	assert.NoError(t, ValidateIndexSection(&FooterRecord{IndexOffset: 500, IndexLength: 41, TotalBlocks: 1}))
}

func TestParseIndexRecords(t *testing.T) {
	headerSize := uint64(RecordHeaderSize + HeaderRecordSize)

	t.Run("empty finalized segment", func(t *testing.T) {
		footer := &FooterRecord{IndexOffset: headerSize, IndexLength: 0, TotalBlocks: 0, TotalSize: headerSize}
		records, err := ParseIndexRecords(nil, footer)
		require.NoError(t, err)
		require.NotNil(t, records)
		assert.Empty(t, records)
	})

	t.Run("round trip", func(t *testing.T) {
		want := indexRecords(3)
		data := encodeIndex(want)
		footer := &FooterRecord{IndexOffset: 1000, IndexLength: uint32(len(data)), TotalBlocks: 3}
		got, err := ParseIndexRecords(data, footer)
		require.NoError(t, err)
		require.Len(t, got, 3)
		for i := range want {
			assert.Equal(t, want[i].BlockNumber, got[i].BlockNumber)
			assert.Equal(t, want[i].StartOffset, got[i].StartOffset)
			assert.Equal(t, want[i].BlockSize, got[i].BlockSize)
			assert.Equal(t, want[i].FirstEntryID, got[i].FirstEntryID)
			assert.Equal(t, want[i].LastEntryID, got[i].LastEntryID)
		}
	})

	t.Run("length mismatch with footer", func(t *testing.T) {
		data := encodeIndex(indexRecords(2))
		footer := &FooterRecord{IndexOffset: 1000, IndexLength: uint32(len(data)) + 1, TotalBlocks: 2}
		_, err := ParseIndexRecords(data, footer)
		assert.Error(t, err)
	})

	t.Run("wrong record type", func(t *testing.T) {
		data := EncodeRecord(&DataRecord{Payload: make([]byte, IndexRecordSize)})
		footer := &FooterRecord{IndexOffset: 1000, IndexLength: uint32(len(data)), TotalBlocks: 1}
		_, err := ParseIndexRecords(data, footer)
		assert.ErrorContains(t, err, "expected index record type")
	})

	t.Run("corrupt record", func(t *testing.T) {
		data := encodeIndex(indexRecords(1))
		data[len(data)-1] ^= 0xff // break the payload, CRC no longer matches
		footer := &FooterRecord{IndexOffset: 1000, IndexLength: uint32(len(data)), TotalBlocks: 1}
		_, err := ParseIndexRecords(data, footer)
		assert.ErrorContains(t, err, "failed to decode index record")
	})

	t.Run("invalid footer is rejected before parsing", func(t *testing.T) {
		_, err := ParseIndexRecords(encodeIndex(indexRecords(1)), &FooterRecord{IndexOffset: 0, IndexLength: 41, TotalBlocks: 1})
		assert.Error(t, err)
	})
}

func TestReadIndexSection(t *testing.T) {
	headerSize := RecordHeaderSize + HeaderRecordSize
	header := EncodeRecord(&HeaderRecord{Version: FormatVersion, FirstEntryID: 0})
	require.Len(t, header, headerSize)

	t.Run("empty finalized file: header + footer only", func(t *testing.T) {
		footer := &FooterRecord{IndexOffset: uint64(headerSize), IndexLength: 0, TotalBlocks: 0, TotalSize: uint64(headerSize), Version: FormatVersion, LAC: -1}
		file := append(append([]byte{}, header...), EncodeRecord(footer)...)
		assert.Len(t, file, headerSize+RecordHeaderSize+FooterRecordSize)

		records, err := ReadIndexSection(bytes.NewReader(file), footer)
		require.NoError(t, err)
		assert.Empty(t, records)
	})

	t.Run("file with blocks", func(t *testing.T) {
		want := indexRecords(2)
		fakeBlocks := bytes.Repeat([]byte{0xab}, 200)
		index := encodeIndex(want)
		indexOffset := uint64(len(header) + len(fakeBlocks))
		footer := &FooterRecord{IndexOffset: indexOffset, IndexLength: uint32(len(index)), TotalBlocks: 2, Version: FormatVersion, LAC: want[1].LastEntryID}
		file := bytes.Join([][]byte{header, fakeBlocks, index, EncodeRecord(footer)}, nil)

		records, err := ReadIndexSection(bytes.NewReader(file), footer)
		require.NoError(t, err)
		require.Len(t, records, 2)
		assert.Equal(t, want[1].LastEntryID, records[1].LastEntryID)
	})

	t.Run("short read", func(t *testing.T) {
		footer := &FooterRecord{IndexOffset: 1000, IndexLength: 41, TotalBlocks: 1}
		_, err := ReadIndexSection(bytes.NewReader(header), footer)
		assert.ErrorContains(t, err, "failed to read index section")
	})
}

func TestDecodeFooterBlock(t *testing.T) {
	index := indexRecords(2)
	index[0].BlockNumber, index[1].BlockNumber = 5, 6
	data := encodeIndex(index)
	for _, version := range []uint16{5, 6} {
		for _, blocks := range []int{0, 2} {
			body := data[:blocks*indexRecordWidth]
			footer := &FooterRecord{Version: version, TotalBlocks: int32(blocks), IndexLength: uint32(len(body)), LAC: -1}
			got, indexes, err := DecodeFooterBlock(bytes.Join([][]byte{body, EncodeRecord(footer)}, nil))
			require.NoError(t, err)
			require.Equal(t, footer, got)
			require.Equal(t, index[:blocks], indexes)
		}
	}
	for _, tc := range []struct {
		name   string
		blocks int32
		length uint32
		data   []byte
	}{
		{"negative count", -1, 0, nil},
		{"huge count", 1<<31 - 1, 0, nil},
		{"fragment", 1, indexRecordWidth + 1, data[:indexRecordWidth+1]},
		{"missing index", 2, 2 * indexRecordWidth, data[:indexRecordWidth]},
		{"extra index", 1, indexRecordWidth, data},
		{"undeclared bytes", 0, 0, data[:1]},
		{"empty with index", 0, indexRecordWidth, data[:indexRecordWidth]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			footer := &FooterRecord{Version: FormatVersion, TotalBlocks: tc.blocks, IndexLength: tc.length}
			got, indexes, err := DecodeFooterBlock(bytes.Join([][]byte{tc.data, EncodeRecord(footer)}, nil))
			require.Error(t, err)
			require.Nil(t, got)
			require.Nil(t, indexes)
		})
	}
}

func TestReadInlineIndexBounds(t *testing.T) {
	data := encodeIndex(indexRecords(1))
	header := EncodeRecord(&HeaderRecord{Version: FormatVersion})
	// A previous torn write can leave bytes before the index, even on an empty replica.
	raw := append(header, []byte("torn")...)
	footer := &FooterRecord{Version: FormatVersion, IndexOffset: uint64(len(raw)), LAC: 9}
	raw = append(raw, EncodeRecord(footer)...)
	indexes, err := ReadInlineIndex(bytes.NewReader(raw), int64(len(raw)), footer)
	require.NoError(t, err)
	require.Empty(t, indexes)
	for _, offset := range []uint64{0, 1, footer.IndexOffset + 1, ^uint64(0)} {
		footer.IndexOffset = offset
		_, err := ReadInlineIndex(bytes.NewReader(raw), int64(len(raw)), footer)
		require.Error(t, err)
	}
	footer.IndexOffset = uint64(len(header))
	footer.IndexLength = uint32(len(data))
	footer.TotalBlocks = 1
	size := int64(len(header) + len(data) + len(EncodeRecord(footer)))
	for _, fileSize := range []int64{size - 1, size + 1} {
		_, err = ReadInlineIndex(bytes.NewReader(append(header, data...)), fileSize, footer)
		require.ErrorContains(t, err, "invalid index start offset")
	}
	_, err = ReadInlineIndex(bytes.NewReader(header), size, footer)
	require.ErrorIs(t, err, io.EOF)
}
