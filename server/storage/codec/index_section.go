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
	"fmt"
	"io"
)

const indexRecordWidth = RecordHeaderSize + IndexRecordSize

// validateIndexLength checks the fixed-width layout before any allocation
// based on the footer. TotalBlocks is signed and the product may exceed uint32.
func validateIndexLength(footer *FooterRecord) error {
	if footer == nil {
		return fmt.Errorf("invalid footer record: nil")
	}
	if footer.TotalBlocks < 0 || int64(footer.TotalBlocks)*indexRecordWidth != int64(footer.IndexLength) {
		return fmt.Errorf("invalid footer record: IndexLength=%d, TotalBlocks=%d", footer.IndexLength, footer.TotalBlocks)
	}
	return nil
}

// ValidateIndexSection validates an inline index in data.log. Even an empty
// segment has a header before its index. Standalone footer.blk objects use
// offset zero and are decoded separately by DecodeFooterBlock.
func ValidateIndexSection(footer *FooterRecord) error {
	if err := validateIndexLength(footer); err != nil {
		return err
	}
	if footer.IndexOffset < RecordHeaderSize+HeaderRecordSize {
		return fmt.Errorf("invalid footer record: IndexOffset=%d", footer.IndexOffset)
	}
	return nil
}

// ParseIndexRecords parses the exact inline index section of a finalized segment.
func ParseIndexRecords(indexData []byte, footer *FooterRecord) ([]*IndexRecord, error) {
	if err := ValidateIndexSection(footer); err != nil {
		return nil, err
	}
	return decodeIndexRecords(indexData, footer)
}

// decodeIndexRecords requires a validated count and length. It never returns
// a partial index: callers use the final record to establish the segment tail.
func decodeIndexRecords(data []byte, footer *FooterRecord) ([]*IndexRecord, error) {
	if int64(len(data)) != int64(footer.IndexLength) {
		return nil, fmt.Errorf("index section is %d bytes, footer says %d", len(data), footer.IndexLength)
	}
	records := make([]*IndexRecord, 0, len(data)/indexRecordWidth)
	for off := 0; off < len(data); off += indexRecordWidth {
		record, err := DecodeRecord(data[off : off+indexRecordWidth])
		if err != nil {
			return nil, fmt.Errorf("failed to decode index record at offset %d: %w", off, err)
		}
		index, ok := record.(*IndexRecord)
		if !ok {
			return nil, fmt.Errorf("expected index record type %d, got %d at offset %d", IndexRecordType, record.Type(), off)
		}
		records = append(records, index)
	}
	return records, nil
}

// ReadInlineIndex bounds the index against the file size observed when reading
// the footer. Unindexed bytes may precede the index after a torn write.
func ReadInlineIndex(r io.ReaderAt, fileSize int64, footer *FooterRecord) ([]*IndexRecord, error) {
	if footer == nil {
		return nil, fmt.Errorf("invalid footer record: nil")
	}
	// Nonempty indexes end at the footer. Older writers recovering a torn
	// header could omit its bytes from the offset of an empty index.
	footerStart := fileSize - int64(RecordHeaderSize+footer.GetFooterSize())
	indexEnd := footer.IndexOffset + uint64(footer.IndexLength)
	if footerStart < 0 || footer.IndexOffset > uint64(footerStart) || (footer.IndexLength > 0 && indexEnd != uint64(footerStart)) {
		return nil, fmt.Errorf("invalid index start offset: IndexOffset=%d, IndexLength=%d, file size=%d", footer.IndexOffset, footer.IndexLength, fileSize)
	}
	return ReadIndexSection(r, footer)
}

// ReadIndexSection reads an inline index at its declared offset. Use
// ReadInlineIndex when the size of the containing file is available.
func ReadIndexSection(r io.ReaderAt, footer *FooterRecord) ([]*IndexRecord, error) {
	if err := ValidateIndexSection(footer); err != nil {
		return nil, err
	}
	data := make([]byte, footer.IndexLength)
	if len(data) > 0 {
		if _, err := r.ReadAt(data, int64(footer.IndexOffset)); err != nil {
			return nil, fmt.Errorf("failed to read index section: %w", err)
		}
	}
	return decodeIndexRecords(data, footer)
}

// DecodeFooterBlock decodes the full standalone footer.blk object. A V5
// segment with no blocks has only a 45-byte footer, shorter than V6.
func DecodeFooterBlock(data []byte) (*FooterRecord, []*IndexRecord, error) {
	const minSize = RecordHeaderSize + FooterRecordSizeV5
	if len(data) < minSize {
		return nil, nil, fmt.Errorf("footer.blk too small: %d bytes, need at least %d bytes", len(data), minSize)
	}
	footer, err := ParseFooterFromBytes(data)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse footer record: %w", err)
	}
	footerSize := RecordHeaderSize + footer.GetFooterSize()
	if len(data) < footerSize {
		return nil, nil, fmt.Errorf("footer.blk too small for V%d: %d bytes, need %d bytes", footer.Version, len(data), footerSize)
	}
	if err := validateIndexLength(footer); err != nil {
		return nil, nil, err
	}
	indexes, err := decodeIndexRecords(data[:len(data)-footerSize], footer)
	if err != nil {
		return nil, nil, err
	}
	return footer, indexes, nil
}
