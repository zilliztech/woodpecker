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

import "fmt"

// DecodeBlockHeader decodes exactly one block header, preceded by a file
// header when reading from the beginning of a segment.
func DecodeBlockHeader(data []byte, withFileHeader bool) (*HeaderRecord, *BlockHeaderRecord, error) {
	var file *HeaderRecord
	if withFileHeader {
		record, err := DecodeRecord(data)
		if err != nil {
			return nil, nil, fmt.Errorf("decode file header: %w", err)
		}
		var ok bool
		file, ok = record.(*HeaderRecord)
		if !ok {
			return nil, nil, fmt.Errorf("expected file header, got record type %d", record.Type())
		}
		data = data[RecordHeaderSize+HeaderRecordSize:]
	}
	if len(data) != RecordHeaderSize+BlockHeaderRecordSize {
		return nil, nil, fmt.Errorf("invalid block header size: %d", len(data))
	}
	record, err := DecodeRecord(data)
	if err != nil {
		return nil, nil, fmt.Errorf("decode block header: %w", err)
	}
	block, ok := record.(*BlockHeaderRecord)
	if !ok {
		return nil, nil, fmt.Errorf("expected block header, got record type %d", record.Type())
	}
	if file != nil && file.FirstEntryID != block.FirstEntryID {
		return nil, nil, fmt.Errorf("file starts at entry %d, first block starts at %d", file.FirstEntryID, block.FirstEntryID)
	}
	return file, block, nil
}

// ValidateBlockHeader checks the requested block identity and its entry
// range against the index, when one is available.
func ValidateBlockHeader(h *BlockHeaderRecord, blockNumber int32, index *IndexRecord) error {
	if h == nil {
		return fmt.Errorf("missing block header")
	}
	if blockNumber < 0 || h.BlockNumber != blockNumber {
		return fmt.Errorf("expected block %d, got %d", blockNumber, h.BlockNumber)
	}
	if index != nil && (index.BlockNumber != blockNumber || index.FirstEntryID != h.FirstEntryID || index.LastEntryID != h.LastEntryID) {
		return fmt.Errorf("block %d entries [%d,%d] disagree with index for block %d [%d,%d]",
			h.BlockNumber, h.FirstEntryID, h.LastEntryID, index.BlockNumber, index.FirstEntryID, index.LastEntryID)
	}
	return nil
}

// DecodeBlockData returns only complete, verified blocks. Payloads reference
// body. Unlike DecodeRecordList, it never returns a partially decoded prefix.
func DecodeBlockData(h *BlockHeaderRecord, body []byte) ([]*DataRecord, error) {
	if h == nil {
		return nil, fmt.Errorf("missing block header")
	}
	if err := VerifyBlockDataIntegrity(h, body); err != nil {
		return nil, fmt.Errorf("block %d: %w", h.BlockNumber, err)
	}
	// Every entry needs at least a record header. Bound the range by the
	// available bytes before adding one or allocating from an on-disk count.
	if h.FirstEntryID < 0 || h.LastEntryID < h.FirstEntryID || h.LastEntryID-h.FirstEntryID >= int64(len(body)/RecordHeaderSize) {
		return nil, fmt.Errorf("invalid entry range [%d,%d] for block %d of %d bytes", h.FirstEntryID, h.LastEntryID, h.BlockNumber, len(body))
	}
	records := make([]*DataRecord, h.LastEntryID-h.FirstEntryID+1)
	for i := range records {
		record, err := DecodeRecord(body)
		if err != nil {
			return nil, fmt.Errorf("block %d record %d: %w", h.BlockNumber, i, err)
		}
		data, ok := record.(*DataRecord)
		if !ok {
			return nil, fmt.Errorf("block %d record %d: unexpected record type %d", h.BlockNumber, i, record.Type())
		}
		records[i] = data
		body = body[RecordHeaderSize+len(data.Payload):]
	}
	if len(body) != 0 {
		return nil, fmt.Errorf("block %d has %d trailing bytes after %d records", h.BlockNumber, len(body), len(records))
	}
	return records, nil
}

// DecodeObjectBlock verifies a complete block object. Only block zero may
// carry a file header. Its version and flags are returned on success.
func DecodeObjectBlock(data []byte, blockNumber int32, index *IndexRecord) (*HeaderRecord, *BlockHeaderRecord, []*DataRecord, error) {
	headerSize := RecordHeaderSize + BlockHeaderRecordSize
	withFileHeader := blockNumber == 0 && len(data) >= RecordHeaderSize && data[4] == HeaderRecordType
	if withFileHeader {
		headerSize += RecordHeaderSize + HeaderRecordSize
	}
	if len(data) < headerSize {
		return nil, nil, nil, fmt.Errorf("block header record not found in block %d: got %d bytes", blockNumber, len(data))
	}
	file, block, err := DecodeBlockHeader(data[:headerSize], withFileHeader)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := ValidateBlockHeader(block, blockNumber, index); err != nil {
		return nil, nil, nil, err
	}
	records, err := DecodeBlockData(block, data[headerSize:])
	if err != nil {
		return nil, nil, nil, err
	}
	return file, block, records, nil
}
