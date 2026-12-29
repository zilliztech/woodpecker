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
	"math"
)

// LastEntryID returns the local end of a contiguous block index, independent
// of the completion target a service replica may have recorded in its footer.
func LastEntryID(indexes []*IndexRecord) int64 {
	if len(indexes) == 0 {
		return -1
	}
	return indexes[len(indexes)-1].LastEntryID
}

// BlocksEnd is the exclusive end of the indexed data. A torn write can leave
// unindexed bytes between this position and the inline index.
func BlocksEnd(indexes []*IndexRecord) int64 {
	if len(indexes) == 0 {
		return RecordHeaderSize + HeaderRecordSize
	}
	last := indexes[len(indexes)-1]
	return last.StartOffset + int64(last.BlockSize)
}

// ScanLocalBlocks returns the complete prefix of a local WAL and the reason
// scanning stopped, if any. An error never invalidates earlier complete blocks.
func ScanLocalBlocks(data []byte) (*HeaderRecord, []*IndexRecord, error) {
	rec, err := DecodeRecord(data)
	if err != nil {
		return nil, nil, err
	}
	header, ok := rec.(*HeaderRecord)
	if !ok {
		return nil, nil, fmt.Errorf("expected file header, got record type %d", rec.Type())
	}

	var indexes []*IndexRecord
	var legacy *IndexRecord
	next := header.FirstEntryID
	offset := RecordHeaderSize + HeaderRecordSize
	for offset < len(data) {
		rec, err := DecodeRecord(data[offset:])
		if err != nil {
			return header, indexes, err
		}
		switch h := rec.(type) {
		case *BlockHeaderRecord:
			if h.FirstEntryID != next {
				return header, indexes, fmt.Errorf("block %d starts at entry %d, expected %d", h.BlockNumber, h.FirstEntryID, next)
			}
			start := offset + RecordHeaderSize + BlockHeaderRecordSize
			if int64(h.BlockLength) > int64(len(data)-start) {
				return header, indexes, fmt.Errorf("incomplete block %d: expected %d bytes, got %d", h.BlockNumber, h.BlockLength, len(data)-start)
			}
			end := start + int(h.BlockLength)
			if err := verifyLocalBlock(h, data[start:end]); err != nil {
				return header, indexes, err
			}
			indexes = append(indexes, &IndexRecord{
				BlockNumber:  h.BlockNumber,
				StartOffset:  int64(offset),
				BlockSize:    uint32(end - offset),
				FirstEntryID: h.FirstEntryID,
				LastEntryID:  h.LastEntryID,
			})
			offset = end
			next = h.LastEntryID + 1
		case *DataRecord:
			// Older files can start with loose records. Never treat data
			// trailing a framed block as a continuation of that block.
			if len(indexes) == 0 {
				legacy = &IndexRecord{StartOffset: int64(offset), FirstEntryID: next}
				indexes = append(indexes, legacy)
			}
			if indexes[len(indexes)-1] != legacy {
				return header, indexes, fmt.Errorf("unexpected data record after block")
			}
			offset += RecordHeaderSize + len(h.Payload)
			legacy.BlockSize = uint32(offset - int(legacy.StartOffset))
			legacy.LastEntryID = next
			next++
		default:
			return header, indexes, fmt.Errorf("unexpected record type %d", rec.Type())
		}
	}
	return header, indexes, nil
}

func verifyLocalBlock(header *BlockHeaderRecord, body []byte) error {
	if err := VerifyBlockDataIntegrity(header, body); err != nil {
		return err
	}
	if header.FirstEntryID < 0 || header.LastEntryID < header.FirstEntryID || uint64(len(body))+RecordHeaderSize+BlockHeaderRecordSize > math.MaxUint32 {
		return fmt.Errorf("invalid block %d size or entry range", header.BlockNumber)
	}
	return verifyLocalRecords(header.FirstEntryID, header.LastEntryID, body)
}

func verifyLocalRecords(first, last int64, body []byte) error {
	records := InspectRecords(body)
	if records.Stopped || records.Records != records.DataRecords || records.DataRecords == 0 || int64(records.DataRecords)-1 != last-first {
		return fmt.Errorf("invalid records for entries [%d,%d]: decoded %d data records (%s)", first, last, records.DataRecords, records.StopReason)
	}
	return nil
}

// VerifiedLocalTail checks the data behind the final inline index. Older
// recovery code could write a valid index CRC for a header-only block or
// for just the first few records of a torn block. A normal reopen reads only
// the last block. Never treat a storage I/O failure as a shorter log.
func VerifiedLocalTail(r io.ReaderAt, indexes []*IndexRecord, indexOffset int64) ([]*IndexRecord, error) {
	for len(indexes) > 0 {
		last := indexes[len(indexes)-1]
		if last.StartOffset < RecordHeaderSize+HeaderRecordSize || last.StartOffset > indexOffset || int64(last.BlockSize) > indexOffset-last.StartOffset {
			return nil, fmt.Errorf("block %d outside data section", last.BlockNumber)
		}
		buf := make([]byte, last.BlockSize)
		if _, err := r.ReadAt(buf, last.StartOffset); err != nil {
			return nil, fmt.Errorf("read indexed block %d: %w", last.BlockNumber, err)
		}
		if validIndexedBlock(last, buf, len(indexes) == 1) {
			break
		}
		indexes = indexes[:len(indexes)-1]
	}
	return indexes, nil
}

func validIndexedBlock(index *IndexRecord, buf []byte, onlyBlock bool) bool {
	rec, err := DecodeRecord(buf)
	if err != nil {
		return false
	}
	switch h := rec.(type) {
	case *DataRecord:
		return onlyBlock && verifyLocalRecords(index.FirstEntryID, index.LastEntryID, buf) == nil
	case *BlockHeaderRecord:
		if index.BlockNumber != h.BlockNumber || index.FirstEntryID != h.FirstEntryID || index.LastEntryID != h.LastEntryID {
			return false
		}
		// Older LocalFS recovery could include bytes from a partial index
		// in BlockSize. Use the block's own extent, bounded by the index.
		size := int64(RecordHeaderSize+BlockHeaderRecordSize) + int64(h.BlockLength)
		if size > int64(len(buf)) || verifyLocalBlock(h, buf[RecordHeaderSize+BlockHeaderRecordSize:size]) != nil {
			return false
		}
		index.BlockSize = uint32(size)
		return true
	default:
		return false
	}
}
