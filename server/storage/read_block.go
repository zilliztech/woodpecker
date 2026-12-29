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

package storage

import (
	"context"
	"fmt"
	"io"
	"sort"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/server/storage/codec"
)

// LocalBlockReader reads one complete block at a time from an inline WAL.
// The caller holds the reader lock and applies entry visibility and LAC limits.
type LocalBlockReader struct {
	Path       string
	ReadAt     func(context.Context, int64, int) ([]byte, error)
	ReadFooter func(context.Context) *codec.FooterRecord
	Footer     *codec.FooterRecord
	Indexes    []*codec.IndexRecord
}

// Read returns a nil index at the end of a finalized WAL.
func (r LocalBlockReader) Read(ctx context.Context, blockID, offset int64) (*codec.HeaderRecord, *codec.IndexRecord, []*codec.DataRecord, error) {
	var index *codec.IndexRecord
	if r.Footer != nil {
		// Usually the block number is also the slice position. Fall back to
		// the file offset for old files with sparse block numbers.
		if blockID >= 0 && blockID < int64(len(r.Indexes)) && r.Indexes[blockID].StartOffset == offset {
			index = r.Indexes[blockID]
		} else {
			n := sort.Search(len(r.Indexes), func(i int) bool { return r.Indexes[i].StartOffset >= offset })
			if n == len(r.Indexes) {
				return nil, nil, nil, nil
			}
			index = r.Indexes[n]
		}
	}

	first := offset == 0
	headersLen := codec.RecordHeaderSize + codec.BlockHeaderRecordSize
	if first {
		headersLen += codec.RecordHeaderSize + codec.HeaderRecordSize
	}
	headers, err := r.ReadAt(ctx, offset, headersLen)
	if err != nil {
		// An active reader commonly reaches the end between appends. No
		// footer probe is needed for a missing or incomplete block header.
		if err == io.EOF && r.Footer == nil {
			return nil, nil, nil, werr.ErrEntryNotFound.WithCauseErrMsg("no record extract")
		}
		return nil, nil, nil, r.readError(err)
	}
	file, header, err := codec.DecodeBlockHeader(headers, first)
	if err == nil && index != nil {
		err = codec.ValidateBlockHeader(header, index.BlockNumber, index)
	}
	if err != nil {
		return nil, nil, nil, werr.ErrFileReaderCorrupted.WithCauseErr(err)
	}

	// A legacy recovery can include trailing bytes in the index size.
	// The declared body must still fit inside the indexed extent.
	if index != nil && int64(codec.RecordHeaderSize+codec.BlockHeaderRecordSize)+int64(header.BlockLength) > int64(index.BlockSize) {
		return nil, nil, nil, werr.ErrFileReaderCorrupted.WithCauseErr(fmt.Errorf("block %d exceeds its indexed size %d", blockID, index.BlockSize))
	}
	body, err := r.ReadAt(ctx, offset+int64(headersLen), int(header.BlockLength))
	if err != nil {
		return nil, nil, nil, r.readError(err)
	}
	records, err := codec.DecodeBlockData(header, body)
	if err != nil {
		logger.Ctx(ctx).Warn("block data integrity verification failed",
			zap.String("filePath", r.Path),
			zap.Int64("blockNumber", blockID),
			zap.Int32("recordBlockNumber", header.BlockNumber),
			zap.Error(err))
		return nil, nil, nil, werr.ErrFileReaderCorrupted.WithCauseErr(err)
	}

	info := &codec.IndexRecord{
		BlockNumber: header.BlockNumber, StartOffset: offset, BlockSize: uint32(headersLen + len(body)),
		FirstEntryID: header.FirstEntryID, LastEntryID: header.LastEntryID,
	}
	return file, info, records, nil
}

func (r LocalBlockReader) readError(err error) error {
	if err == io.EOF {
		if r.Footer != nil {
			return werr.ErrFileReaderCorrupted.WithCauseErr(io.ErrUnexpectedEOF)
		}
		return io.EOF
	}
	return werr.ErrEntryNotFound.WithCauseErr(err)
}

// EmptyBatchError handles a failed block only when the batch has no earlier
// entries to return. A resume can bypass footer discovery and hit the inline
// index or an unindexed torn tail left behind when the segment was finalized.
func (r LocalBlockReader) EmptyBatchError(ctx context.Context, err error, offset, startEntryID int64) error {
	if r.Footer != nil || (err != io.EOF && !werr.ErrFileReaderCorrupted.Is(err)) {
		return err
	}
	if footer := r.ReadFooter(ctx); footer != nil {
		if footer.Version >= 6 && startEntryID > footer.LAC {
			return werr.ErrFileReaderEndOfFile
		}
		if r.pastLastBlock(ctx, footer, offset) {
			// V5 has no LAC. A V6 replica can be short of the final LAC
			// and another replica may still serve the requested entry.
			if footer.Version == 5 {
				return werr.ErrFileReaderEndOfFile
			}
			return werr.ErrEntryNotFound
		}
		if err == io.EOF {
			return werr.ErrFileReaderCorrupted.WithCauseErr(io.ErrUnexpectedEOF)
		}
	}
	if err == io.EOF {
		return werr.ErrEntryNotFound.WithCauseErrMsg("no record extract")
	}
	return err
}

// A torn block can sit before the inline index. Check just the final index
// record, since block numbers can be sparse and TotalBlocks is a count.
func (r LocalBlockReader) pastLastBlock(ctx context.Context, footer *codec.FooterRecord, offset int64) bool {
	if uint64(offset) >= footer.IndexOffset || footer.TotalBlocks == 0 {
		return true
	}
	const size = codec.RecordHeaderSize + codec.IndexRecordSize
	if int64(footer.IndexLength) != int64(footer.TotalBlocks)*size {
		return false
	}
	data, err := r.ReadAt(ctx, int64(footer.IndexOffset)+int64(footer.IndexLength)-size, size)
	if err != nil {
		return false
	}
	rec, err := codec.DecodeRecord(data)
	last, ok := rec.(*codec.IndexRecord)
	return err == nil && ok && last.StartOffset >= 0 && offset-last.StartOffset >= int64(last.BlockSize)
}
