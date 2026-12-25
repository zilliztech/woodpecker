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
// See the license texts for the specific language governing permissions and
// limitations under the licenses.

package readerindex

import "github.com/zilliztech/woodpecker/server/storage/codec"

// MergeSorted merges sorted, unique block discoveries into existing indexes.
// Sequential scans discover each block once in order, so no additional sort or deduplication is needed.
// Existing records win when both lists contain the same block number.
func MergeSorted(existing, discovered []*codec.IndexRecord) []*codec.IndexRecord {
	if len(discovered) == 0 {
		return existing
	}
	if len(existing) == 0 {
		return append([]*codec.IndexRecord(nil), discovered...)
	}

	lastExistingBlockNumber := existing[len(existing)-1].BlockNumber
	if discovered[0].BlockNumber >= lastExistingBlockNumber {
		for _, index := range discovered {
			if index.BlockNumber > lastExistingBlockNumber {
				existing = append(existing, index)
				lastExistingBlockNumber = index.BlockNumber
			}
		}
		return existing
	}

	merged := make([]*codec.IndexRecord, 0, len(existing)+len(discovered))
	existingIndex, discoveredIndex := 0, 0
	for existingIndex < len(existing) && discoveredIndex < len(discovered) {
		oldIndex := existing[existingIndex]
		newIndex := discovered[discoveredIndex]
		switch {
		case oldIndex.BlockNumber < newIndex.BlockNumber:
			merged = append(merged, oldIndex)
			existingIndex++
		case oldIndex.BlockNumber > newIndex.BlockNumber:
			merged = append(merged, newIndex)
			discoveredIndex++
		default:
			merged = append(merged, oldIndex)
			existingIndex++
			discoveredIndex++
		}
	}
	merged = append(merged, existing[existingIndex:]...)
	merged = append(merged, discovered[discoveredIndex:]...)
	return merged
}

// StartPosition resolves an entry using the index, or the indexed tail for an active file.
// A false result means no start position could be determined.
func StartPosition(indexes []*codec.IndexRecord, entryID int64, incomplete bool) (int64, int64, bool, error) {
	index, err := codec.SearchBlock(indexes, entryID)
	if err != nil {
		return 0, 0, false, err
	}
	if index != nil {
		return int64(index.BlockNumber), index.StartOffset, true, nil
	}

	if incomplete && len(indexes) > 0 {
		lastIndex := indexes[len(indexes)-1]
		if entryID > lastIndex.LastEntryID {
			return int64(lastIndex.BlockNumber) + 1,
				lastIndex.StartOffset + int64(lastIndex.BlockSize), true, nil
		}
	}
	return 0, 0, false, nil
}
