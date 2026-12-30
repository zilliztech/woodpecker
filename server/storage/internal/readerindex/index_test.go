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

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/server/storage/codec"
)

func TestMergeSortedSkipsOverlappingBlocks(t *testing.T) {
	existingBlockZero := &codec.IndexRecord{BlockNumber: 0}
	existingBlockThree := &codec.IndexRecord{BlockNumber: 3}
	got := MergeSorted(
		[]*codec.IndexRecord{existingBlockZero, existingBlockThree},
		[]*codec.IndexRecord{
			{BlockNumber: 2},
			{BlockNumber: 3},
			{BlockNumber: 4},
		},
	)

	require.Equal(t, []int32{0, 2, 3, 4}, []int32{
		got[0].BlockNumber, got[1].BlockNumber, got[2].BlockNumber, got[3].BlockNumber,
	})
	require.Same(t, existingBlockZero, got[0])
	require.Same(t, existingBlockThree, got[2])
}

func TestMergeSortedExtendsOverlappingTail(t *testing.T) {
	lastExisting := &codec.IndexRecord{BlockNumber: 1}
	got := MergeSorted(
		[]*codec.IndexRecord{{BlockNumber: 0}, lastExisting},
		[]*codec.IndexRecord{{BlockNumber: 1}, {BlockNumber: 2}},
	)
	require.Len(t, got, 3)
	require.Same(t, lastExisting, got[1])
	require.Equal(t, int32(2), got[2].BlockNumber)
}

func TestStartPosition(t *testing.T) {
	indexes := []*codec.IndexRecord{
		{BlockNumber: 0, StartOffset: 10, BlockSize: 20, FirstEntryID: 0, LastEntryID: 9},
		{BlockNumber: 1, StartOffset: 30, BlockSize: 25, FirstEntryID: 20, LastEntryID: 29},
	}

	blockID, offset, found, err := StartPosition(indexes, 22, true)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(1), blockID)
	require.Equal(t, int64(30), offset)

	blockID, offset, found, err = StartPosition(indexes, 30, true)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(2), blockID)
	require.Equal(t, int64(55), offset)

	_, _, found, err = StartPosition(indexes, 15, true)
	require.NoError(t, err)
	require.False(t, found)

	blockID, offset, found, err = StartPosition(indexes, 22, false)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(1), blockID)
	require.Equal(t, int64(30), offset)

	_, _, found, err = StartPosition(indexes, 30, false)
	require.NoError(t, err)
	require.False(t, found)

	_, _, found, err = StartPosition(nil, 0, true)
	require.NoError(t, err)
	require.False(t, found)
}
