// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package segment

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/proto"
)

// Another opener pins 0 and writes the footers after this handle was cached.
// With one short replica offline the physical Fence replies [0, 1] suggest 1.
// Only the persisted decision allows this handle to complete at 0.
func TestCompletionTargetRefreshesStaleHandle(t *testing.T) {
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.Type = "service"
	md := newCompletionMetadata(t, cfg)
	for i, tc := range []struct {
		name   string
		change func(*proto.SegmentMetadata)
	}{
		{"pinned zero", nil},
		{"different quorum", func(m *proto.SegmentMetadata) { m.Quorum.Nodes[2] = "replacement" }},
		{"already completed", func(m *proto.SegmentMetadata) {
			m.State = proto.SegmentState_Completed
			m.LastEntryId = 0
			m.CompletionTargetLac = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			zero := int64(0)
			var completed atomic.Int32
			replica := func(tail int64) *quorumFastClient {
				return &quorumFastClient{
					finalizedLAC: &zero,
					fence:        func(context.Context) (int64, error) { return tail, nil },
					complete: func(_ context.Context, lac int64) (int64, error) {
						completed.Add(1)
						if lac != zero {
							return -1, werr.ErrInvalidLACAlignment
						}
						return tail, nil
					},
				}
			}
			offline := &quorumFastClient{
				fence:    func(context.Context) (int64, error) { return -1, errors.New("offline") },
				complete: func(context.Context, int64) (int64, error) { return -1, errors.New("offline") },
			}
			h, q := newQuorumFastHandle([]*quorumFastClient{replica(0), offline, replica(1)}, "service")
			initial := &meta.SegmentMeta{Metadata: &proto.SegmentMetadata{
				SegNo: int64(i), State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q,
			}}
			require.NoError(t, md.StoreSegmentMetadata(ctx, "testLog", 1, initial))
			stale := NewSegmentHandle(ctx, 1, "testLog", initial, md, h.ClientPool, cfg, false, nil)
			winner := &meta.SegmentMeta{Metadata: initial.Metadata.CloneVT(), Revision: initial.Revision}
			winner.Metadata.CompletionTargetLac = &zero
			if tc.change != nil {
				tc.change(winner.Metadata)
			}
			require.NoError(t, md.UpdateSegmentMetadata(ctx, "testLog", 1, winner, proto.SegmentState_Active))

			lac, openErr := stale.FenceAndComplete(ctx)
			after, err := md.GetSegmentMetadata(ctx, "testLog", int64(i))
			require.NoError(t, err)
			if tc.change != nil {
				require.ErrorIs(t, openErr, werr.ErrMetadataRevisionInvalid)
				require.Zero(t, completed.Load())
				require.Equal(t, winner.Revision, after.Revision)
				return
			}
			require.NoError(t, openErr)
			require.Equal(t, zero, lac)
			require.EqualValues(t, 2, completed.Load())
			require.Equal(t, proto.SegmentState_Completed, after.Metadata.State)
			require.Equal(t, zero, after.Metadata.LastEntryId)
			require.Nil(t, after.Metadata.CompletionTargetLac)
		})
	}
}
