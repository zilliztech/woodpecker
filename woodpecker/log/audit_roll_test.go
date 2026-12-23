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

package log

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/metrics"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_woodpecker/mocks_logstore_client"
	"github.com/zilliztech/woodpecker/mocks/mocks_woodpecker/mocks_segment_handle"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/quorum"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

// The old segment stops admitting writes exactly once. Close any real
// successor so its completion worker and LAC sync goroutine exit.
func newIdleAuditLog(t *testing.T) (*logHandleImpl, *mocks_meta.MetadataProvider) {
	t.Helper()
	h, md := createMockLogHandle(t)
	h.cfg.Woodpecker.Storage.Type = "service"
	h.WritableSegmentId = 0
	h.LastSegmentId.Store(0)
	h.writableRevision = 42
	h.lastRolloverTimeMs.Store(time.Now().Add(-time.Hour).UnixMilli())
	old := mocks_segment_handle.NewSegmentHandle(t)
	h.SegmentHandles[0] = old
	ready := false
	old.EXPECT().GetId(mock.Anything).Return(int64(0)).Maybe()
	old.EXPECT().GetSize(mock.Anything).Return(int64(8)).Maybe()
	old.EXPECT().IsForceRollingReady(mock.Anything).RunAndReturn(func(context.Context) bool { return ready })
	old.EXPECT().SetRollingReady(mock.Anything).Run(func(context.Context) { ready = true }).Return(nil).Once()

	pool := mocks_logstore_client.NewLogStoreClientPool(t)
	h.ClientPool = pool
	replica := mocks_logstore_client.NewLogStoreClient(t)
	pool.EXPECT().GetLogStoreClient(mock.Anything, mock.Anything).Return(replica, nil).Maybe()
	replica.EXPECT().FenceSegment(mock.Anything, mock.Anything, mock.Anything, h.Id, int64(1)).Return(int64(-1), nil).Maybe()
	replica.EXPECT().CompleteSegment(mock.Anything, mock.Anything, mock.Anything, h.Id, int64(1), int64(-1)).Return(int64(-1), nil).Maybe()
	t.Cleanup(func() {
		if next := h.SegmentHandles[1]; next != nil {
			require.NoError(t, next.ForceCompleteAndClose(context.Background()))
		}
	})
	return h, md
}

func TestAuditRollSlowRegion(t *testing.T) {
	for _, order := range []string{"slow first", "slow last"} {
		t.Run(order, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				h, md := newIdleAuditLog(t)
				pools := []config.QuorumBufferPool{{Name: "west", Seeds: []string{"slow"}}, {Name: "east", Seeds: []string{"healthy"}}}
				if order == "slow last" {
					slices.Reverse(pools)
				}
				q := &h.cfg.Woodpecker.Client.Quorum
				q.BufferPools.Set(pools)
				h.writablePools = pools
				q.SelectStrategy.Strategy.Set("cross-region")
				q.SelectStrategy.AffinityMode.Set("soft")
				q.SelectStrategy.Replicas.Set(3)
				pool := mocks_logstore_client.NewLogStoreClientPool(t)
				slow := mocks_logstore_client.NewLogStoreClient(t)
				healthy := mocks_logstore_client.NewLogStoreClient(t)
				pool.EXPECT().GetLogStoreClient(mock.Anything, "slow").Return(slow, nil)
				pool.EXPECT().GetLogStoreClient(mock.Anything, "healthy").Return(healthy, nil)
				slow.EXPECT().SelectNodes(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ proto.StrategyType, _ proto.AffinityMode, _ []*proto.NodeFilter) ([]*proto.NodeMeta, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				})
				// A healthy region can supply the entire quorum but always ranks
				// the same nodes first, including on the second request.
				healthy.EXPECT().SelectNodes(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ proto.StrategyType, _ proto.AffinityMode, filters []*proto.NodeFilter) ([]*proto.NodeMeta, error) {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					var nodes []*proto.NodeMeta
					for _, node := range []string{"a", "b", "c"} {
						if !slices.Contains(filters[0].ExcludeEndpoints, node) && len(nodes) < int(filters[0].Limit) {
							nodes = append(nodes, &proto.NodeMeta{Endpoint: node})
						}
					}
					return nodes, nil
				})
				discovery, err := quorum.NewQuorumDiscovery(ctx, q, pool)
				require.NoError(t, err)
				h.selectQuorumFunc = discovery.SelectQuorum
				md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.Anything).Return(nil).Once()
				start := time.Now()
				require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
				require.Equal(t, int64(1), h.WritableSegmentId)
				require.Less(t, time.Since(start), 2*time.Second)
				require.ElementsMatch(t, []string{"a", "b", "c"}, h.SegmentHandles[1].GetMetadata(ctx).Metadata.Quorum.Nodes)
			})
		})
	}
}

// Only a revision published by the same handle can authorize a retry
// when the predecessor has changed between audit ticks.
type auditTestPublisher struct {
	segment.SegmentHandle
	revision int64
}

func (p auditTestPublisher) PublishedRollRevision() int64 { return p.revision }

func TestAuditRollRetriesSuccessor(t *testing.T) {
	for _, tc := range []string{"next audit", "append wins", "takeover", "newer revision", "own completion"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			h, md := newIdleAuditLog(t)
			counter := metrics.WpSegmentRolledTotal.WithLabelValues(h.logNs, "1", segment.RollReasonInterval)
			before := testutil.ToFloat64(counter)
			create := func(revision int64) *mocks_meta.MetadataProvider_StoreSegmentMetadata_Call {
				return md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.MatchedBy(func(m *meta.SegmentMeta) bool {
					return m.Metadata.SegNo == 1 && m.PredecessorRevision == revision
				}))
			}
			publisher := &auditTestPublisher{SegmentHandle: h.SegmentHandles[0]}
			h.SegmentHandles[0] = publisher
			create(42).Return(werr.ErrMetadataCreateSegment.WithCauseErr(context.DeadlineExceeded)).Once()
			require.ErrorIs(t, h.RollWritableSegmentIfDue(ctx, nil), werr.ErrMetadataCreateSegment)
			require.Equal(t, int64(0), h.WritableSegmentId)
			require.Equal(t, before, testutil.ToFloat64(counter))
			if tc == "takeover" || tc == "newer revision" {
				if tc == "takeover" {
					create(42).Return(werr.ErrMetadataSegmentAlreadyExists).Once()
				} else {
					create(42).Return(werr.ErrMetadataRevisionInvalid).Once()
				}
				notified := false
				err := h.RollWritableSegmentIfDue(ctx, func(context.Context, string) { notified = true })
				require.ErrorIs(t, err, werr.ErrLogWriterLockLost)
				require.True(t, notified)
				require.Equal(t, int64(0), h.WritableSegmentId)
				require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
				return
			}
			if tc == "own completion" {
				publisher.revision = 43
				create(42).Return(werr.ErrMetadataRevisionInvalid).Once()
				create(43).Return(nil).Once()
			} else {
				create(42).Return(nil).Once()
			}
			if tc == "append wins" {
				_, err := h.GetOrCreateWritableSegmentHandle(ctx, nil)
				require.NoError(t, err)
			}
			require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
			require.Equal(t, int64(1), h.WritableSegmentId)
			require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
			require.Equal(t, before+1, testutil.ToFloat64(counter))
		})
	}
}
