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
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_woodpecker/mocks_segment_handle"
	"github.com/zilliztech/woodpecker/proto"
)

func TestLogHandle_SeedSwitchSnapshot(t *testing.T) {
	l, md := createMockLogHandle(t)
	l.cfg.Woodpecker.Storage.Type = "service"
	pools := []config.QuorumBufferPool{{Name: "region", Seeds: []string{"a", "b"}}}
	l.cfg.Woodpecker.Client.Quorum.BufferPools.WithSource(func() ([]config.QuorumBufferPool, bool) {
		return pools, true
	})
	ctx := t.Context()
	// With nothing open, the auditor must not even attempt discovery.
	calls := 0
	selectQuorum := l.selectQuorumFunc
	l.selectQuorumFunc = func(ctx context.Context) (*proto.QuorumInfo, error) {
		calls++
		return selectQuorum(ctx)
	}
	require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
	require.Zero(t, calls)
	md.EXPECT().StoreSegmentMetadata(mock.Anything, "test-log", int64(1), mock.Anything).Return(nil).Once()
	empty, err := l.GetOrCreateWritableSegmentHandle(ctx, nil)
	require.NoError(t, err)
	require.Zero(t, empty.GetSize(ctx))

	// The source may reuse its slices between calls. The current segment must
	// retain the values it used at selection time, even on the first tick.
	pools[0].Seeds[0] = "c"
	require.Equal(t, "a", l.writablePools[0].Seeds[0])
	pools[0].Seeds = []string{"b", "a", "a"}
	l.lastRolloverTimeMs.Store(time.Now().Add(-time.Hour).UnixMilli())
	require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
	require.Same(t, empty, l.GetCurrentWritableSegmentHandle(ctx))
	require.Equal(t, 1, calls)
}

func TestLogHandle_SeedSwitchRetry(t *testing.T) {
	ctx := t.Context()
	l, md := createMockLogHandle(t)
	l.cfg.Woodpecker.Storage.Type = "service"
	l.cfg.Woodpecker.Client.Quorum.BufferPools.Set([]config.QuorumBufferPool{{Seeds: []string{"new"}}})
	l.writablePools = []config.QuorumBufferPool{{Seeds: []string{"a"}}}
	l.WritableSegmentId = 0
	current := mocks_segment_handle.NewSegmentHandle(t)
	l.SegmentHandles[0] = current
	current.EXPECT().IsForceRollingReady(mock.Anything).Return(false)
	current.EXPECT().GetId(mock.Anything).Return(int64(0))
	current.EXPECT().GetSize(mock.Anything).Return(int64(512))
	current.EXPECT().GetBlocksCount(mock.Anything).Return(int64(1))
	l.lastRolloverTimeMs.Store(time.Now().UnixMilli())
	calls := 0
	l.selectQuorumFunc = func(ctx context.Context) (*proto.QuorumInfo, error) {
		calls++
		_, bounded := ctx.Deadline()
		require.True(t, bounded)
		require.True(t, l.TryLock(), "discovery must leave the log unlocked")
		l.Unlock()
		if calls == 1 {
			return nil, context.DeadlineExceeded
		}
		return &proto.QuorumInfo{Nodes: []string{"new-replica"}, Es: 1, Wq: 1, Aq: 1}, nil
	}
	require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
	writable, err := l.GetOrCreateWritableSegmentHandle(ctx, nil)
	require.NoError(t, err)
	require.Same(t, current, writable)
	require.Equal(t, "a", l.writablePools[0].Seeds[0])
	current.EXPECT().SetRollingReady(mock.Anything).Return(nil).Once()
	md.EXPECT().StoreSegmentMetadata(mock.Anything, "test-log", int64(1), mock.MatchedBy(func(m *meta.SegmentMeta) bool {
		return m.Metadata.SegNo == 1 && m.Metadata.Quorum.Nodes[0] == "new-replica"
	})).Return(nil).Once()
	require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, int64(1), l.WritableSegmentId)
	require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, 2, calls, "one failed attempt, one successful selection, no second lookup or repeat roll")
}

func TestLogHandle_SeedSwitchDiscardsStaleSelection(t *testing.T) {
	for _, change := range []string{"revert", "supersede", "concurrent roll", "cancel"} {
		t.Run(change, func(t *testing.T) {
			l, _ := createMockLogHandle(t)
			l.cfg.Woodpecker.Storage.Type = "service"
			l.writablePools = []config.QuorumBufferPool{{Seeds: []string{"a"}}}
			l.lastRolloverTimeMs.Store(time.Now().UnixMilli())
			current := mocks_segment_handle.NewSegmentHandle(t)
			l.WritableSegmentId = 0
			l.SegmentHandles[0] = current
			current.EXPECT().IsForceRollingReady(mock.Anything).Return(false)
			seed := "b"
			l.cfg.Woodpecker.Client.Quorum.BufferPools.WithSource(func() ([]config.QuorumBufferPool, bool) {
				return []config.QuorumBufferPool{{Seeds: []string{seed}}}, true
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			selected := false
			l.selectQuorumFunc = func(context.Context) (*proto.QuorumInfo, error) {
				selected = true
				switch change {
				case "revert":
					seed = "a"
				case "supersede":
					seed = "c"
				case "concurrent roll":
					l.Lock()
					l.WritableSegmentId = 1
					next := mocks_segment_handle.NewSegmentHandle(t)
					next.EXPECT().IsForceRollingReady(mock.Anything).Return(false).Maybe()
					l.SegmentHandles[1] = next
					l.Unlock()
				case "cancel":
					cancel()
				}
				return &proto.QuorumInfo{Nodes: []string{"b1", "b2", "b3"}}, nil
			}
			// No SetRollingReady or StoreSegmentMetadata calls are allowed.
			require.NoError(t, l.RollWritableSegmentIfDue(ctx, nil))
			require.True(t, selected)
		})
	}
}

func TestLogHandle_SeedSwitchBusyAfterInterval(t *testing.T) {
	l, _ := createMockLogHandle(t)
	l.cfg.Woodpecker.Storage.Type = "service"
	l.cfg.Woodpecker.Client.Quorum.BufferPools.Set([]config.QuorumBufferPool{{Seeds: []string{"b"}}})
	l.writablePools = []config.QuorumBufferPool{{Seeds: []string{"a"}}}
	l.WritableSegmentId = 1
	l.SegmentHandles[1] = mocks_segment_handle.NewSegmentHandle(t)
	l.lastRolloverTimeMs.Store(time.Now().Add(-time.Hour).UnixMilli())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l.Lock()
	done := make(chan error, 1)
	go func() { done <- l.RollWritableSegmentIfDue(ctx, nil) }()
	select {
	case err := <-done:
		l.Unlock()
		require.NoError(t, err)
	case <-time.After(time.Second):
		cancel()
		l.Unlock()
		<-done
		t.Fatal("a busy audit must not fall through to interval rolling")
	}
}

func TestAuditRollRetryUsesCurrentSeeds(t *testing.T) {
	h, md := newIdleAuditLog(t)
	ctx := t.Context()
	h.writablePools = []config.QuorumBufferPool{{Seeds: []string{"original"}}}
	q := &h.cfg.Woodpecker.Client.Quorum
	q.BufferPools.Set([]config.QuorumBufferPool{{Seeds: []string{"new"}}})
	md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.Anything).Return(werr.ErrMetadataCreateSegment).Once()
	require.ErrorIs(t, h.RollWritableSegmentIfDue(ctx, nil), werr.ErrMetadataCreateSegment)

	// A second switch during rediscovery makes this attempt stale too.
	h.selectQuorumFunc = func(context.Context) (*proto.QuorumInfo, error) {
		q.BufferPools.Set([]config.QuorumBufferPool{{Seeds: []string{"latest"}}})
		return &proto.QuorumInfo{Nodes: []string{"stale"}}, nil
	}
	require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, int64(0), h.WritableSegmentId)
	h.selectQuorumFunc = func(context.Context) (*proto.QuorumInfo, error) {
		return &proto.QuorumInfo{Nodes: []string{"latest"}, Es: 1, Wq: 1, Aq: 1}, nil
	}
	md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.Anything).Return(nil).Once()
	require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, int64(1), h.WritableSegmentId)
	require.Equal(t, q.BufferPools.Get(), h.writablePools)
	require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
}

func TestSeedSwitchAfterAmbiguousCreate(t *testing.T) {
	h, md := newIdleAuditLog(t)
	ctx := t.Context()
	pools := &h.cfg.Woodpecker.Client.Quorum.BufferPools
	original := []config.QuorumBufferPool{{Seeds: []string{"first"}}}
	pools.Set(original)
	var committed *proto.SegmentMetadata
	md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.Anything).
		Run(func(_ context.Context, _ string, _ int64, seg *meta.SegmentMeta) {
			committed = seg.Metadata.CloneVT()
		}).Return(werr.ErrMetadataCreateSegment).Once()
	require.ErrorIs(t, h.RollWritableSegmentIfDue(ctx, nil), werr.ErrMetadataCreateSegment)

	// The retry selects from another cluster, but the store reports the
	// original create was already committed. The second switch is still due.
	pools.Set([]config.QuorumBufferPool{{Seeds: []string{"second"}}})
	h.selectQuorumFunc = func(context.Context) (*proto.QuorumInfo, error) {
		return &proto.QuorumInfo{Nodes: []string{"other"}, Es: 1, Wq: 1, Aq: 1}, nil
	}
	md.EXPECT().StoreSegmentMetadata(mock.Anything, h.Name, h.Id, mock.Anything).
		Run(func(_ context.Context, _ string, _ int64, seg *meta.SegmentMeta) {
			seg.Metadata = committed
			seg.Revision = 44
		}).Return(nil).Once()
	require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, original, h.writablePools)
	require.Equal(t, int64(44), h.writableRevision)
	checked := false
	h.selectQuorumFunc = func(context.Context) (*proto.QuorumInfo, error) {
		checked = true
		return nil, werr.ErrServiceInsufficientQuorum
	}
	require.NoError(t, h.RollWritableSegmentIfDue(ctx, nil))
	require.True(t, checked)
}
