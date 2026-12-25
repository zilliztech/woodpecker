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
	"net/url"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_objectstorage"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/stagedstorage"
)

func newCompletionMetadata(t *testing.T, cfg *config.Configuration) meta.MetadataProvider {
	t.Helper()
	u := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	ec := embed.NewConfig()
	ec.Dir, ec.LogLevel = t.TempDir(), "error"
	ec.ListenClientUrls, ec.AdvertiseClientUrls = []url.URL{u}, []url.URL{u}
	ec.ListenPeerUrls, ec.AdvertisePeerUrls = []url.URL{u}, []url.URL{u}
	ec.InitialCluster = ec.Name + "=" + u.String()
	server, err := embed.StartEtcd(ec)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		t.Fatal("test etcd did not become ready")
	}
	cli := v3client.New(server.Server)
	t.Cleanup(func() { _ = cli.Close() })
	md := meta.NewMetadataProvider(t.Context(), cli, cfg)
	require.NoError(t, md.InitIfNecessary(t.Context()))
	require.NoError(t, md.CreateLog(t.Context(), "testLog"))
	return md
}

func TestCompletionTargetSurvivesReopen(t *testing.T) {
	ctx := t.Context()
	cfg, err := config.NewConfiguration()
	require.NoError(t, err)
	cfg.Woodpecker.Storage.Type = "service"
	cfg.Woodpecker.Storage.RootPath = os.TempDir()
	md := newCompletionMetadata(t, cfg)
	store := mocks_objectstorage.NewObjectStorage(t)
	var clients []*quorumFastClient
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	var writers []*stagedstorage.StagedFileWriter
	for i, tail := range []int64{-1, 1, 0} {
		w, err := stagedstorage.NewStagedFileWriter(ctx, "bucket", "root", dirs[i], 1, 0, store, cfg)
		require.NoError(t, err)
		defer w.Close(ctx)
		writers = append(writers, w)
		for id := int64(0); id <= tail; id++ {
			_, err := w.WriteDataAsync(ctx, id, []byte("entry"), nil)
			require.NoError(t, err)
		}
		clients = append(clients, &quorumFastClient{fence: w.Fence, complete: w.Finalize})
	}
	// Only [1, 0] answer Fence. The only covering replica goes offline
	// before Complete. Both shorter replicas now have immutable footers.
	clients[0].fence = func(ctx context.Context) (int64, error) {
		_, _ = writers[0].Fence(ctx)
		return -1, errors.New("fence reply lost")
	}
	clients[1].complete = func(context.Context, int64) (int64, error) {
		return -1, errors.New("offline")
	}
	h, q := newQuorumFastHandle(clients, "service")
	initial := &meta.SegmentMeta{Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}}
	require.NoError(t, md.StoreSegmentMetadata(ctx, "testLog", 1, initial))
	first := NewSegmentHandle(ctx, 1, "testLog", initial, md, h.ClientPool, cfg, false, nil)
	_, err = first.FenceAndComplete(ctx)
	require.ErrorIs(t, err, werr.ErrSegmentNoQualifiedReplica)
	active, err := md.GetSegmentMetadata(ctx, "testLog", 0)
	require.NoError(t, err)
	require.Equal(t, proto.SegmentState_Active, active.Metadata.State)
	require.EqualValues(t, -1, active.Metadata.LastEntryId)
	require.EqualValues(t, 1, active.Metadata.GetCompletionTargetLac())
	for _, i := range []int{0, 2} {
		require.NotNil(t, writers[i].GetRecoveredFooter())
		require.EqualValues(t, 1, writers[i].GetRecoveredFooter().LAC)
	}

	// Restart the covering replica from its local data. All three Fence
	// replies now select 0, but retrying at 0 would split the footers.
	require.NoError(t, writers[1].Close(ctx))
	recovered, err := stagedstorage.NewStagedFileWriterWithMode(ctx, "bucket", "root", dirs[1], 1, 0, store, cfg, true)
	require.NoError(t, err)
	defer recovered.Close(ctx)
	fresh, _ := newQuorumFastHandle([]*quorumFastClient{
		{fence: writers[0].Fence, complete: writers[0].Finalize},
		{fence: recovered.Fence, complete: recovered.Finalize},
		{fence: writers[2].Fence, complete: writers[2].Finalize},
	}, "service")
	second := NewSegmentHandle(ctx, 1, "testLog", active, md, fresh.ClientPool, cfg, false, nil)
	lac, err := second.FenceAndComplete(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, lac)
	require.NotNil(t, recovered.GetRecoveredFooter())
	require.EqualValues(t, 1, recovered.GetRecoveredFooter().LAC)
	completed, err := md.GetSegmentMetadata(ctx, "testLog", 0)
	require.NoError(t, err)
	require.Equal(t, proto.SegmentState_Completed, completed.Metadata.State)
	require.EqualValues(t, 1, completed.Metadata.LastEntryId)
	require.Nil(t, completed.Metadata.CompletionTargetLac)
}

func TestCompletionManagerPublishesPinnedEmptySegment(t *testing.T) {
	s, c := newTestSegmentForCompletion(t)
	s.cfg.Woodpecker.Storage.Type = "service"
	md := mocks_meta.NewMetadataProvider(t)
	s.metadata = md
	expectCompletionTarget(md, s, -1)
	c.EXPECT().FenceSegment(mock.Anything, mock.Anything, mock.Anything, s.logId, s.segmentId).Return(storage.FenceResult{LastEntryID: -1, Durable: true}, nil).Once()
	c.EXPECT().CompleteSegment(mock.Anything, mock.Anything, mock.Anything, s.logId, s.segmentId, int64(-1)).Return(-1, nil).Once()
	md.EXPECT().UpdateSegmentMetadata(mock.Anything, s.logName, s.logId, mock.MatchedBy(func(m *meta.SegmentMeta) bool {
		return m.Revision == 2 && m.Metadata.State == proto.SegmentState_Completed && m.Metadata.LastEntryId == -1 && m.Metadata.CompletionTargetLac == nil
	}), proto.SegmentState_Active).Return(nil).Once()
	s.completionMgr.TriggerCompletion()
	require.NoError(t, s.completionMgr.WaitForCompletion())
	require.Equal(t, proto.SegmentState_Completed, s.segmentMetaCache.Load().Metadata.State)
}

// Simulate a lost reply after a successful CAS. A stale retry now sees a
// higher Fence result and must adopt the existing decision before Complete.
func TestCompletionTargetLostReply(t *testing.T) {
	ctx := t.Context()
	md := mocks_meta.NewMetadataProvider(t)
	targets := make(chan int64, 3)
	var clients []*quorumFastClient
	for _, tail := range []int64{-1, 0, 1} {
		clients = append(clients, &quorumFastClient{
			fence: func(context.Context) (int64, error) { return tail, nil },
			complete: func(_ context.Context, lac int64) (int64, error) {
				targets <- lac
				return tail, nil
			},
		})
	}
	h, q := newQuorumFastHandle(clients, "service")
	h.metadata, h.quorumInfo = md, q
	initial := &meta.SegmentMeta{Revision: 1, Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}}
	h.segmentMetaCache.Store(initial)
	winner := &meta.SegmentMeta{Revision: 2, Metadata: initial.Metadata.CloneVT()}
	zero := int64(0)
	winner.Metadata.CompletionTargetLac = &zero
	md.EXPECT().UpdateSegmentMetadata(mock.Anything, h.logName, h.logId, mock.Anything, proto.SegmentState_Active).
		Return(context.DeadlineExceeded).Once()
	_, err := h.FenceAndComplete(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, initial.Metadata.CompletionTargetLac)
	require.EqualValues(t, -1, h.confirmedLAC())
	require.Empty(t, targets)
	clients[0].fence = func(context.Context) (int64, error) { return -1, errors.New("offline") }
	md.EXPECT().UpdateSegmentMetadata(mock.Anything, h.logName, h.logId, mock.Anything, proto.SegmentState_Active).
		Return(werr.ErrMetadataRevisionInvalid).Once()
	md.EXPECT().GetSegmentMetadata(mock.Anything, h.logName, h.segmentId).Return(winner, nil).Once()
	lac, err := h.Complete(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 0, lac)
	require.Equal(t, winner.Revision, h.segmentMetaCache.Load().Revision)
	require.Len(t, targets, 3)
	for range clients {
		require.EqualValues(t, 0, <-targets)
	}
}

func TestCompletionTargetFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		state     proto.SegmentState
		confirmed int64
		want      error
	}{
		{"concurrent completion", proto.SegmentState_Completed, -1, werr.ErrMetadataRevisionInvalid},
		{"target behind confirmed entries", proto.SegmentState_Active, 1, werr.ErrInvalidLACAlignment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &quorumFastClient{
				fence: func(context.Context) (int64, error) { return 1, nil },
				complete: func(context.Context, int64) (int64, error) {
					t.Error("unexpected Complete after a conflicting decision")
					return -1, errors.New("unexpected Complete")
				},
			}
			h, q := newQuorumFastHandle([]*quorumFastClient{c}, "service")
			md := mocks_meta.NewMetadataProvider(t)
			h.metadata, h.quorumInfo = md, q
			h.finalLAC.Store(tc.confirmed)
			initial := &meta.SegmentMeta{Revision: 1, Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}}
			h.segmentMetaCache.Store(initial)
			winner := &meta.SegmentMeta{Revision: 2, Metadata: initial.Metadata.CloneVT()}
			winner.Metadata.State = tc.state
			if tc.state == proto.SegmentState_Active {
				zero := int64(0)
				winner.Metadata.CompletionTargetLac = &zero
			}
			md.EXPECT().UpdateSegmentMetadata(mock.Anything, h.logName, h.logId, mock.Anything, proto.SegmentState_Active).
				Return(werr.ErrMetadataRevisionInvalid).Once()
			md.EXPECT().GetSegmentMetadata(mock.Anything, h.logName, h.segmentId).Return(winner, nil).Once()
			_, err := h.FenceAndComplete(t.Context())
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.confirmed, h.confirmedLAC())
		})
	}
}

// A legacy client may have persisted the decision on only some replicas before
// crashing with Active metadata. The first reopen cannot see one short tail.
// A retry after that replica returns must still be able to select the old LAC.
func TestCompletionTargetDefersConflictingLegacyFooter(t *testing.T) {
	for _, tc := range []struct {
		name      string
		target    int64
		finalized [3]bool
	}{
		{"all finalized", 0, [3]bool{true, true, true}},
		{"one legacy footer", 0, [3]bool{false, true, false}},
		{"two short replicas finalized", 0, [3]bool{true, true, false}},
		{"empty footer", -1, [3]bool{true, true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			md := mocks_meta.NewMetadataProvider(t)
			var clients []*quorumFastClient
			completeCalls := make(chan int64, 3)
			for i, tail := range []int64{tc.target, tc.target, tc.target + 1} {
				c := &quorumFastClient{
					fence: func(context.Context) (int64, error) { return tail, nil },
					complete: func(_ context.Context, lac int64) (int64, error) {
						completeCalls <- lac
						return tail, nil
					},
				}
				if tc.finalized[i] {
					c.finalizedLAC = &tc.target
				}
				clients = append(clients, c)
			}
			online := clients[0].fence
			clients[0].fence = func(context.Context) (int64, error) { return -1, errors.New("offline") }
			h, q := newQuorumFastHandle(clients, "service")
			h.metadata, h.quorumInfo = md, q
			initial := &meta.SegmentMeta{Revision: 1, Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}}
			h.segmentMetaCache.Store(initial)

			md.EXPECT().GetSegmentMetadata(mock.Anything, h.logName, h.segmentId).Return(initial, nil).Once()
			_, err := h.FenceAndComplete(ctx)
			require.ErrorIs(t, err, werr.ErrFileWriterFenceFailed)
			require.Nil(t, h.segmentMetaCache.Load().Metadata.CompletionTargetLac)
			require.Empty(t, completeCalls)

			clients[0].fence = online
			expectCompletionTarget(md, h, tc.target)
			lac, err := h.Complete(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.target, lac)
			require.Len(t, completeCalls, 3)
			for range clients {
				require.Equal(t, tc.target, <-completeCalls)
			}
		})
	}
}

// Force the short replicas to reply first. The ordinary fast path would
// stop at their matching tails and never see the only covering copy.
func TestCompletionTargetLegacyFooterCoverage(t *testing.T) {
	const delay = 50 * time.Millisecond
	zero, one := int64(0), int64(1)
	for _, tc := range []struct {
		name         string
		otherFooter  *int64
		pinned       bool
		fiveReplicas bool
		coverAfter   time.Duration
		callerBudget time.Duration
		wantWait     time.Duration
		wantErr      error
	}{
		{name: "one short footer", coverAfter: delay, wantWait: delay},
		{name: "two short footers", otherFooter: &one, coverAfter: delay, wantWait: delay},
		{name: "fourth reply covers without fifth", fiveReplicas: true, coverAfter: delay, wantWait: delay},
		{name: "pinned target skips extra wait", pinned: true},
		{name: "split footers require verification", otherFooter: &zero, wantErr: werr.ErrFileWriterFenceFailed},
		{name: "missing coverage", wantWait: legacyFooterCoverageWait, wantErr: werr.ErrSegmentNoQualifiedReplica},
		{name: "caller deadline", callerBudget: delay, wantWait: delay, wantErr: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				short := func(context.Context) (int64, error) { return 0, nil }
				release := make(chan struct{})
				defer close(release)
				stalled := func(context.Context) (int64, error) { <-release; return -1, errors.New("offline") }
				clients := []*quorumFastClient{
					{fence: short, finalizedLAC: &one},
					{fence: short, finalizedLAC: tc.otherFooter},
					{fence: stalled},
				}
				if tc.coverAfter > 0 {
					clients[2].fence = func(context.Context) (int64, error) {
						time.Sleep(tc.coverAfter)
						return 1, nil
					}
				}
				if tc.fiveReplicas {
					clients = append(clients, &quorumFastClient{fence: short}, &quorumFastClient{fence: stalled})
				}
				h, q := newQuorumFastHandle(clients, "service")
				md := mocks_meta.NewMetadataProvider(t)
				h.metadata, h.quorumInfo = md, q
				initial := &meta.SegmentMeta{Revision: 1, Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}}
				h.segmentMetaCache.Store(initial)
				ctx := t.Context()
				switch {
				case tc.callerBudget > 0:
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.callerBudget)
					defer cancel()
				case tc.pinned:
					initial.Metadata.CompletionTargetLac = &one
				default:
					md.EXPECT().GetSegmentMetadata(mock.Anything, h.logName, h.segmentId).Return(initial, nil).Once()
					if tc.wantErr == nil {
						expectCompletionTarget(md, h, one)
					}
				}
				start := time.Now()
				lac, err := h.fenceForCompletion(ctx, q, returnOnSafeQuorum)
				require.Equal(t, tc.wantWait, time.Since(start))
				require.ErrorIs(t, err, tc.wantErr)
				got := h.segmentMetaCache.Load().Metadata
				require.Equal(t, proto.SegmentState_Active, got.State)
				if tc.wantErr != nil {
					require.Nil(t, got.CompletionTargetLac)
					return
				}
				require.Equal(t, one, lac)
				require.Equal(t, &one, got.CompletionTargetLac)
				require.EqualValues(t, -1, h.confirmedLAC())
			})
		})
	}
}

// A version error must survive an unrelated failure on a different node.
// Once a durable quorum is available the same Active segment can complete.
func TestCompletionTargetRequiresDurableFenceQuorum(t *testing.T) {
	ctx := t.Context()
	old := func(context.Context) (int64, error) { return -1, werr.ErrUnsupportedVersionError }
	offline := func(context.Context) (int64, error) { return -1, errors.New("node offline") }
	ready := func(context.Context) (int64, error) { return -1, nil }
	done := func(context.Context, int64) (int64, error) { return -1, nil }
	clients := []*quorumFastClient{{fence: ready, complete: done}, {fence: old, complete: done}, {fence: offline, complete: done}}
	h, q := newQuorumFastHandle(clients, "service")
	md := mocks_meta.NewMetadataProvider(t)
	h.metadata, h.quorumInfo = md, q
	h.segmentMetaCache.Store(&meta.SegmentMeta{Revision: 1, Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active, LastEntryId: -1, Quorum: q}})
	_, err := h.FenceAndComplete(ctx)
	require.ErrorIs(t, err, werr.ErrUnsupportedVersionError)
	require.ErrorContains(t, err, "node offline")
	require.Nil(t, h.segmentMetaCache.Load().Metadata.CompletionTargetLac)

	clients[2].fence = ready
	expectCompletionTarget(md, h, -1)
	lac, err := h.Complete(ctx)
	require.NoError(t, err)
	require.EqualValues(t, -1, lac)
	require.NotNil(t, h.segmentMetaCache.Load().Metadata.CompletionTargetLac)
}
