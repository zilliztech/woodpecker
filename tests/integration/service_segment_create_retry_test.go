// Copyright (C) 2026 Zilliz. All rights reserved.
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

package integration

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/tests/utils"
	"github.com/zilliztech/woodpecker/woodpecker/client"
	"github.com/zilliztech/woodpecker/woodpecker/log"
	"github.com/zilliztech/woodpecker/woodpecker/quorum"
)

// Drop the first successor's reply only after the real store has committed.
type lostCreateReply struct {
	meta.MetadataProvider
	dropped atomic.Bool
}

func (m *lostCreateReply) StoreSegmentMetadata(ctx context.Context, name string, id int64, s *meta.SegmentMeta) error {
	if s.Metadata.SegNo != 1 || m.dropped.Load() {
		return m.MetadataProvider.StoreSegmentMetadata(ctx, name, id, s)
	}
	candidate := *s
	if err := m.MetadataProvider.StoreSegmentMetadata(ctx, name, id, &candidate); err != nil {
		return err
	}
	m.dropped.Store(true)
	return werr.ErrMetadataCreateSegment.WithCauseErr(context.DeadlineExceeded)
}

func TestStagedStorageService_RetryCommittedSegmentCreate(t *testing.T) {
	cluster, cfg, _, seeds := utils.StartMiniCluster(t, 3, t.TempDir())
	defer cluster.StopMultiNodeCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(600)
	c := newCorruptionClient(t, ctx, cfg, seeds)
	name := fmt.Sprintf("lost-create-%d", time.Now().UnixNano())
	require.NoError(t, c.CreateLog(ctx, name))
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		_, err := c.DeleteLogSync(cleanup, name)
		require.NoError(t, err)
	}()
	md := &lostCreateReply{MetadataProvider: c.GetMetadataProvider()}
	lm, segments, err := md.OpenLog(ctx, name)
	require.NoError(t, err)
	send, recv, _, _ := cfg.Woodpecker.ResolveClientGRPCMessageSizes()
	pool := client.NewLogStoreClientPool(send, recv)
	defer pool.Close(context.Background())
	discovery, err := quorum.NewQuorumDiscovery(ctx, &cfg.Woodpecker.Client.Quorum, pool)
	require.NoError(t, err)
	handle := log.NewLogHandle(name, lm.Metadata.LogId, segments, md, pool, cfg, discovery.SelectQuorum, nil)
	writer, err := handle.OpenLogWriter(ctx)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	first := writer.Write(ctx, &log.WriteMessage{Payload: []byte("before roll")})
	require.NoError(t, first.Err)
	require.NoError(t, handle.GetCurrentWritableSegmentHandle(ctx).SetRollingReady(ctx))
	msg := &log.WriteMessage{Payload: []byte("after roll")}
	require.ErrorIs(t, writer.Write(ctx, msg).Err, werr.ErrMetadataCreateSegment)
	require.True(t, md.dropped.Load())
	committed, err := md.GetSegmentMetadata(ctx, name, 1)
	require.NoError(t, err)

	// No reopen, and no skip to a second successor.
	result := writer.Write(ctx, msg)
	require.NoError(t, result.Err)
	require.Equal(t, int64(1), result.LogMessageId.SegmentId)
	require.Zero(t, result.LogMessageId.EntryId)
	active := handle.GetCurrentWritableSegmentHandle(ctx).GetMetadata(ctx)
	require.Equal(t, committed.Revision, active.Revision)
	require.True(t, committed.Metadata.Quorum.EqualVT(active.Metadata.Quorum))
}
