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

package integration

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/etcd"
	"github.com/zilliztech/woodpecker/common/metrics"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/utils"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

// TestServiceUpgrade_DynamicSeedSwitch keeps both independent service clusters
// healthy. No append, rejection, decommission or writer restart can drive the roll.
func TestServiceUpgrade_DynamicSeedSwitch(t *testing.T) {
	cfg, err := config.NewConfiguration("../../config/woodpecker.yaml")
	require.NoError(t, err)
	cfg.Woodpecker.Client.SegmentRollingPolicy.MaxInterval = config.NewDurationSecondsFromInt(600)
	cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(10)
	a, cfg, _, seedsA := utils.StartMiniClusterWithCfg(t, 3, t.TempDir(), cfg)
	defer a.StopMultiNodeCluster(t)
	b, _, _, seedsB := utils.StartMiniCluster(t, 3, t.TempDir())
	defer b.StopMultiNodeCluster(t)

	// A seed is a discovery endpoint. Each single seed returns three replicas.
	var seed atomic.Value
	seed.Store(seedsA[0])
	cfg.Woodpecker.Client.Quorum.BufferPools.WithSource(func() ([]config.QuorumBufferPool, bool) {
		return []config.QuorumBufferPool{{Name: "wp", Seeds: []string{seed.Load().(string)}}}, true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cli, err := etcd.GetRemoteEtcdClient(cfg.Etcd.GetEndpoints())
	require.NoError(t, err)
	defer cli.Close()
	c, err := woodpecker.NewClient(ctx, cfg, cli, false)
	require.NoError(t, err)
	defer c.Close(context.Background())
	name := fmt.Sprintf("switch-wp-%d", time.Now().UnixNano())
	require.NoError(t, c.CreateLog(ctx, name))
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if _, err := c.DeleteLogSync(cleanup, name); err != nil {
			t.Logf("cleanup of %s failed: %v", name, err)
		}
	}()
	handle, err := c.OpenLog(ctx, name)
	require.NoError(t, err)
	writer, err := handle.OpenLogWriter(ctx)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	first := writer.Write(ctx, &log.WriteMessage{Payload: []byte("before switch")})
	require.NoError(t, first.Err)
	require.NotNil(t, first.LogMessageId)
	id := first.LogMessageId.SegmentId
	segments, err := handle.GetSegments(ctx)
	require.NoError(t, err)
	require.Len(t, segments, 1)
	require.Equal(t, proto.SegmentState_Active, segments[id].Metadata.State)
	require.ElementsMatch(t, seedsA, segments[id].Metadata.GetQuorum().GetNodes())

	ns, logID := metrics.BuildLogLabels(cfg.Minio.BucketName, cfg.Minio.RootPath, handle.GetId())
	rolls := metrics.WpSegmentRolledTotal.WithLabelValues(ns, logID, "seed_change")
	before := testutil.ToFloat64(rolls)
	start := time.Now()
	seed.Store(seedsB[0])
	requireCompactedCleanupEventually(t, 35*time.Second, 100*time.Millisecond, func() (bool, string) {
		current := handle.GetCurrentWritableSegmentHandle(ctx)
		if current == nil {
			return false, "no writable segment"
		}
		got := current.GetId(ctx)
		return got == id+1, fmt.Sprintf("writable segment=%d, expected=%d", got, id+1)
	})
	t.Logf("idle writer switched from A to B after %s", time.Since(start))
	require.Equal(t, before+1, testutil.ToFloat64(rolls))
	segments, err = handle.GetSegments(ctx)
	require.NoError(t, err)
	require.Contains(t, segments, id+1)
	require.ElementsMatch(t, seedsB, segments[id+1].Metadata.GetQuorum().GetNodes())
	require.Equal(t, proto.SegmentState_Active, segments[id+1].Metadata.State)

	second := writer.Write(ctx, &log.WriteMessage{Payload: []byte("after switch")})
	require.NoError(t, second.Err)
	require.Equal(t, &log.LogMessageId{SegmentId: id + 1, EntryId: 0}, second.LogMessageId)
	requireCompactedCleanupSegmentState(t, ctx, handle, id, proto.SegmentState_Sealed, 45*time.Second)
	segments, err = handle.GetSegments(ctx)
	require.NoError(t, err)
	require.Len(t, segments, 2)
	require.ElementsMatch(t, seedsA, segments[id].Metadata.GetQuorum().GetNodes())
	require.Equal(t, before+1, testutil.ToFloat64(rolls))

	fresh, err := c.OpenLog(ctx, name)
	require.NoError(t, err)
	defer fresh.Close(context.Background())
	reader, err := fresh.OpenLogReader(ctx, first.LogMessageId, "across-wp-switch")
	require.NoError(t, err)
	defer reader.Close(context.Background())
	for i, want := range []string{"before switch", "after switch"} {
		msg, err := reader.ReadNext(ctx)
		require.NoError(t, err)
		require.NotNil(t, msg)
		require.Equal(t, &log.LogMessageId{SegmentId: id + int64(i), EntryId: 0}, msg.Id)
		require.Equal(t, want, string(msg.Payload))
	}

	// An empty successor can outlive the switch back to A. Drive these
	// subsequent audit passes directly to avoid waiting two extra intervals.
	seed.Store(seedsA[0])
	require.NoError(t, handle.RollWritableSegmentIfDue(ctx, nil))
	empty := handle.GetCurrentWritableSegmentHandle(ctx)
	require.NotNil(t, empty)
	require.Equal(t, id+2, empty.GetId(ctx))
	require.Zero(t, empty.GetSize(ctx))
	seed.Store(seedsB[0])
	require.NoError(t, handle.RollWritableSegmentIfDue(ctx, nil))
	require.NoError(t, handle.RollWritableSegmentIfDue(ctx, nil))
	require.Equal(t, before+3, testutil.ToFloat64(rolls))
	third := writer.Write(ctx, &log.WriteMessage{Payload: []byte("after empty switch")})
	require.NoError(t, third.Err)
	require.Equal(t, &log.LogMessageId{SegmentId: id + 3, EntryId: 0}, third.LogMessageId)
	segments, err = handle.GetSegments(ctx)
	require.NoError(t, err)
	require.Len(t, segments, 4)
	require.ElementsMatch(t, seedsA, segments[id+2].Metadata.GetQuorum().GetNodes())
	require.ElementsMatch(t, seedsB, segments[id+3].Metadata.GetQuorum().GetNodes())
	requireCompactedCleanupSegmentState(t, ctx, handle, id+2, proto.SegmentState_Sealed, 40*time.Second)
	got, err := reader.ReadNext(ctx)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, third.LogMessageId, got.Id)
	require.Equal(t, "after empty switch", string(got.Payload))
}

func TestServiceUpgrade_SeedSwitchFencedSegment(t *testing.T) {
	cfg, err := config.NewConfiguration("../../config/woodpecker.yaml")
	require.NoError(t, err)
	cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(600)
	cluster, cfg, _, seeds := utils.StartMiniClusterWithCfg(t, 3, t.TempDir(), cfg)
	defer cluster.StopMultiNodeCluster(t)
	var seed atomic.Value
	seed.Store(seeds[0])
	cfg.Woodpecker.Client.Quorum.BufferPools.WithSource(func() ([]config.QuorumBufferPool, bool) {
		return []config.QuorumBufferPool{{Name: "wp", Seeds: []string{seed.Load().(string)}}}, true
	})
	requireServiceRollOwnership(t, cfg, func(string) { seed.Store(seeds[1]) })
}
