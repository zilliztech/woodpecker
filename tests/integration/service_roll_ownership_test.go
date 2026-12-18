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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/etcd"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

// Run both orderings against real metadata. First our own completion wins
// before successor creation. Then another writer completes the empty successor.
func requireServiceRollOwnership(t *testing.T, cfg *config.Configuration, trigger func(string)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	etcdCli, err := etcd.GetRemoteEtcdClient(cfg.Etcd.GetEndpoints())
	require.NoError(t, err)
	defer etcdCli.Close()
	wpClient, err := woodpecker.NewClient(ctx, cfg, etcdCli, false)
	require.NoError(t, err)
	defer wpClient.Close(context.Background())

	name := fmt.Sprintf("fenced-roll-%d", time.Now().UnixNano())
	require.NoError(t, wpClient.CreateLog(ctx, name))
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if _, err := wpClient.DeleteLogSync(cleanup, name); err != nil {
			t.Logf("cleanup of %s failed: %v", name, err)
		}
	}()
	handle, err := wpClient.OpenLog(ctx, name)
	require.NoError(t, err)
	writer, err := handle.OpenLogWriter(ctx)
	require.NoError(t, err)
	defer writer.Close(context.Background())

	// A forced roll may be completed, or even sealed, before the next
	// append requests a successor. Both transitions belong to writer A.
	for _, seal := range []bool{false, true} {
		first := writer.Write(ctx, &log.WriteMessage{Payload: []byte("before roll")})
		require.NoError(t, first.Err)
		id := first.LogMessageId.SegmentId
		current := handle.GetCurrentWritableSegmentHandle(ctx)
		require.NoError(t, current.SetRollingReady(ctx))
		requireCompactedCleanupSegmentState(t, ctx, handle, id, proto.SegmentState_Completed, 15*time.Second)
		if seal {
			require.NoError(t, current.Compact(ctx))
			require.Equal(t, proto.SegmentState_Sealed, current.GetMetadata(ctx).Metadata.State)
		}
		next, err := handle.GetOrCreateWritableSegmentHandle(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, id+1, next.GetId(ctx))
	}
	old := handle.GetCurrentWritableSegmentHandle(ctx)
	require.Zero(t, old.GetSize(ctx))

	// B takes over without appending. Refresh A's cache exactly as Compact
	// does before triggering placement discovery on the old handle.
	second, err := wpClient.OpenLog(ctx, name)
	require.NoError(t, err)
	other, err := second.OpenLogWriter(ctx)
	require.NoError(t, err)
	defer other.Close(context.Background())
	require.NoError(t, old.RefreshAndGetMetadata(ctx))
	require.Equal(t, proto.SegmentState_Completed, old.GetMetadata(ctx).Metadata.State)
	trigger(old.GetMetadata(ctx).Metadata.Quorum.Nodes[0])

	notified := false
	var rollErr error
	require.Eventually(t, func() bool {
		rollErr = handle.RollWritableSegmentIfDue(ctx, func(context.Context, string) { notified = true })
		return rollErr != nil || handle.GetCurrentWritableSegmentHandle(ctx) != old
	}, 15*time.Second, 100*time.Millisecond)
	require.ErrorIs(t, rollErr, werr.ErrLogWriterLockLost)
	require.True(t, notified)
	require.Same(t, old, handle.GetCurrentWritableSegmentHandle(ctx))
	require.ErrorIs(t, writer.Write(ctx, &log.WriteMessage{Payload: []byte("stale")}).Err, werr.ErrLogWriterLockLost)
	result := other.Write(ctx, &log.WriteMessage{Payload: []byte("new owner")})
	require.NoError(t, result.Err)
	require.Equal(t, &log.LogMessageId{SegmentId: old.GetId(ctx) + 1, EntryId: 0}, result.LogMessageId)
}
