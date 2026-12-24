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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/utils"
	"github.com/zilliztech/woodpecker/woodpecker/client"
	"github.com/zilliztech/woodpecker/woodpecker/log"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

func TestStagedStorageService_ReaderReopensAfterSegmentGC(t *testing.T) {
	cfg, err := config.NewConfiguration("../../config/woodpecker.yaml")
	require.NoError(t, err)
	// Keep the auditor out of the way and drive both cleanup passes explicitly.
	cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(3600)
	cfg.Woodpecker.Logstore.RetentionPolicy.TTL = 0
	cluster, cfg, _, seeds := utils.StartMiniClusterWithCfg(t, 3, t.TempDir(), cfg)
	defer cluster.StopMultiNodeCluster(t)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	wp := newCorruptionClient(t, ctx, cfg, seeds)
	name := fmt.Sprintf("reader-gc-%d", time.Now().UnixNano())
	require.NoError(t, wp.CreateLog(ctx, name))

	writeSegment := func(payloads ...string) *log.LogMessageId {
		t.Helper()
		handle, err := wp.OpenLog(ctx, name)
		require.NoError(t, err)
		writer, err := handle.OpenLogWriter(ctx)
		require.NoError(t, err)
		var last *log.LogMessageId
		for _, payload := range payloads {
			result := writer.Write(ctx, &log.WriteMessage{Payload: []byte(payload)})
			require.NoError(t, result.Err)
			last = result.LogMessageId
		}
		require.NoError(t, writer.Close(ctx))
		return last
	}
	start := writeSegment("first", "explicit-position")
	require.Equal(t, int64(1), start.EntryId) // (0, 0) is the Earliest sentinel.
	next := writeSegment("retained")
	require.Greater(t, next.SegmentId, start.SegmentId)

	// Cache the old handle before truncation. A later reopen must not depend on
	// cache eviction to notice that this segment has disappeared.
	warm, err := wp.OpenLog(ctx, name)
	require.NoError(t, err)
	defer warm.Close(ctx)
	_, err = warm.GetExistsReadonlySegmentHandle(ctx, start.SegmentId)
	require.NoError(t, err)
	require.NoError(t, warm.Truncate(ctx, next))
	require.NoError(t, warm.CheckAndSetSegmentTruncatedIfNeed(ctx))

	md := warm.GetMetadataProvider()
	logID := warm.GetId()
	checkReader := func(t *testing.T, handle log.LogHandle) {
		t.Helper()
		reader, err := handle.OpenLogReader(ctx, start, "gc-reader")
		require.NoError(t, err)
		defer reader.Close(ctx)
		msg, err := readEntry(ctx, reader)
		require.NoError(t, err)
		require.Equal(t, next, msg.Id)
		require.Equal(t, []byte("retained"), msg.Payload)
		// A stale reader position in etcd would pin subsequent GC passes.
		readers, err := md.GetAllReaderTempInfoForLog(ctx, logID)
		require.NoError(t, err)
		require.Len(t, readers, 1)
		require.Equal(t, next.SegmentId, readers[0].RecentReadSegmentId)
	}

	send, recv, _, _ := cfg.Woodpecker.ResolveClientGRPCMessageSizes()
	pool := client.NewLogStoreClientPool(send, recv)
	defer pool.Close(ctx)
	gc := segment.NewSegmentCleanupManager(cfg.Minio.BucketName, cfg.Minio.RootPath, md, pool)
	require.NoError(t, gc.CleanupSegment(ctx, name, logID, start.SegmentId))
	status, err := md.GetSegmentCleanupStatus(ctx, logID, start.SegmentId)
	require.NoError(t, err)
	require.NotNil(t, status)
	require.Equal(t, proto.SegmentCleanupState_CLEANUP_COMPLETED, status.State)
	for node := range cluster.Servers {
		require.NoFileExists(t, corruptionDataLogPath(cluster, cfg, node, logID, start.SegmentId))
	}
	old, err := md.GetSegmentMetadata(ctx, name, start.SegmentId)
	require.NoError(t, err)
	require.Equal(t, proto.SegmentState_Truncated, old.Metadata.State)
	t.Run("files deleted with metadata still present", func(t *testing.T) {
		fresh, err := wp.OpenLog(ctx, name)
		require.NoError(t, err)
		defer fresh.Close(ctx)
		checkReader(t, fresh)
	})

	require.NoError(t, gc.CleanupSegment(ctx, name, logID, start.SegmentId))
	segments, err := warm.GetSegments(ctx)
	require.NoError(t, err)
	require.NotContains(t, segments, start.SegmentId)
	t.Run("metadata deleted with cached handle", func(t *testing.T) {
		checkReader(t, warm)
	})
}
