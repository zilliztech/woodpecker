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

package integration

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/etcd"
	pb "github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/utils"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

func TestEntryCompressionReplay(t *testing.T) {
	for _, mode := range []string{"local", "minio", "service"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			cfg, err := config.NewConfiguration("../../config/woodpecker.yaml")
			require.NoError(t, err)
			name := fmt.Sprintf("compression-%d", time.Now().UnixNano())
			cfg.Etcd.RootPath = name
			cfg.Minio.RootPath = name
			cfg.Woodpecker.Storage.Type = mode
			cfg.Woodpecker.Storage.RootPath = t.TempDir()
			cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(1)
			utils.DisableDiskWatermark(cfg)
			if mode == "service" {
				cluster, _, _, seeds := utils.StartMiniClusterWithCfg(t, 3, cfg.Woodpecker.Storage.RootPath, cfg)
				t.Cleanup(func() { cluster.StopMultiNodeCluster(t) })
				cfg.Woodpecker.Client.Quorum.SetBufferPoolSeeds(0, seeds)
			} else {
				t.Cleanup(func() { assert.NoError(t, woodpecker.StopEmbedLogStore()) })
			}

			raw := compressionClient(t, ctx, cfg, "none")
			require.NoError(t, raw.CreateLog(ctx, name))
			t.Cleanup(func() { assert.NoError(t, raw.DeleteLog(context.Background(), name)) })
			var written []log.LogMessage
			var completed []int64
			for _, tc := range []struct {
				client woodpecker.Client
				codec  pb.CompressionType
			}{
				{compressionClient(t, ctx, cfg, "zstd"), pb.CompressionType_ZSTD},
				{compressionClient(t, ctx, cfg, "lz4"), pb.CompressionType_LZ4},
				{raw, pb.CompressionType_NONE},
			} {
				h, err := tc.client.OpenLog(ctx, name)
				require.NoError(t, err)
				w, err := h.OpenLogWriter(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, w.Close(context.Background())) })

				// Mix a tiny raw entry with a sync write and a 10 MiB async write.
				var segmentID int64
				for i, entry := range []struct {
					payload []byte
					want    pb.CompressionType
				}{
					{bytes.Repeat([]byte("record"), 8192), tc.codec},
					{[]byte{42}, pb.CompressionType_NONE},
					{bytes.Repeat([]byte("async"), 2<<20), tc.codec},
				} {
					msg := &log.WriteMessage{Payload: entry.payload, Properties: map[string]string{"seq": fmt.Sprint(len(written))}}
					var result *log.WriteResult
					if i == 0 {
						result = w.Write(ctx, msg)
					} else {
						result = <-w.WriteAsync(ctx, msg)
					}
					require.NoError(t, result.Err)
					id := result.LogMessageId
					require.NotNil(t, id)
					if i == 0 {
						segmentID = id.SegmentId
						require.NotContains(t, completed, segmentID)
					}
					require.Equal(t, segmentID, id.SegmentId)
					requireStoredCompression(t, ctx, h, id, entry.want)
					written = append(written, log.LogMessage{Id: id, Payload: entry.payload, Properties: msg.Properties})
				}

				if mode == "service" && tc.codec == pb.CompressionType_NONE {
					// Keep the final writer's auditor alive through both compactions.
					require.EventuallyWithT(t, func(c *assert.CollectT) {
						segments, err := h.GetSegments(ctx)
						require.NoError(c, err)
						for _, id := range completed {
							require.Contains(c, segments, id)
							require.Equal(c, pb.SegmentState_Sealed, segments[id].Metadata.State)
						}
					}, time.Minute, 250*time.Millisecond)
				}
				require.NoError(t, w.Close(ctx))
				completed = append(completed, segmentID)
			}

			h, err := raw.OpenLog(ctx, name)
			require.NoError(t, err)
			defer h.Close(ctx)
			r, err := h.OpenLogReader(ctx, written[0].Id, "mixed")
			require.NoError(t, err)
			defer r.Close(ctx)
			for _, expected := range written {
				msg, err := r.ReadNext(ctx)
				require.NoError(t, err)
				require.Equal(t, expected.Id, msg.Id)
				require.Equal(t, expected.Properties, msg.Properties)
				require.True(t, bytes.Equal(expected.Payload, msg.Payload), "payload mismatch at %v", msg.Id)
			}
		})
	}
}

func compressionClient(t *testing.T, ctx context.Context, cfg *config.Configuration, kind string) woodpecker.Client {
	t.Helper()
	// Keep the settings of already running clients unchanged.
	settings := *cfg
	settings.Woodpecker.Client.CompressionType = kind
	var (
		c   woodpecker.Client
		err error
	)
	if settings.Woodpecker.Storage.IsStorageService() {
		ec, etcdErr := etcd.GetRemoteEtcdClient(settings.Etcd.GetEndpoints())
		require.NoError(t, etcdErr)
		t.Cleanup(func() { assert.NoError(t, ec.Close()) })
		c, err = woodpecker.NewClient(ctx, &settings, ec, false)
	} else {
		c, err = woodpecker.NewEmbedClientFromConfig(ctx, &settings)
	}
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close(context.Background())) })
	return c
}

// Inspect the stored entry before SDK decoding. Round-trip equality alone
// would also pass if a writer skipped compression entirely.
func requireStoredCompression(t *testing.T, ctx context.Context, h log.LogHandle, id *log.LogMessageId, want pb.CompressionType) {
	t.Helper()
	seg := h.GetCurrentWritableSegmentHandle(ctx)
	require.NotNil(t, seg)
	batch, err := seg.ReadBatchAdv(ctx, id.EntryId, 1, nil)
	require.NoError(t, err)
	require.NotNil(t, batch)
	require.NotEmpty(t, batch.Entries)
	entry := batch.Entries[0]
	require.Equal(t, id.EntryId, entry.EntryId)
	var layout pb.LogMessageLayout
	require.NoError(t, proto.Unmarshal(entry.Values, &layout))
	require.Equal(t, want, layout.Compression)
}
