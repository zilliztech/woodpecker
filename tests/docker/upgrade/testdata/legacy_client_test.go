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

// This test binary is compiled against v0.1.30 in a separate module tree.
// It runs from the upgrade suite directory with the same cluster config as HEAD.
package upgrade

import (
	"encoding/json"
	"flag"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	pb "google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/common/channel"
	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/docker/framework"
	"github.com/zilliztech/woodpecker/woodpecker/client"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

var (
	logName   = flag.String("log-name", "", "upgrade log")
	entries   = flag.Int("entries", 0, "entries to append")
	stopAfter = flag.String("stop-after", "", "optional legacy completion step")
	roundTrip = flag.String("round-trip", "", "re-encode the existing segment to this file")
	dataset   = flag.String("dataset", "", "JSON messages to write and close, returning IDs in <dataset>.ids")
)

func TestLegacyClient(t *testing.T) {
	// A build against HEAD would silently defeat the compatibility check.
	fields := (&proto.SegmentMetadata{}).ProtoReflect().Descriptor().Fields()
	require.Nil(t, fields.ByName("completion_target_lac"))
	ctx := t.Context()
	cluster := framework.NewDockerCluster(t, framework.ClusterConfig{})
	wp, _, cfg := cluster.NewClientManual(t, ctx)
	if *roundTrip != "" {
		// Exercise the legacy decoder and encoder without modifying live metadata.
		seg, err := wp.GetMetadataProvider().GetSegmentMetadata(ctx, *logName, 0)
		require.NoError(t, err)
		data, err := pb.Marshal(seg.Metadata)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(*roundTrip, data, 0o600))
		return
	}

	require.NoError(t, wp.CreateLog(ctx, *logName))
	h, err := wp.OpenLog(ctx, *logName)
	require.NoError(t, err)
	w, err := h.OpenLogWriter(ctx)
	require.NoError(t, err)
	if *dataset != "" {
		data, err := os.ReadFile(*dataset)
		require.NoError(t, err)
		var messages []*log.WriteMessage
		require.NoError(t, json.Unmarshal(data, &messages))
		ids := make([]log.LogMessageId, 0, len(messages))
		for i, msg := range messages {
			r := w.Write(ctx, msg)
			require.NoError(t, r.Err, "write entry %d", i)
			require.NotNil(t, r.LogMessageId)
			ids = append(ids, *r.LogMessageId)
		}
		require.NoError(t, w.Close(ctx))
		encoded, err := json.Marshal(ids)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(*dataset+".ids", encoded, 0o600))
		return
	}
	// The writer creates the first segment lazily, including for the empty case.
	seg, err := h.GetOrCreateWritableSegmentHandle(ctx, nil)
	require.NoError(t, err)
	require.Zero(t, seg.GetId(ctx))
	switch *stopAfter {
	case "single-copy", "conflicting-footer", "extra-tail", "one-short-footer", "two-short-footers", "split-footers":
		q, err := seg.GetQuorumInfo(ctx)
		require.NoError(t, err)
		require.Len(t, q.Nodes, 3)
		if *stopAfter == "single-copy" || *stopAfter == "conflicting-footer" {
			appendToOneReplica(t, cfg, h.GetId(), q.Nodes[0], 0)
		} else {
			// Ensure the physical tails are exactly [0, 0, 1], regardless of
			// which replicas normally deliver the first two write acks.
			for _, addr := range q.Nodes {
				appendToOneReplica(t, cfg, h.GetId(), addr, 0)
			}
			appendToOneReplica(t, cfg, h.GetId(), q.Nodes[2], 1)
		}
		switch *stopAfter {
		case "one-short-footer":
			finalizeLegacyReplicas(t, cfg, h.GetId(), q.Nodes, 1)
		case "two-short-footers":
			finalizeLegacyReplicas(t, cfg, h.GetId(), q.Nodes, 1, 1)
		case "split-footers":
			finalizeLegacyReplicas(t, cfg, h.GetId(), q.Nodes, 0, 1, 0)
		case "conflicting-footer", "extra-tail":
			// v0.1.30 selects 0 for [0, 0, 1] and ignores empty tails in [0, -1, -1].
			lac, err := seg.Complete(ctx)
			require.NoError(t, err)
			require.Zero(t, lac)
		}
		return
	}
	for i := range *entries {
		r := w.Write(ctx, &log.WriteMessage{Payload: []byte{byte(i)}})
		require.NoError(t, r.Err)
		require.EqualValues(t, 0, r.LogMessageId.SegmentId)
		require.EqualValues(t, i, r.LogMessageId.EntryId)
	}
	switch *stopAfter {
	case "":
		// Exit without closing the writer, leaving the segment Active.
	case "close":
		require.NoError(t, w.Close(ctx))
	case "footer":
		lac, err := seg.Complete(ctx)
		require.NoError(t, err)
		require.EqualValues(t, *entries-1, lac)
	default:
		t.Fatalf("unknown legacy step %q", *stopAfter)
	}
}

// Reproduce the Complete RPCs that reached disk before a crash or between
// retries. Any replica without a target keeps its data but has no footer.
func finalizeLegacyReplicas(t *testing.T, cfg *config.Configuration, logID int64, nodes []string, targets ...int64) {
	t.Helper()
	ctx := t.Context()
	grpc := cfg.Woodpecker.Logstore.GRPCConfig
	pool := client.NewLogStoreClientPool(grpc.GetClientMaxSendSize(), grpc.GetClientMaxRecvSize())
	defer pool.Close(ctx)
	for i, target := range targets {
		node, err := pool.GetLogStoreClient(ctx, nodes[i])
		require.NoError(t, err)
		tail, err := node.FenceSegment(ctx, cfg.Minio.BucketName, cfg.Minio.RootPath, logID, 0)
		require.NoError(t, err)
		require.Equal(t, []int64{0, 0, 1}[i], tail)
		last, err := node.CompleteSegment(ctx, cfg.Minio.BucketName, cfg.Minio.RootPath, logID, 0, target)
		require.NoError(t, err)
		require.Equal(t, tail, last)
	}
}

func appendToOneReplica(t *testing.T, cfg *config.Configuration, logID int64, addr string, entryID int64) {
	t.Helper()
	ctx := t.Context()
	grpc := cfg.Woodpecker.Logstore.GRPCConfig
	pool := client.NewLogStoreClientPool(grpc.GetClientMaxSendSize(), grpc.GetClientMaxRecvSize())
	defer pool.Close(ctx)
	node, err := pool.GetLogStoreClient(ctx, addr)
	require.NoError(t, err)
	ch := channel.NewRemoteResultChannel("unconfirmed")
	defer ch.Close(ctx)
	data, err := log.MarshalMessage(&log.WriteMessage{Payload: []byte{byte(entryID)}})
	require.NoError(t, err)
	_, err = node.AppendEntry(ctx, cfg.Minio.BucketName, cfg.Minio.RootPath, logID,
		&proto.LogEntry{SegId: 0, EntryId: entryID, Values: data}, ch)
	require.NoError(t, err)
	synced, err := ch.ReadResult(ctx)
	require.NoError(t, err)
	require.NoError(t, synced.Err)
	require.Equal(t, entryID, synced.SyncedId)
}
