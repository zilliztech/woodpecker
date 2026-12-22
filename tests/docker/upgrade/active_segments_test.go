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

package upgrade

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/docker/framework"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

// Exercise both crash windows around Complete. A legacy writer can leave an
// Active segment with or without footers. A current client also pins the LAC
// before sending Complete, even while the servers are still on the baseline.
type upgradeSegmentCase struct {
	name          string
	entries       int
	stopAfter     string
	pinBeforeSwap bool
}

var upgradeSegments = []upgradeSegmentCase{
	{name: "legacy-closed", entries: 2, stopAfter: "close"},
	{name: "legacy-empty"},
	{name: "legacy-one", entries: 1},
	{name: "legacy-footer", entries: 2, stopAfter: "footer"},
	{name: "legacy-conflict", stopAfter: "conflicting-footer"},
	{name: "pinned-empty", pinBeforeSwap: true},
	{name: "pinned-one", entries: 2, pinBeforeSwap: true},
	{name: "pinned-zero", entries: 1, stopAfter: "single-copy", pinBeforeSwap: true},
}

func buildLegacyClient(t *testing.T) string {
	t.Helper()
	// Keep the baseline SDK and its generated protobufs in a separate process.
	// The upgrade workflow checks out all tags, including the server baseline.
	dir := t.TempDir()
	archive := filepath.Join(dir, "baseline.tar")
	root := filepath.Join(upgradeDir(), "..", "..", "..")
	framework.RunCommandNoFail(t, "git", "-C", root, "archive", "--output="+archive, "refs/tags/v0.1.30")
	framework.RunCommandNoFail(t, "tar", "-xf", archive, "-C", dir)
	binary := filepath.Join(dir, "legacy-client.test")
	framework.RunCommandNoFail(t, "go", "test", "-C", dir, "-c", "-o", binary,
		filepath.Join(upgradeDir(), "testdata", "legacy_client_test.go"))
	return binary
}

func (tc upgradeSegmentCase) prepare(t *testing.T, cluster *UpgradeCluster, client woodpecker.Client, legacy string) {
	t.Helper()
	t.Logf("Preparing %s with the v0.1.30 client", tc.name)
	framework.RunCommandNoFail(t, legacy, "-test.timeout=60s", "-log-name="+tc.name,
		"-entries="+strconv.Itoa(tc.entries), "-stop-after="+tc.stopAfter)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	md := client.GetMetadataProvider()
	before, err := md.GetSegmentMetadata(ctx, tc.name, 0)
	require.NoError(t, err)
	if tc.stopAfter == "close" {
		requireCompletedSegment(t, before.Metadata, int64(tc.entries-1))
		return
	}
	requireActiveSegment(t, before.Metadata, nil)
	if !tc.pinBeforeSwap {
		return
	}

	if tc.stopAfter == "single-copy" {
		// Hide one empty replica during Fence. The two replies [0, -1]
		// select 0. After the swap [0, -1, -1] would select -1.
		nodes := before.Metadata.GetQuorum().GetNodes()
		require.Len(t, nodes, 3)
		idx := slices.Index(cluster.ServiceSeeds(len(cluster.Nodes)), nodes[1])
		require.NotEqual(t, -1, idx, "unknown quorum member %s", nodes[1])
		node := cluster.Nodes[idx].ContainerName
		cluster.StopNode(t, node)
		defer cluster.StartNode(t, node)
	}

	// Stop after the RPC phase, before publishing Completed. The next
	// OpenLogWriter must recover from persisted state on fresh servers.
	h, err := client.OpenLog(ctx, tc.name)
	require.NoError(t, err)
	defer h.Close(ctx)
	seg, err := h.GetExistsReadonlySegmentHandle(ctx, 0)
	require.NoError(t, err)
	lac, err := seg.Complete(ctx)
	require.NoError(t, err)
	require.EqualValues(t, tc.entries-1, lac)
	pinned, err := md.GetSegmentMetadata(ctx, tc.name, 0)
	require.NoError(t, err)
	requireActiveSegment(t, pinned.Metadata, &lac)

	// An older reader must preserve the optional field, including zero.
	out := filepath.Join(t.TempDir(), "segment.pb")
	framework.RunCommandNoFail(t, legacy, "-test.timeout=60s", "-log-name="+tc.name, "-round-trip="+out)
	data, err := os.ReadFile(out)
	require.NoError(t, err)
	var roundTrip proto.SegmentMetadata
	require.NoError(t, pb.Unmarshal(data, &roundTrip))
	require.True(t, pb.Equal(pinned.Metadata, &roundTrip), "legacy round trip changed %v to %v", pinned.Metadata, &roundTrip)
}

func requireActiveSegment(t *testing.T, seg *proto.SegmentMetadata, target *int64) {
	t.Helper()
	require.Equal(t, proto.SegmentState_Active, seg.State)
	require.EqualValues(t, -1, seg.LastEntryId)
	require.Equal(t, target, seg.CompletionTargetLac)
}

func requireCompletedSegment(t *testing.T, seg *proto.SegmentMetadata, lac int64) {
	t.Helper()
	require.Contains(t, []proto.SegmentState{proto.SegmentState_Completed, proto.SegmentState_Sealed}, seg.State)
	require.Equal(t, lac, seg.LastEntryId)
	require.Nil(t, seg.CompletionTargetLac)
}

func (tc upgradeSegmentCase) verify(t *testing.T, client woodpecker.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	h, err := client.OpenLog(ctx, tc.name)
	require.NoError(t, err)
	defer h.Close(ctx)
	md := client.GetMetadataProvider()
	wantLAC := int64(tc.entries - 1)
	before, err := md.GetSegmentMetadata(ctx, tc.name, 0)
	require.NoError(t, err)
	if tc.stopAfter == "close" {
		requireCompletedSegment(t, before.Metadata, wantLAC)
	} else if tc.pinBeforeSwap {
		requireActiveSegment(t, before.Metadata, &wantLAC)
	} else {
		requireActiveSegment(t, before.Metadata, nil)
	}

	w, err := h.OpenLogWriter(ctx)
	if tc.stopAfter == "conflicting-footer" {
		// HEAD counts the two empty tails and selects -1. The old
		// immutable footers at 0 prevent a matching finalized quorum.
		require.ErrorIs(t, err, werr.ErrLogHandleFenceFailed)
		require.ErrorIs(t, err, werr.ErrAppendOpQuorumFailed)
		require.Nil(t, w)
		blocked, err := md.GetSegmentMetadata(ctx, tc.name, 0)
		require.NoError(t, err)
		requireActiveSegment(t, blocked.Metadata, &wantLAC)
		return
	}
	require.NoError(t, err)
	recovered, err := md.GetSegmentMetadata(ctx, tc.name, 0)
	require.NoError(t, err)
	requireCompletedSegment(t, recovered.Metadata, wantLAC)

	next := w.Write(ctx, &log.WriteMessage{Payload: []byte("after")})
	require.NoError(t, next.Err)
	require.Greater(t, next.LogMessageId.SegmentId, int64(0))
	require.Zero(t, next.LogMessageId.EntryId)
	require.NoError(t, w.Close(ctx))
	msgs := framework.ReadAllEntries(t, ctx, h, tc.entries+1)
	for i := range tc.entries {
		require.Zero(t, msgs[i].Id.SegmentId)
		require.EqualValues(t, i, msgs[i].Id.EntryId)
		require.Equal(t, []byte{byte(i)}, msgs[i].Payload)
	}
	require.Equal(t, next.LogMessageId, msgs[tc.entries].Id)
	require.Equal(t, []byte("after"), msgs[tc.entries].Payload)
}
