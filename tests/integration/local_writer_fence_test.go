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
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/tests/utils"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

// Leave room for slow CI hosts while detecting the five-second fence wait.
const localFenceBudget = 4 * time.Second

func TestOpenWriterLocalFence(t *testing.T) {
	t.Run("LocalFsStorage", func(t *testing.T) {
		cfg, err := config.NewConfiguration("../../config/woodpecker.yaml")
		require.NoError(t, err)
		cfg.Woodpecker.Storage.Type = "local"
		utils.DisableDiskWatermark(cfg)
		if ep := os.Getenv("WP_TEST_ETCD_ENDPOINTS"); ep != "" {
			cfg.Etcd.Endpoints = strings.Split(ep, ",")
		}

		if role := os.Getenv("WP_FENCE_CHILD"); role != "" {
			cfg.Woodpecker.Storage.RootPath = os.Getenv("WP_FENCE_DIR")
			cfg.Etcd.RootPath = os.Getenv("WP_FENCE_NAMESPACE")
			runFenceChild(t, cfg, role)
			return
		}

		require.NoError(t, woodpecker.StopEmbedLogStore())
		cfg.Woodpecker.Storage.RootPath = t.TempDir()
		cfg.Etcd.RootPath = fmt.Sprintf("wp-fence-%d", time.Now().UnixNano())
		t.Cleanup(func() { require.NoError(t, woodpecker.StopEmbedLogStore()) })
		client := localFenceClient(t, cfg)

		t.Run("rolling", func(t *testing.T) {
			rolling := *cfg
			rolling.Woodpecker.Client.SegmentRollingPolicy.MaxSize = 1
			h, w := startFenceLog(t, localFenceClient(t, &rolling), cfg.Etcd.RootPath+"-rolling")
			defer w.Close(t.Context())
			start := time.Now()
			next := w.Write(t.Context(), &log.WriteMessage{Payload: []byte("after")})
			require.NoError(t, next.Err)
			require.EqualValues(t, 1, next.LogMessageId.SegmentId)
			// The new append can succeed while the old segment still blocks readers.
			checkFenceReplay(t, h)
			require.Less(t, time.Since(start), localFenceBudget)
			checkFirstSegmentCompleted(t, h)
		})

		for _, tc := range []struct {
			name       string
			closeFirst bool
			newClient  bool
		}{
			{name: "close-reopen", closeFirst: true},
			{name: "same-client"},
			{name: "second-client", newClient: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				name := cfg.Etcd.RootPath + "-" + tc.name
				_, old := startFenceLog(t, client, name)
				if tc.closeFirst {
					start := time.Now()
					require.NoError(t, old.Close(ctx))
					require.Less(t, time.Since(start), localFenceBudget)
				} else {
					defer old.Close(ctx)
				}
				next := client
				if tc.newClient {
					next = localFenceClient(t, cfg)
				}
				h, err := next.OpenLog(ctx, name)
				require.NoError(t, err)
				openCtx, cancel := context.WithTimeout(ctx, localFenceBudget)
				defer cancel()
				w, err := h.OpenLogWriter(openCtx)
				require.NoError(t, err)
				defer w.Close(ctx)
				if !tc.closeFirst {
					checkFencedWriter(t, old)
				}
				require.NoError(t, w.Write(ctx, &log.WriteMessage{Payload: []byte("after")}).Err)
				checkFenceReplay(t, h)
				checkFirstSegmentCompleted(t, h)
			})
		}

		t.Run("live-owner", func(t *testing.T) {
			h, owner := startFenceLog(t, client, cfg.Etcd.RootPath+"-live-owner")
			defer owner.Close(t.Context())
			// The child tries to fence this writer with a deadline shorter than the wait.
			launchFenceChild(t, cfg, "live-owner")
			require.FileExists(t, filepath.Join(firstFenceSegmentDir(cfg, h), "write.fence"))
			checkFencedWriter(t, owner)
		})

		for _, role := range []string{"clean-exit", "unclean-exit"} {
			t.Run(role, func(t *testing.T) {
				launchFenceChild(t, cfg, role)
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				h, err := client.OpenLog(ctx, cfg.Etcd.RootPath+"-"+role)
				require.NoError(t, err)
				lock := filepath.Join(firstFenceSegmentDir(cfg, h), "write.lock")
				seg, err := h.GetMetadataProvider().GetSegmentMetadata(ctx, h.GetName(), 0)
				require.NoError(t, err)
				if role == "clean-exit" {
					require.Equal(t, proto.SegmentState_Completed, seg.Metadata.State)
					require.NoFileExists(t, lock)
				} else {
					require.Equal(t, proto.SegmentState_Active, seg.Metadata.State)
					require.FileExists(t, lock)
				}

				start := time.Now()
				w, err := h.OpenLogWriter(ctx)
				require.NoError(t, err)
				defer w.Close(ctx)
				if role == "unclean-exit" {
					require.GreaterOrEqual(t, time.Since(start), 5*time.Second)
				} else {
					require.Less(t, time.Since(start), localFenceBudget)
				}
				require.NoError(t, w.Write(ctx, &log.WriteMessage{Payload: []byte("after")}).Err)
				checkFenceReplay(t, h)
				checkFirstSegmentCompleted(t, h)
			})
		}
	})
}

func firstFenceSegmentDir(cfg *config.Configuration, h log.LogHandle) string {
	return filepath.Join(cfg.Woodpecker.Storage.RootPath, cfg.Minio.RootPath, fmt.Sprint(h.GetId()), "0")
}

// Re-execute this test with a separate embedded log store and a real process
// boundary for the file lock. Share only the storage directory and metadata.
func launchFenceChild(t *testing.T, cfg *config.Configuration, role string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestOpenWriterLocalFence$/^LocalFsStorage$")
	cmd.Env = append(os.Environ(),
		"WP_FENCE_CHILD="+role,
		"WP_FENCE_DIR="+cfg.Woodpecker.Storage.RootPath,
		"WP_FENCE_NAMESPACE="+cfg.Etcd.RootPath)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func runFenceChild(t *testing.T, cfg *config.Configuration, role string) {
	ctx := t.Context()
	c := localFenceClient(t, cfg)
	name := cfg.Etcd.RootPath + "-" + role
	if role == "live-owner" {
		h, err := c.OpenLog(ctx, name)
		require.NoError(t, err)
		defer h.Close(ctx)
		deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err = h.OpenLogWriter(deadline)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return
	}
	_, w := startFenceLog(t, c, name)
	if role == "clean-exit" {
		require.NoError(t, w.Close(ctx))
		require.NoError(t, woodpecker.StopEmbedLogStore())
	}
	// For an unclean exit, let the process exit without closing the writer or store.
}

func localFenceClient(t *testing.T, cfg *config.Configuration) woodpecker.Client {
	t.Helper()
	c, err := woodpecker.NewEmbedClientFromConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func startFenceLog(t *testing.T, c woodpecker.Client, name string) (log.LogHandle, log.LogWriter) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, c.CreateLog(ctx, name))
	h, err := c.OpenLog(ctx, name)
	require.NoError(t, err)
	w, err := h.OpenLogWriter(ctx)
	require.NoError(t, err)
	require.NoError(t, w.Write(ctx, &log.WriteMessage{Payload: []byte("before")}).Err)
	return h, w
}

func checkFencedWriter(t *testing.T, w log.LogWriter) {
	t.Helper()
	err := w.Write(t.Context(), &log.WriteMessage{Payload: []byte("rejected")}).Err
	require.True(t, werr.IsSegmentNotWritableErr(err) || werr.ErrLogWriterLockLost.Is(err), "old writer returned %v", err)
}

func checkFenceReplay(t *testing.T, h log.LogHandle) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := log.EarliestLogMessageID()
	r, err := h.OpenLogReader(ctx, &start, "replay")
	require.NoError(t, err)
	defer r.Close(ctx)
	for i, want := range []string{"before", "after"} {
		msg, err := r.ReadNext(ctx)
		require.NoError(t, err)
		require.Equal(t, want, string(msg.Payload))
		require.EqualValues(t, i, msg.Id.SegmentId)
	}
}

func checkFirstSegmentCompleted(t *testing.T, h log.LogHandle) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), localFenceBudget)
	defer cancel()
	// Readers can see the footer before the completion metadata is published.
	require.Eventually(t, func() bool {
		seg, err := h.GetMetadataProvider().GetSegmentMetadata(ctx, h.GetName(), 0)
		return err == nil && seg != nil && seg.Metadata.State == proto.SegmentState_Completed
	}, localFenceBudget, 20*time.Millisecond, "first segment should be completed")
}
