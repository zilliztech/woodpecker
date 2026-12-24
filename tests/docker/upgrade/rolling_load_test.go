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
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/tests/docker/framework"
)

var (
	rollingBaselineDir = flag.String("rolling-baseline-dir", "", "release checkout used to build the baseline server")
	rollingBaseline    = flag.String("rolling-baseline", "woodpecker:rolling-baseline", "release server image")
	rollingTarget      = flag.String("rolling-target", "woodpecker:current", "image built from the current checkout")
)

type liveClient struct {
	dir, phase string
	done       chan struct{}
	err        error
}

type rollingSnapshot struct {
	ack, read, segment, ms, retries int64
}

func startLiveClient(t *testing.T, bin, dir, phase string) *liveClient {
	t.Helper()
	w := &liveClient{dir: dir, phase: phase, done: make(chan struct{})}
	f, err := os.Create(filepath.Join(dir, phase+".log"))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, bin, "-test.v", "-test.timeout=12m", "-stream-dir="+dir, "-phase="+phase)
	cmd.Stdout, cmd.Stderr = f, f
	err = cmd.Start()
	_ = f.Close()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() {
		w.err = cmd.Wait()
		close(w.done)
	}()
	t.Cleanup(func() {
		cancel()
		<-w.done
	})
	return w
}

func (w *liveClient) output() string {
	b, _ := os.ReadFile(filepath.Join(w.dir, w.phase+".log"))
	if i := bytes.Index(b, []byte("Error Trace:")); i >= 0 {
		return string(b[i:min(len(b), i+2400)])
	}
	return string(b[max(0, len(b)-2800):])
}

func (w *liveClient) wait(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case <-w.done:
		if w.err != nil {
			t.Fatalf("%s %s failed: %v\n%s", w.dir, w.phase, w.err, w.output())
		}
	case <-time.After(d):
		t.Fatalf("stalled %s %s\n%s", w.dir, w.phase, w.output())
	}
}

func (w *liveClient) stats(t *testing.T) rollingSnapshot {
	t.Helper()
	select {
	case <-w.done:
		t.Fatalf("unexpected exit %s %s: %v\n%s", w.dir, w.phase, w.err, w.output())
	default:
	}
	b, err := os.ReadFile(filepath.Join(w.dir, w.phase))
	if os.IsNotExist(err) {
		return rollingSnapshot{}
	}
	require.NoError(t, err)
	var s rollingSnapshot
	_, err = fmt.Sscan(string(b), &s.ack, &s.read, &s.segment, &s.ms, &s.retries)
	require.NoError(t, err)
	return s
}

func (w *liveClient) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(w.dir, w.phase+".stop"), nil, 0600))
	w.wait(t, time.Minute)
	t.Logf("drained %s %s", filepath.Base(w.dir), w.phase)
}

// Build one worker from each server's module so the two SDK versions and
// their generated protobufs never have to coexist in a Go process.
func buildLiveClient(t *testing.T, cwd string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "worker.test")
	framework.RunCommandNoFail(t, "go", "test", "-C", cwd, "-c", "-o", bin, filepath.Join(upgradeDir(), "testdata", "rolling_client_test.go"))
	return bin
}

func assertClusterVersion(t *testing.T, c *UpgradeCluster, upgraded int, oldID, newID string) {
	t.Helper()
	for i, n := range c.Nodes {
		image := oldID
		if i < upgraded {
			image = newID
		}
		actual := framework.RunCommandNoFail(t, "docker", "inspect", "--format", "{{.Image}}", n.ContainerName)
		require.Equal(t, image, strings.TrimSpace(actual), "%s image", n.ContainerName)
	}
	require.Eventually(t, func() bool {
		for _, port := range metricsPorts {
			if httpGetStatus(t, port, "/healthz") != 200 || nodeMemberCount(t, port) != len(c.Nodes) {
				return false
			}
		}
		return true
	}, time.Minute, time.Second, "all nodes must be healthy and have converged")
}

// TestRollingUpgradeLive_ServiceMode keeps one writer and a separate tail reader
// per WAL. Only the WAL changing owners pauses during a client handoff.
func TestRollingUpgradeLive_ServiceMode(t *testing.T) {
	if *rollingBaselineDir == "" {
		t.Skip("supply -rolling-baseline-dir with the release checkout for this test")
	}
	baselineDir, err := filepath.Abs(*rollingBaselineDir)
	require.NoError(t, err)
	root := filepath.Clean(filepath.Join(upgradeDir(), "../../.."))
	require.FileExists(t, filepath.Join(baselineDir, "go.mod"))
	require.NotEqual(t, root, baselineDir, "use a separate checkout for the baseline client")
	imageID := func(image string) string {
		t.Helper()
		return strings.TrimSpace(framework.RunCommandNoFail(t, "docker", "image", "inspect", "--format", "{{.Id}}", image))
	}
	oldID, newID := imageID(*rollingBaseline), imageID(*rollingTarget)
	require.NotEqual(t, oldID, newID, "different server builds required")
	t.Setenv("GOWORK", "off")
	old := buildLiveClient(t, baselineDir)
	current := buildLiveClient(t, root)
	c := NewUpgradeCluster(t)
	t.Setenv("WOODPECKER_IMAGE", *rollingBaseline)
	t.Cleanup(func() {
		defer c.Clean(t)
		if t.Failed() {
			c.DumpAllLogs(t, 100)
		}
	})
	c.Up(t)
	assertClusterVersion(t, c, 0, oldID, newID)
	t.Log("ready: 4 baseline servers, 4 logs, 64 x 16 KiB per batch")
	const count = 4
	const recordsPerMiB = 64 // 16 KiB payloads, excluding metadata and replication.
	var workers [count]*liveClient
	var prev [count]rollingSnapshot
	dir := t.TempDir()
	for i := range workers {
		wd := filepath.Join(dir, fmt.Sprintf("wal-%d", i))
		require.NoError(t, os.Mkdir(wd, 0700))
		workers[i] = startLiveClient(t, old, wd, "old")
	}
	start := time.Now()
	checkpoint := start
	audit := func(what string) {
		t.Helper()
		// Verify sustained progress on every log, including the ones that did
		// not switch owners. A replacement must pass the previous ACK frontier.
		var cur [count]rollingSnapshot
		end := time.Now().Add(30 * time.Second)
		for {
			ok := true
			for i, w := range workers {
				s := w.stats(t)
				cur[i] = s
				if s.ack <= prev[i].ack || s.read <= prev[i].read {
					ok = false
				}
			}
			if ok {
				break
			}
			if time.Now().After(end) {
				t.Fatalf("no progress during %s: %v -> %v", what, prev, cur)
			}
			time.Sleep(200 * time.Millisecond)
		}
		var ack, tail, total, read, worst int64
		var segs, retries [count]int64
		for i, s := range cur {
			ack += s.ack - prev[i].ack
			tail += s.read - prev[i].read
			total += s.ack
			read += s.read
			segs[i] = s.segment
			retries[i] = s.retries
			worst = max(worst, s.ms)
		}
		d := time.Since(checkpoint).Seconds()
		t.Logf("%-13s elapsed=%.2fs write=%.2fMiB/s read=%.2fMiB/s ack=%d tail=%d segments=%v worst_batch_ms=%d worker_rolling_retries=%v",
			what, d, float64(ack)/recordsPerMiB/d, float64(tail)/recordsPerMiB/d, total, read, segs, worst, retries)
		prev = cur
		checkpoint = time.Now()
	}
	time.Sleep(5 * time.Second)
	audit("baseline")
	baseline := prev
	t.Setenv("WOODPECKER_IMAGE", *rollingTarget)
	for i, n := range c.Nodes {
		t.Logf("replacing %s", n.ContainerName)
		framework.RunCommandNoFail(t, "docker", "compose",
			"-f", filepath.Join(c.ComposeDir, c.ComposeFile), "-f", c.OverridePath, "-p", c.ProjectName,
			"up", "-d", "--no-deps", "--wait", "--wait-timeout", "90", "--force-recreate", n.ContainerName)
		assertClusterVersion(t, c, i+1, oldID, newID)
		audit(fmt.Sprintf("server-%d", i+1))
	}
	for i := range workers {
		require.Greater(t, prev[i].segment, baseline[i].segment, "wal-%d must roll while servers upgrade", i)
	}
	var firstSegment [count]int64
	for i, w := range workers {
		handoff := time.Now()
		w.stop(t)
		workers[i] = startLiveClient(t, current, w.dir, "new")
		deadline := handoff.Add(45 * time.Second)
		for {
			if time.Now().After(deadline) {
				t.Fatalf("client %d did not resume writes within 45s: %s", i+1, workers[i].output())
			}
			next := workers[i].stats(t)
			if next.ack > prev[i].ack {
				firstSegment[i] = next.segment
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Logf("client-%d stop request to first new ACK batch=%dms", i+1, time.Since(handoff).Milliseconds())
		// Keep mixed SDK versions running together before the next handoff.
		time.Sleep(4 * time.Second)
		audit(fmt.Sprintf("client-%d", i+1))
	}
	// Exercise an actual roll by every new writer, even on a slow runner.
	deadline := time.Now().Add(45 * time.Second)
	for i, w := range workers {
		for w.stats(t).segment <= firstSegment[i] {
			if time.Now().After(deadline) {
				t.Fatalf("wal-%d did not roll under the new SDK", i)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	audit("all-upgraded")
	var countACK int64
	for _, w := range workers {
		w.stop(t)
		fi, err := os.Stat(filepath.Join(w.dir, "acks"))
		require.NoError(t, err)
		countACK += fi.Size() / 16 // two int64s per (segment ID, entry ID)
	}
	t.Logf("all writers stopped, %d ACKs (%.1f MiB) in %s", countACK, float64(countACK)/recordsPerMiB, time.Since(start))
	// Replay logs sequentially. Do not mix cold storage read throughput with the upgrade load.
	for _, live := range workers {
		w := startLiveClient(t, current, live.dir, "replay")
		w.wait(t, 3*time.Minute)
		t.Logf("replayed %s", filepath.Base(w.dir))
	}
	t.Logf("replay verified all %d ACKs", countACK)
}
