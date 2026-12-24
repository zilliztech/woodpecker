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
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/tests/docker/framework"
	"github.com/zilliztech/woodpecker/woodpecker"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

var (
	phase = flag.String("phase", "", "old, new or replay")
	dir   = flag.String("stream-dir", "", "directory for this log")
)

const (
	payloadBytes = 16 << 10
	batchSize    = 64
)

// Every record can be regenerated independently from its log and sequence number.
func data(name string, seq int) []byte {
	b := make([]byte, payloadBytes)
	copy(b, name)
	binary.LittleEndian.PutUint64(b[32:], uint64(seq))
	for i := 40; i < len(b); i += 8 {
		binary.LittleEndian.PutUint64(b[i:], uint64(i+seq)*0x9e3779b97f4a7c15)
	}
	return b
}

func openSDK(t *testing.T, ctx context.Context) woodpecker.Client {
	c := framework.NewDockerCluster(t, framework.ClusterConfig{})
	cfg := c.NewConfig(t)
	cfg.Log.Level = "warn"
	cfg.Woodpecker.Client.SegmentRollingPolicy.MaxSize = 32 << 20
	cfg.Woodpecker.Client.Auditor.MaxInterval = config.NewDurationSecondsFromInt(2)
	etcd := c.NewEtcdClient(t, cfg)
	client, err := woodpecker.NewClient(ctx, cfg, etcd, true)
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Close(closeCtx)
		_ = etcd.Close()
	})
	return client
}

func check(ctx context.Context, r log.LogReader, name string, seq int, id log.LogMessageId) error {
	rc, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	m, err := r.ReadNext(rc)
	if err != nil {
		return fmt.Errorf("%s read #%d at %v: %w", name, seq, id, err)
	}
	if m == nil || m.Id == nil {
		return fmt.Errorf("%s read #%d returned no record", name, seq)
	}
	if *m.Id != id || !bytes.Equal(m.Payload, data(name, seq)) {
		return fmt.Errorf("%s read #%d expected id %v, received id %v with %d bytes", name, seq, id, m.Id, len(m.Payload))
	}
	return nil
}

// TestLiveClient runs in a separate process compiled against one SDK version.
// Each log has a single writer. A second client tails the ACKs concurrently.
func TestLiveClient(t *testing.T) {
	ctx := t.Context()
	name := filepath.Base(*dir)
	require.Contains(t, []string{"old", "new", "replay"}, *phase)
	sdk := openSDK(t, ctx)
	if *phase == "old" {
		require.NoError(t, sdk.CreateLog(ctx, name))
	}
	h, err := sdk.OpenLog(ctx, name)
	require.NoError(t, err)
	defer h.Close(ctx)
	ledger := filepath.Join(*dir, "acks")
	// Store the writer's actual IDs. A segment can roll between any two appends.
	var history []log.LogMessageId
	if *phase != "old" {
		raw, err := os.ReadFile(ledger)
		require.NoError(t, err)
		require.NotEmpty(t, raw)
		idBytes := binary.Size(log.LogMessageId{})
		require.Zero(t, len(raw)%idBytes)
		history = make([]log.LogMessageId, len(raw)/idBytes)
		require.NoError(t, binary.Read(bytes.NewReader(raw), binary.LittleEndian, history))
	}
	start := log.EarliestLogMessageID()
	if *phase == "new" {
		start = history[len(history)-1]
	}
	if *phase == "replay" {
		// A matching prefix alone would miss a duplicate at the very end.
		segments, err := h.GetSegments(ctx)
		require.NoError(t, err)
		var records int64
		for _, segment := range segments {
			records += segment.Metadata.LastEntryId + 1
		}
		require.EqualValues(t, len(history), records, "record count for %s", name)
		reader, err := h.OpenLogReader(ctx, &start, "replay")
		require.NoError(t, err)
		defer reader.Close(ctx)
		// Limit cold replay to approximately 16 MiB/s.
		pace := time.NewTicker(125 * time.Millisecond)
		defer pace.Stop()
		for i, id := range history {
			if i > 0 && i%128 == 0 {
				<-pace.C
			}
			require.NoError(t, check(ctx, reader, name, i, id))
		}
		return
	}
	w, err := h.OpenLogWriter(ctx)
	require.NoError(t, err)
	rh, err := openSDK(t, ctx).OpenLog(ctx, name)
	require.NoError(t, err)
	defer rh.Close(ctx)
	reader, err := rh.OpenLogReader(ctx, &start, "tail-"+*phase)
	require.NoError(t, err)
	defer reader.Close(ctx)
	if *phase == "new" {
		require.NoError(t, check(ctx, reader, name, len(history)-1, start))
	}
	f, err := os.OpenFile(ledger, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	defer f.Close()
	path := filepath.Join(*dir, *phase)
	var read atomic.Int64
	read.Store(int64(len(history)))
	expected := make(chan log.LogMessageId, 16384)
	done := make(chan error, 1)
	go func() {
		for id := range expected {
			if err := check(ctx, reader, name, int(read.Load()), id); err != nil {
				done <- err
				return
			}
			read.Add(1)
		}
		done <- nil
	}()
	seq := len(history)
	last := start
	var worst time.Duration
	publish := func() {
		b := fmt.Sprintf("%d %d %d %d\n", seq, read.Load(), last.SegmentId, worst.Milliseconds())
		require.NoError(t, os.WriteFile(path+".tmp", []byte(b), 0600))
		require.NoError(t, os.Rename(path+".tmp", path))
	}
	// Limit each stream to 12.5 MiB/s while submitting a whole MiB concurrently.
	tick := time.NewTicker(80 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(path + ".stop"); err == nil {
			break
		} else {
			require.ErrorIs(t, err, os.ErrNotExist)
		}
		begin := time.Now()
		batchCtx, cancelBatch := context.WithTimeout(ctx, 30*time.Second)
		var pending [batchSize]<-chan *log.WriteResult
		for i := range pending {
			pending[i] = w.WriteAsync(batchCtx, &log.WriteMessage{Payload: data(name, seq+i)})
		}
		var batch [batchSize]log.LogMessageId
		for i, reply := range pending {
			var result *log.WriteResult
			select {
			case result = <-reply:
			case <-batchCtx.Done():
				cancelBatch()
				t.Fatalf("%s stalled at record %d waiting for ACK: %v", name, seq, batchCtx.Err())
			}
			require.NotNil(t, result)
			require.NoError(t, result.Err, "write %s #%d", name, seq)
			require.NotNil(t, result.LogMessageId)
			id := *result.LogMessageId
			if seq > 0 {
				require.True(t, id.SegmentId > last.SegmentId || id.SegmentId == last.SegmentId && id.EntryId > last.EntryId,
					"non-increasing IDs %v -> %v", last, id)
			}
			batch[i] = id
			last = id
			seq++
			select {
			case expected <- id:
			case err := <-done:
				t.Fatalf("tail reader stopped: %v", err)
			}
		}
		require.NoError(t, batchCtx.Err(), "batch deadline exceeded on %s", name)
		cancelBatch()
		worst = max(worst, time.Since(begin))
		require.NoError(t, binary.Write(f, binary.LittleEndian, batch))
		publish()
		<-tick.C
	}
	close(expected)
	require.NoError(t, w.Close(ctx))
	require.NoError(t, <-done)
	require.EqualValues(t, seq, read.Load())
	require.NoError(t, f.Sync())
	publish()
	t.Logf("FINISH %s %s records=%d live=%d", name, *phase, seq, read.Load())
}
