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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

func immediateWrite(r *log.WriteResult) <-chan *log.WriteResult {
	ch := make(chan *log.WriteResult, 1)
	ch <- r
	close(ch)
	return ch
}

func TestSubmitRollingWriteInOrder(t *testing.T) {
	ctx := t.Context()
	first := make(chan *log.WriteResult, 1)
	var calls []string
	write := func(_ context.Context, msg *log.WriteMessage) <-chan *log.WriteResult {
		calls = append(calls, string(msg.Payload))
		switch len(calls) {
		case 1:
			return first // The first ACK must not be required to submit B.
		case 2:
			return immediateWrite(&log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: -1}, Err: werr.ErrSegmentHandleSegmentRolling})
		default:
			return immediateWrite(&log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: int64(len(calls) - 2)}})
		}
	}
	var writes []pendingWrite
	for _, name := range []string{"A", "B", "C"} {
		writes = append(writes, submitRollingWrite(ctx, write, &log.WriteMessage{Payload: []byte(name)}))
	}
	require.Equal(t, []string{"A", "B", "B", "C"}, calls)
	require.Equal(t, 1, writes[1].retries)
	first <- &log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: 0}}
	for i, w := range writes {
		r := w.await(ctx)
		require.NoError(t, r.Err)
		require.EqualValues(t, i, r.LogMessageId.EntryId)
	}
}

func TestSubmitRollingWritePreservesFailures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		result  *log.WriteResult
		late    bool
		retries int
	}{
		{"assigned", &log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: 0}, Err: werr.ErrSegmentHandleSegmentRolling}, false, 0},
		{"unknown ID", &log.WriteResult{Err: werr.ErrSegmentHandleSegmentRolling}, false, 0},
		{"other error", &log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: -1}, Err: werr.ErrSegmentFenced}, false, 0},
		{"late rolling", &log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: -1}, Err: werr.ErrSegmentHandleSegmentRolling}, true, 0},
		{"retry limit", &log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: -1}, Err: werr.ErrSegmentHandleSegmentRolling}, false, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			late := make(chan *log.WriteResult, 1)
			write := func(context.Context, *log.WriteMessage) <-chan *log.WriteResult {
				calls++
				if tc.late {
					return late
				}
				return immediateWrite(tc.result)
			}
			pending := submitRollingWrite(t.Context(), write, &log.WriteMessage{})
			if tc.late {
				late <- tc.result
			}
			require.Same(t, tc.result, pending.await(t.Context()))
			require.Equal(t, tc.retries+1, calls)
		})
	}
}

func TestSubmitRollingWriteStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	write := func(context.Context, *log.WriteMessage) <-chan *log.WriteResult {
		calls++
		cancel()
		return immediateWrite(&log.WriteResult{LogMessageId: &log.LogMessageId{EntryId: -1}, Err: werr.ErrSegmentHandleSegmentRolling})
	}
	require.ErrorIs(t, submitRollingWrite(ctx, write, &log.WriteMessage{}).await(ctx).Err, context.Canceled)
	require.Equal(t, 1, calls)
}
