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

package log

import (
	"bytes"
	"context"
	"math/rand"
	"strconv"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_woodpecker/mocks_segment_handle"
	pb "github.com/zilliztech/woodpecker/proto"
)

func TestEntryCompression(t *testing.T) {
	payload := bytes.Repeat([]byte("field value with a repeated prefix"), 2048)
	props := map[string]string{"codec": "application-owned", "type": "insert"}
	for _, tc := range []struct {
		kind, preset, effective string
		wire                    pb.CompressionType
	}{
		{"", "", "zstd/default", pb.CompressionType_ZSTD},
		{"none", "better", "none", pb.CompressionType_NONE},
		{"lz4", "ignored", "lz4", pb.CompressionType_LZ4},
		{"zstd", "faster", "zstd/faster", pb.CompressionType_ZSTD},
		{"zstd", "default", "zstd/default", pb.CompressionType_ZSTD},
		{"zstd", "better", "zstd/better", pb.CompressionType_ZSTD},
		{"invalid", "better", "zstd/better", pb.CompressionType_ZSTD},
		{"zstd", "invalid", "zstd/default", pb.CompressionType_ZSTD},
	} {
		t.Run(tc.kind+"/"+tc.preset, func(t *testing.T) {
			c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: tc.kind, CompressionLevel: tc.preset})
			require.Equal(t, tc.effective, c.String())
			msg := &WriteMessage{Payload: bytes.Clone(payload), Properties: props}
			raw, err := MarshalMessage(msg)
			require.NoError(t, err)
			data, err := c.marshal(msg)
			require.NoError(t, err)
			require.Equal(t, payload, msg.Payload)
			var stored pb.LogMessageLayout
			require.NoError(t, proto.Unmarshal(data, &stored))
			require.Equal(t, tc.wire, stored.Compression)
			require.Equal(t, props, stored.Properties)
			if tc.wire == pb.CompressionType_NONE {
				require.Zero(t, stored.UncompressedSize)
				require.Equal(t, payload, stored.Payload)
			} else {
				require.Less(t, len(data), len(raw))
				require.EqualValues(t, len(payload), stored.UncompressedSize)
			}
			got, err := UnmarshalMessage(data)
			require.NoError(t, err)
			require.Equal(t, payload, got.Payload)
			require.Equal(t, props, got.Properties)
		})
	}
}

func TestEntryCompressionFallback(t *testing.T) {
	random := make([]byte, 64<<10)
	_, _ = rand.New(rand.NewSource(42)).Read(random)
	for _, kind := range []string{"lz4", "zstd"} {
		c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: kind})
		for _, payload := range [][]byte{nil, {42}, random} {
			msg := &WriteMessage{Payload: payload, Properties: map[string]string{"k": "v"}}
			raw, err := MarshalMessage(msg)
			require.NoError(t, err)
			data, err := c.marshal(msg)
			require.NoError(t, err)
			require.Equal(t, raw, data)
		}
	}
}

func TestEntryCompressionMetadataCost(t *testing.T) {
	// This frame saves four bytes, exactly the cost of the two extra fields.
	c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: "lz4"})
	msg := &WriteMessage{Payload: bytes.Repeat([]byte("a"), 43)}
	frame, err := c.compress(msg.Payload)
	require.NoError(t, err)
	require.Equal(t, 4, len(msg.Payload)-len(frame))
	raw, err := MarshalMessage(msg)
	require.NoError(t, err)
	data, err := c.marshal(msg)
	require.NoError(t, err)
	require.Equal(t, raw, data)
}

func TestEntryCompressionMixedReplay(t *testing.T) {
	// The pre-compression wire format for payload "old", property k=v.
	legacy := []byte{0x0a, 3, 'o', 'l', 'd', 0x12, 6, 0x0a, 1, 'k', 0x12, 1, 'v'}
	batch := &pb.BatchReadResult{Entries: []*pb.LogEntry{{SegId: 7, EntryId: 0, Values: legacy}}}
	props := map[string]string{"k": "v"}
	want := [][]byte{[]byte("old")}
	for i, kind := range []string{"zstd", "lz4", "none"} {
		c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: kind})
		payload := bytes.Repeat([]byte(kind), 1024)
		data, err := c.marshal(&WriteMessage{Payload: payload, Properties: props})
		require.NoError(t, err)
		batch.Entries = append(batch.Entries, &pb.LogEntry{SegId: 7, EntryId: int64(i + 1), Values: data})
		want = append(want, payload)
	}
	reader := &logBatchReaderImpl{logHandle: &testLogHandleMock{}, batch: batch, pendingReadSegmentId: 7}
	defer reader.retireReadFrontierMetric()
	for i, payload := range want {
		msg, err := reader.ReadNext(t.Context())
		require.NoError(t, err)
		require.Equal(t, &LogMessageId{SegmentId: 7, EntryId: int64(i)}, msg.Id)
		require.Equal(t, props, msg.Properties)
		require.Equal(t, payload, msg.Payload)
	}
}

func TestEntryCompressionCorruptFrames(t *testing.T) {
	for _, kind := range []string{"lz4", "zstd"} {
		t.Run(kind, func(t *testing.T) {
			c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: kind})
			msg := &WriteMessage{Payload: bytes.Repeat([]byte("wal"), 4096)}
			data, err := c.marshal(msg)
			require.NoError(t, err)
			for name, corrupt := range map[string]func(*pb.LogMessageLayout){
				"too small": func(m *pb.LogMessageLayout) { m.UncompressedSize-- },
				"too large": func(m *pb.LogMessageLayout) { m.UncompressedSize++ },
				"checksum":  func(m *pb.LogMessageLayout) { m.Payload[len(m.Payload)-1] ^= 1 },
				"truncated": func(m *pb.LogMessageLayout) { m.Payload = m.Payload[:len(m.Payload)-4] },
				"trailing":  func(m *pb.LogMessageLayout) { m.Payload = append(m.Payload, 1) },
			} {
				t.Run(name, func(t *testing.T) {
					var stored pb.LogMessageLayout
					require.NoError(t, proto.Unmarshal(data, &stored))
					corrupt(&stored)
					bad, err := proto.Marshal(&stored)
					require.NoError(t, err)
					reader := &logBatchReaderImpl{logHandle: &testLogHandleMock{}, batch: &pb.BatchReadResult{Entries: []*pb.LogEntry{{Values: bad}}}}
					got, err := reader.ReadNext(t.Context())
					require.Error(t, err)
					require.True(t, werr.ErrLogReaderReadFailed.Is(err))
					require.Nil(t, got)
					require.Zero(t, reader.pendingReadEntryId)
				})
			}
		})
	}
}

func TestEntryCompressionTailRetry(t *testing.T) {
	ctx := t.Context()
	h := &testLogHandleMock{}
	h.Test(t)
	h.On("GetName").Return("compressed-tail")
	h.On("GetId").Return(int64(1))
	h.On("GetNextSegmentId", mock.Anything).Return(int64(4), nil)
	seg := mocks_segment_handle.NewSegmentHandle(t)
	h.On("GetExistsReadonlySegmentHandle", mock.Anything, int64(3)).Return(nil, werr.ErrInternalError).Once()
	h.On("GetExistsReadonlySegmentHandle", mock.Anything, int64(3)).Return(seg, nil).Once()
	seg.EXPECT().GetId(mock.Anything).Return(int64(3))
	seg.EXPECT().GetLastAddConfirmed(mock.Anything).Return(int64(6), nil).Once()
	seg.EXPECT().GetMetadata(mock.Anything).Return(&meta.SegmentMeta{Metadata: &pb.SegmentMetadata{State: pb.SegmentState_Active}})

	raw, err := MarshalMessage(&WriteMessage{Payload: []byte("raw")})
	require.NoError(t, err)
	payload := bytes.Repeat([]byte("upsert"), 1024)
	codec := resolveEntryCodec(ctx, &config.ClientConfig{CompressionType: "zstd"})
	good, err := codec.marshal(&WriteMessage{Payload: payload})
	require.NoError(t, err)
	var frame pb.LogMessageLayout
	require.NoError(t, proto.Unmarshal(good, &frame))
	require.Equal(t, pb.CompressionType_ZSTD, frame.Compression)
	frame.Payload[len(frame.Payload)-1] ^= 1
	bad, err := proto.Marshal(&frame)
	require.NoError(t, err)

	// A fresh batch can start with a damaged entry. The next attempt must
	// fetch the same ID without reusing the bad batch's storage position.
	batch := func(id int64, data []byte) *pb.BatchReadResult {
		return &pb.BatchReadResult{
			Entries:       []*pb.LogEntry{{SegId: 3, EntryId: id, Values: data}},
			LastReadState: &pb.LastReadState{SegmentId: 3, BlockOffset: id * 100},
		}
	}
	first := batch(7, raw)
	seg.EXPECT().ReadBatchAdv(mock.Anything, int64(7), mock.Anything, (*pb.LastReadState)(nil)).Return(first, nil).Once()
	seg.EXPECT().ReadBatchAdv(mock.Anything, int64(8), mock.Anything, first.LastReadState).Return(batch(8, bad), nil).Once()
	seg.EXPECT().ReadBatchAdv(mock.Anything, int64(8), mock.Anything, (*pb.LastReadState)(nil)).Return(batch(8, good), nil).Once()

	from := LatestLogMessageID()
	r, err := NewLogBatchReader(ctx, h, nil, &from, "tail", &fakeReaderTempSession{logId: 1, readerName: "tail"}, newTestConfig())
	require.NoError(t, err)
	defer r.(*logBatchReaderImpl).retireReadFrontierMetric()

	// Retrying a failed tail lookup still starts just after the confirmed ID.
	msg, err := r.ReadNext(ctx)
	require.ErrorIs(t, err, werr.ErrLogReaderReadFailed)
	require.ErrorIs(t, err, werr.ErrInternalError)
	require.Nil(t, msg)
	msg, err = r.ReadNext(ctx)
	require.NoError(t, err)
	require.Equal(t, &LogMessageId{SegmentId: 3, EntryId: 7}, msg.Id)
	require.Equal(t, []byte("raw"), msg.Payload)

	msg, err = r.ReadNext(ctx)
	require.ErrorIs(t, err, werr.ErrLogReaderReadFailed)
	require.ErrorIs(t, err, zstd.ErrCRCMismatch)
	require.Nil(t, msg)
	msg, err = r.ReadNext(ctx)
	require.NoError(t, err)
	require.Equal(t, &LogMessageId{SegmentId: 3, EntryId: 8}, msg.Id)
	require.Equal(t, payload, msg.Payload)
}

func TestEntryCompressionWriters(t *testing.T) {
	for _, kind := range []string{"internal", "session"} {
		t.Run(kind, func(t *testing.T) {
			handle := &testLogHandleMock{}
			handle.Test(t)
			handle.On("GetName").Return("compressed").Maybe()
			handle.On("GetId").Return(int64(1)).Maybe()
			seg := mocks_segment_handle.NewSegmentHandle(t)
			handle.On("GetOrCreateWritableSegmentHandle", mock.Anything, mock.Anything).Return(seg, nil)
			msg := &WriteMessage{Payload: bytes.Repeat([]byte("event"), 1024)}
			seg.EXPECT().AppendAsync(mock.Anything, mock.Anything, mock.Anything).Run(func(_ context.Context, data []byte, done func(int64, int64, error)) {
				var stored pb.LogMessageLayout
				require.NoError(t, proto.Unmarshal(data, &stored))
				require.Equal(t, pb.CompressionType_ZSTD, stored.Compression)
				require.EqualValues(t, len(msg.Payload), stored.UncompressedSize)
				done(0, 0, nil)
			}).Return().Twice()

			var writer LogWriter
			c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: "zstd"})
			if kind == "session" {
				w := createTestSessionWriter(t, handle, nil, meta.NewSessionLockForTest(nil))
				w.codec = c
				writer = w
			} else {
				w := createTestInternalWriter(t, handle, nil)
				w.codec = c
				writer = w
			}
			require.NoError(t, writer.Write(t.Context(), msg).Err)
			require.NoError(t, (<-writer.WriteAsync(t.Context(), msg)).Err)
		})
	}
}

func TestEntryCompressionConcurrent(t *testing.T) {
	for _, kind := range []string{"lz4", "zstd"} {
		c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: kind})
		for i := range 4 {
			t.Run(kind+strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				payload := bytes.Repeat([]byte{byte(i), 1, 2, 3}, 8192)
				for range 3 {
					data, err := c.marshal(&WriteMessage{Payload: payload})
					require.NoError(t, err)
					msg, err := UnmarshalMessage(data)
					require.NoError(t, err)
					require.Equal(t, payload, msg.Payload)
				}
			})
		}
	}
}

func TestEntryCompressionLargeLZ4Frames(t *testing.T) {
	c := resolveEntryCodec(t.Context(), &config.ClientConfig{CompressionType: "lz4"})
	// Span multiple blocks and repeat with the same writer settings.
	for i := range 2 {
		payload := bytes.Repeat([]byte{byte(i)}, (4<<20)+1)
		data, err := c.marshal(&WriteMessage{Payload: payload})
		require.NoError(t, err)
		require.Less(t, len(data), len(payload))
		got, err := UnmarshalMessage(data)
		require.NoError(t, err)
		require.True(t, bytes.Equal(payload, got.Payload))
	}
}

func TestEntryCompressionInvalidMetadata(t *testing.T) {
	for name, layout := range map[string]*pb.LogMessageLayout{
		"unknown codec":      {Compression: 99, Payload: []byte("data"), UncompressedSize: 128},
		"size without codec": {Payload: []byte("data"), UncompressedSize: 128},
		"missing size":       {Compression: pb.CompressionType_LZ4, Payload: []byte("data")},
		"oversized":          {Compression: pb.CompressionType_ZSTD, Payload: []byte("data"), UncompressedSize: 1<<32 - 1},
		"invalid zstd":       {Compression: pb.CompressionType_ZSTD, Payload: []byte("data"), UncompressedSize: 128},
		"invalid lz4":        {Compression: pb.CompressionType_LZ4, Payload: []byte("data"), UncompressedSize: 128},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := proto.Marshal(layout)
			require.NoError(t, err)
			got, err := UnmarshalMessage(data)
			require.Error(t, err)
			require.Nil(t, got)
		})
	}
}
