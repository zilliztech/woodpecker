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
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	pb "github.com/zilliztech/woodpecker/proto"
)

const (
	// A nonempty checksummed frame needs at least 14 bytes, plus at least
	// four bytes for the codec and original size. Ties stay uncompressed.
	minCompressiblePayloadSize = 19
	// Bound decoded output independently of the reader's transport settings.
	// Larger raw entries retain their original layout.
	maxCompressedEntryRawSize = 256 << 20
)

// The zero value keeps the original wire format.
type entryCodec struct {
	kind   pb.CompressionType
	preset string
}

func resolveEntryCodec(ctx context.Context, cfg *config.ClientConfig) entryCodec {
	switch cfg.CompressionType {
	case "none":
		return entryCodec{}
	case "lz4":
		return entryCodec{kind: pb.CompressionType_LZ4}
	case "zstd", "":
	default:
		logger.Ctx(ctx).Warn("unknown compression type, using zstd", zap.String("compressionType", cfg.CompressionType))
	}
	preset := cfg.CompressionLevel
	if _, ok := zstdEncoders[preset]; !ok {
		if preset != "" {
			logger.Ctx(ctx).Warn("unknown zstd preset, using default", zap.String("compressionLevel", preset))
		}
		preset = "default"
	}
	return entryCodec{kind: pb.CompressionType_ZSTD, preset: preset}
}

func (c entryCodec) String() string {
	if c.kind == pb.CompressionType_ZSTD {
		return "zstd/" + c.preset
	}
	if c.kind == pb.CompressionType_LZ4 {
		return "lz4"
	}
	return "none"
}

// EncodeAll and DecodeAll support concurrent use and own their worker pools.
// Share them across logs so opening idle writers does not allocate a window
// per log. No streaming encoder or decoder is kept open.
var zstdEncoders = map[string]func() (*zstd.Encoder, error){
	"faster":  newZstdEncoder(zstd.SpeedFastest),
	"default": newZstdEncoder(zstd.SpeedDefault),
	"better":  newZstdEncoder(zstd.SpeedBetterCompression),
}

func newZstdEncoder(level zstd.EncoderLevel) func() (*zstd.Encoder, error) {
	return sync.OnceValues(func() (*zstd.Encoder, error) {
		return zstd.NewWriter(nil, zstd.WithEncoderLevel(level),
			zstd.WithEncoderConcurrency(min(4, runtime.GOMAXPROCS(0))))
	})
}

var zstdDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecoderMaxMemory(maxCompressedEntryRawSize), zstd.WithDecodeAllCapLimit(true))
})

func (c entryCodec) compress(src []byte) ([]byte, error) {
	if c.kind == pb.CompressionType_ZSTD {
		enc, err := zstdEncoders[c.preset]()
		if err != nil {
			return nil, err
		}
		return enc.EncodeAll(src, make([]byte, 0, enc.MaxEncodedSize(len(src)))), nil
	}

	// Use a fresh frame per entry. Reusing a parallel LZ4 writer after Close
	// can block in Reset with lz4/v4 v4.1.21.
	var dst bytes.Buffer
	w := lz4.NewWriter(&dst)
	switch {
	case len(src) <= int(lz4.Block64Kb):
		// Avoid taking 4 MiB scratch buffers for small entries.
		if err := w.Apply(lz4.BlockSizeOption(lz4.Block64Kb)); err != nil {
			return nil, err
		}
	case len(src) > int(lz4.Block4Mb):
		if err := w.Apply(lz4.ConcurrencyOption(min(4, runtime.GOMAXPROCS(0)))); err != nil {
			return nil, err
		}
	}
	if _, err := w.Write(src); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return dst.Bytes(), nil
}

func decompressPayload(m *pb.LogMessageLayout) ([]byte, error) {
	size := m.UncompressedSize
	if m.Compression == pb.CompressionType_NONE {
		if size != 0 {
			return nil, fmt.Errorf("unexpected uncompressed size %d on raw entry", size)
		}
		return m.Payload, nil
	}
	if size == 0 || size > maxCompressedEntryRawSize {
		return nil, fmt.Errorf("invalid uncompressed entry size %d", size)
	}

	var dst entryBuffer
	var err error
	switch m.Compression {
	case pb.CompressionType_ZSTD:
		dec, initErr := zstdDecoder()
		if initErr != nil {
			return nil, initErr
		}
		dst, err = dec.DecodeAll(m.Payload, make([]byte, 0, size))
	case pb.CompressionType_LZ4:
		src := bytes.NewReader(m.Payload)
		r := lz4.NewReader(src)
		defer r.Reset(nil)
		dst = make([]byte, 0, size)
		// Read the entire frame including the end marker and checksum.
		_, err = r.WriteTo(&dst)
		if err == nil && src.Len() != 0 {
			return nil, fmt.Errorf("trailing bytes after lz4 entry")
		}
	default:
		return nil, fmt.Errorf("unknown entry compression type %d", m.Compression)
	}
	if err != nil {
		return nil, fmt.Errorf("decompress %s entry: %w", m.Compression, err)
	}
	if len(dst) != int(size) {
		return nil, fmt.Errorf("decompressed entry size %d, expected %d", len(dst), size)
	}
	return dst, nil
}

// entryBuffer prevents a frame from expanding beyond its declared size.
type entryBuffer []byte

func (b *entryBuffer) Write(p []byte) (int, error) {
	if len(p) > cap(*b)-len(*b) {
		return 0, io.ErrShortBuffer
	}
	*b = append(*b, p...)
	return len(p), nil
}
