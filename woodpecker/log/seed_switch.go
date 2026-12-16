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
	"context"
	"slices"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/quorum"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

// A seed is a discovery entry point, not necessarily a member of the quorum.
// Keep the exact discovery input with the result until the segment is published.
type writableQuorum struct {
	info  *proto.QuorumInfo
	pools []config.QuorumBufferPool
}

func (l *logHandleImpl) selectWritableQuorum(ctx context.Context, pools []config.QuorumBufferPool) (*writableQuorum, error) {
	if l.cfg.Woodpecker.Storage.IsStorageService() {
		pools = slices.Clone(pools)
		for i := range pools {
			pools[i].Seeds = slices.Clone(pools[i].Seeds)
		}
		ctx = quorum.WithBufferPools(ctx, pools)
	}
	info, err := l.selectQuorumFunc(ctx)
	if err != nil {
		return nil, err
	}
	return &writableQuorum{info: info, pools: pools}, nil
}

// Pool order affects cross-region placement. Discovery shuffles seeds within a
// pool, so changing their order or repeating an address is not a switch.
func sameSeedPools(a, b []config.QuorumBufferPool) bool {
	return slices.EqualFunc(a, b, func(x, y config.QuorumBufferPool) bool {
		if x.Name != y.Name {
			return false
		}
		if slices.Equal(x.Seeds, y.Seeds) {
			return true
		}
		xs := slices.Sorted(slices.Values(x.Seeds))
		ys := slices.Sorted(slices.Values(y.Seeds))
		return slices.Equal(slices.Compact(xs), slices.Compact(ys))
	})
}

// A busy writer can be checked on the next pass. Never wait for an append
// or metadata write just to compare the current segment's discovery input.
func (l *logHandleImpl) changedSeedPools(ctx context.Context) (segment.SegmentHandle, []config.QuorumBufferPool) {
	if !l.cfg.Woodpecker.Storage.IsStorageService() || !l.TryRLock() {
		return nil, nil
	}
	current, previous := l.SegmentHandles[l.WritableSegmentId], l.writablePools
	l.RUnlock()
	if current == nil || ctx.Err() != nil {
		return nil, nil
	}
	pools := l.cfg.Woodpecker.Client.Quorum.BufferPools.Get()
	if sameSeedPools(previous, pools) || current.IsForceRollingReady(ctx) {
		return nil, nil
	}
	return current, pools
}
