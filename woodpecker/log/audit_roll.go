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
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/werr"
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

func (l *logHandleImpl) selectWritableQuorum(ctx context.Context, pools []config.QuorumBufferPool, trigger *auditRoll) (*writableQuorum, error) {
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
	// Discovery may relax soft exclusions on insufficient capacity. A
	// decommission roll cannot do so, even if an append wins the retry.
	if trigger != nil {
		for _, node := range trigger.draining {
			if slices.Contains(info.GetNodes(), node) {
				return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg("selected quorum contains a draining replica")
			}
		}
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

// Keep the trigger, never a previously selected quorum. Each retry must
// reselect against the latest seeds and recheck ownership before creating.
type auditRoll struct {
	reason   string
	draining []string
}

// rollFromAudit selects a service quorum before stopping admission. A slow
// seed must not hold the log lock or block the rest of the audit indefinitely.
func (l *logHandleImpl) rollFromAudit(ctx context.Context, current segment.SegmentHandle, trigger *auditRoll, pools []config.QuorumBufferPool, notify func(context.Context, string)) error {
	reason, draining := trigger.reason, trigger.draining
	var next *writableQuorum
	checkCtx := ctx
	if l.cfg.Woodpecker.Storage.IsStorageService() {
		// Discovery gets its own deadline. Keep the writer context for the
		// metadata transaction even if replica health checks took a full tick.
		var cancel context.CancelFunc
		checkCtx, cancel = context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if checkCtx.Err() != nil {
			return nil
		}
		excluded := draining
		if src, ok := current.(unreachableReplicaSource); ok {
			excluded = slices.Concat(excluded, src.UnreachableReplicas())
		}
		if len(excluded) > 0 {
			checkCtx = quorum.WithExcludedEndpoints(checkCtx, excluded)
		}
		var err error
		next, err = l.selectWritableQuorum(quorum.WithAuditSeedBudget(checkCtx, pools), pools, trigger)
		if err != nil || checkCtx.Err() != nil || len(next.info.GetNodes()) == 0 {
			logger.Ctx(ctx).Debug("deferring roll until a quorum is available", zap.Int64("logId", l.Id), zap.String("reason", reason), zap.Error(err))
			return nil
		}
	}
	// An append may have started its own roll during selection. Leave
	// a busy handle for the next tick instead of waiting behind discovery.
	if !l.TryLock() {
		return nil
	}
	defer l.Unlock()
	if checkCtx.Err() != nil || l.SegmentHandles[l.WritableSegmentId] != current {
		return nil
	}
	// Only the audit that stopped admission may resume its failed create.
	// Ignore unrelated forced rolls and selections overtaken by another tick.
	if l.pendingAuditRoll != trigger && current.IsForceRollingReady(ctx) {
		return nil
	}
	if next != nil && !sameSeedPools(next.pools, l.cfg.Woodpecker.Client.Quorum.BufferPools.Get()) {
		return nil
	}
	logger.Ctx(ctx).Info("auditor rolling writable segment",
		zap.String("logName", l.Name), zap.Int64("logId", l.Id), zap.Int64("segmentId", current.GetId(ctx)),
		zap.String("reason", reason), zap.Int64("segmentAgeMs", time.Now().UnixMilli()-l.lastRolloverTimeMs.Load()),
		zap.Int("intervalSeconds", l.cfg.Woodpecker.Client.SegmentRollingPolicy.MaxInterval.Seconds()))
	_, err := l.rollWritableSegmentUnsafe(ctx, current, reason, next, notify)
	if next != nil && werr.ErrMetadataCreateSegment.Is(err) {
		l.pendingAuditRoll = trigger
	} else {
		l.pendingAuditRoll = nil
	}
	return err
}
