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
	"time"

	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

type drainChecker interface {
	DrainingEndpoints(ctx context.Context, nodes []string, ttl time.Duration) []string
}

// A positive lifecycle response takes precedence even after the interval
// expires. The new segment must leave the retiring replica behind.
func (l *logHandleImpl) drainingReplicas(ctx context.Context, current segment.SegmentHandle) []string {
	checker, ok := l.ClientPool.(drainChecker)
	if !ok || !l.cfg.Woodpecker.Storage.IsStorageService() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	q, err := current.GetQuorumInfo(ctx)
	if err != nil {
		return nil
	}
	interval := time.Duration(l.cfg.Woodpecker.Client.Auditor.MaxInterval.Seconds()) * time.Second
	return checker.DrainingEndpoints(ctx, q.GetNodes(), min(interval/2, 5*time.Second))
}
