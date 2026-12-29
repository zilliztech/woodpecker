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

package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
)

func testLogDeletionLifecycle(t *testing.T) {
	md, e := newLockingTestProvider(t)
	defer e.client.Close()
	ctx := t.Context()
	kv := &beforeTxnKV{KV: e.client.KV}
	e.client.KV = kv

	t.Run("legacy record stays deleting until atomic publication", func(t *testing.T) {
		const name = "legacy"
		key := e.keyBuilder.BuildLogKey(name)
		// A pre-state protobuf containing only logId = 42.
		_, err := e.client.Put(ctx, key, "\x08\x2a")
		require.NoError(t, err)
		active, _, err := md.OpenLog(ctx, name)
		require.NoError(t, err)
		require.Equal(t, proto.LogState_LOG_STATE_ACTIVE, active.Metadata.State)
		active.Metadata.State = proto.LogState_LOG_STATE_DELETING
		require.ErrorIs(t, md.UpdateLogMeta(ctx, name, active), werr.ErrLogHandleInvalidState)
		active.Metadata.State = proto.LogState_LOG_STATE_ACTIVE

		target, err := md.BeginDeleteLog(ctx, name)
		require.NoError(t, err)
		require.Greater(t, target.Revision, active.Revision)
		require.Equal(t, proto.LogState_LOG_STATE_DELETING, target.Metadata.State)
		require.ErrorIs(t, md.CreateLog(ctx, name), werr.ErrMetadataCreateLogAlreadyExists)
		_, _, err = md.OpenLog(ctx, name)
		require.ErrorIs(t, err, werr.ErrLogBeingDeleted)
		require.ErrorIs(t, md.UpdateLogMeta(ctx, name, active), werr.ErrMetadataRevisionInvalid)
		active.Revision = target.Revision
		require.ErrorIs(t, md.UpdateLogMeta(ctx, name, active), werr.ErrLogBeingDeleted)

		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = md.FinishDeleteLog(cancelled, name, target)
		require.Error(t, err)
		retry, err := md.BeginDeleteLog(ctx, name)
		require.NoError(t, err)
		require.Equal(t, target.Revision, retry.Revision)
		require.EqualValues(t, 42, retry.Metadata.LogId)
		removed, err := md.FinishDeleteLog(ctx, name, retry)
		require.NoError(t, err)
		require.True(t, removed)
		archive, err := e.client.Get(ctx, e.keyBuilder.BuildLogDeletedKey(name, target.Revision))
		require.NoError(t, err)
		require.Len(t, archive.Kvs, 1)
		rev := archive.Kvs[0].ModRevision
		parked, err := decodeLogMeta(archive.Kvs[0].Value, rev)
		require.NoError(t, err)
		require.Equal(t, proto.LogState_LOG_STATE_DELETED, parked.Metadata.State)
		require.EqualValues(t, 42, parked.Metadata.LogId)
		before, err := e.client.Get(ctx, key, clientv3.WithRev(rev-1))
		require.NoError(t, err)
		require.Len(t, before.Kvs, 1)
		require.Equal(t, target.Revision, before.Kvs[0].ModRevision)
		after, err := e.client.Get(ctx, key, clientv3.WithRev(rev))
		require.NoError(t, err)
		require.Empty(t, after.Kvs)
		removed, err = md.FinishDeleteLog(ctx, name, target)
		require.NoError(t, err)
		require.False(t, removed)
	})

	t.Run("retry mark only for the same instance", func(t *testing.T) {
		const name = "competing"
		require.NoError(t, md.CreateLog(ctx, name))
		kv.beforeTxn = func() {
			require.NoError(t, md.DeleteLogMetadata(ctx, name, true))
			require.NoError(t, md.CreateLog(ctx, name))
		}
		target, err := md.BeginDeleteLog(ctx, name)
		require.NoError(t, err)
		require.Nil(t, target)
		replacement, _, err := md.OpenLog(ctx, name)
		require.NoError(t, err)
		kv.beforeTxn = func() {
			replacement.Metadata.TruncatedEntryId = 100
			require.NoError(t, md.UpdateLogMeta(ctx, name, replacement))
		}
		target, err = md.BeginDeleteLog(ctx, name)
		require.NoError(t, err)
		require.EqualValues(t, 100, target.Metadata.TruncatedEntryId)
		require.Equal(t, replacement.Metadata.LogId, target.Metadata.LogId)
		require.Equal(t, proto.LogState_LOG_STATE_DELETING, target.Metadata.State)
	})
	t.Run("delayed archive batch cannot outlive a competing hard delete", func(t *testing.T) {
		const name = "archiving"
		require.NoError(t, md.CreateLog(ctx, name))
		m, err := md.GetLogMeta(ctx, name)
		require.NoError(t, err)
		seg := &SegmentMeta{Metadata: &proto.SegmentMetadata{SegNo: 1}}
		require.NoError(t, md.StoreSegmentMetadata(ctx, name, m.Metadata.LogId, seg))
		target, err := md.BeginDeleteLog(ctx, name)
		require.NoError(t, err)
		// Let the snapshot complete, then remove its parent before the first batch.
		kv.beforeTxn = func() {
			kv.beforeTxn = func() {
				require.NoError(t, md.DeleteLogMetadata(ctx, name, true))
				require.NoError(t, md.CreateLog(ctx, name))
			}
		}
		removed, err := md.FinishDeleteLog(ctx, name, target)
		require.NoError(t, err)
		require.False(t, removed)
		replacement, _, err := md.OpenLog(ctx, name)
		require.NoError(t, err)
		require.NotEqual(t, m.Metadata.LogId, replacement.Metadata.LogId)
		archive, err := e.client.Get(ctx, e.keyBuilder.BuildLogDeletedKey(name, target.Revision), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Empty(t, archive.Kvs)
	})

	t.Run("late writer close cannot release a replacement lease", func(t *testing.T) {
		const name = "writer"
		require.NoError(t, md.CreateLog(ctx, name))
		first, err := md.GetLogMeta(ctx, name)
		require.NoError(t, err)
		oldLock, err := md.AcquireLogWriterLock(ctx, name, first.Metadata.LogId)
		require.NoError(t, err)
		require.NoError(t, md.DeleteLogMetadata(ctx, name, false))
		owner, err := e.client.Get(ctx, oldLock.mutex.Key())
		require.NoError(t, err)
		require.Empty(t, owner.Kvs)

		require.NoError(t, md.CreateLog(ctx, name))
		second, err := md.GetLogMeta(ctx, name)
		require.NoError(t, err)
		newLock, err := md.AcquireLogWriterLock(ctx, name, second.Metadata.LogId)
		require.NoError(t, err)
		require.NotSame(t, oldLock, newLock)
		require.False(t, oldLock.IsValid())
		_, err = md.AcquireLogWriterLock(ctx, name, first.Metadata.LogId)
		require.ErrorIs(t, err, werr.ErrSegmentFenced)
		require.NoError(t, md.ReleaseLogWriterLock(ctx, name, oldLock))
		owner, err = e.client.Get(ctx, newLock.mutex.Key())
		require.NoError(t, err)
		require.Len(t, owner.Kvs, 1)
		require.True(t, newLock.IsValid())
		require.NoError(t, md.ReleaseLogWriterLock(ctx, name, newLock))
	})
}
