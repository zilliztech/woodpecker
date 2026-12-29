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

	"github.com/zilliztech/woodpecker/common/etcd"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
)

// Interleave a second client's change before the next transaction reaches etcd.
type beforeTxnKV struct {
	clientv3.KV
	beforeTxn func()
}

func (k *beforeTxnKV) Txn(ctx context.Context) clientv3.Txn {
	if hook := k.beforeTxn; hook != nil {
		k.beforeTxn = nil
		hook()
	}
	return k.KV.Txn(ctx)
}

func testSegmentParentIdentity(t *testing.T) {
	md, e := newLockingTestProvider(t)
	defer e.client.Close()
	cli, err := etcd.GetEmbedEtcdClient()
	require.NoError(t, err)
	defer cli.Close()
	other := NewMetadataProvider(t.Context(), cli, testMetaCfg(t))
	kv := &beforeTxnKV{KV: e.client.KV}
	e.client.KV = kv

	t.Run("recreated name", func(t *testing.T) {
		ctx := t.Context()
		const name = "replacement"
		require.NoError(t, md.CreateLog(ctx, name))
		old, err := md.GetLogMeta(ctx, name)
		require.NoError(t, err)
		oldID := old.Metadata.LogId
		require.NoError(t, other.DeleteLogMetadata(ctx, name, true))
		require.NoError(t, other.CreateLog(ctx, name))
		current, err := other.GetLogMeta(ctx, name)
		require.NoError(t, err)
		require.NotEqual(t, oldID, current.Metadata.LogId)

		seg := &SegmentMeta{Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active}}
		require.ErrorIs(t, md.StoreSegmentMetadata(ctx, name, oldID, seg), werr.ErrSegmentFenced)
		require.NoError(t, other.StoreSegmentMetadata(ctx, name, current.Metadata.LogId, seg))
		// Even with the replacement segment's current revision an old handle
		// must not be able to update or remove it.
		seg.Metadata.State = proto.SegmentState_Completed
		require.ErrorIs(t, md.UpdateSegmentMetadata(ctx, name, oldID, seg, proto.SegmentState_Active), werr.ErrSegmentFenced)
		require.ErrorIs(t, md.DeleteSegmentMetadata(ctx, name, oldID, 0, proto.SegmentState_Active), werr.ErrSegmentFenced)
		got, err := other.GetSegmentMetadata(ctx, name, 0)
		require.NoError(t, err)
		require.Equal(t, proto.SegmentState_Active, got.Metadata.State)
	})

	for _, op := range []string{"store", "update", "delete"} {
		for _, change := range []string{"truncation", "deletion"} {
			t.Run(op+"/"+change, func(t *testing.T) {
				ctx := t.Context()
				name := op + "-" + change
				require.NoError(t, md.CreateLog(ctx, name))
				parent, err := other.GetLogMeta(ctx, name)
				require.NoError(t, err)
				id := parent.Metadata.LogId
				seg := &SegmentMeta{Metadata: &proto.SegmentMetadata{State: proto.SegmentState_Active}}
				if op != "store" {
					require.NoError(t, md.StoreSegmentMetadata(ctx, name, id, seg))
				}
				initialRevision := seg.Revision
				kv.beforeTxn = func() {
					if change == "deletion" {
						_, err := other.BeginDeleteLog(ctx, name)
						require.NoError(t, err)
					} else {
						parent.Metadata.TruncatedSegmentId = 0
						parent.Metadata.TruncatedEntryId = 0
						require.NoError(t, other.UpdateLogMeta(ctx, name, parent))
					}
				}
				switch op {
				case "store":
					err = md.StoreSegmentMetadata(ctx, name, id, seg)
				case "update":
					seg.Metadata.State = proto.SegmentState_Completed
					err = md.UpdateSegmentMetadata(ctx, name, id, seg, proto.SegmentState_Active)
				case "delete":
					err = md.DeleteSegmentMetadata(ctx, name, id, 0, proto.SegmentState_Active)
				}
				require.Nil(t, kv.beforeTxn)
				if change == "deletion" {
					require.ErrorIs(t, err, werr.ErrLogBeingDeleted)
					require.Equal(t, initialRevision, seg.Revision)
				} else {
					require.NoError(t, err)
				}
				got, err := other.GetSegmentMetadata(ctx, name, 0)
				if (change == "deletion" && op == "store") || (change == "truncation" && op == "delete") {
					require.ErrorIs(t, err, werr.ErrSegmentNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, seg.Revision, got.Revision)
				}
			})
		}
	}
}
