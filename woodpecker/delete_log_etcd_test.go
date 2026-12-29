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

package woodpecker

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/mocks/mocks_objectstorage"
	"github.com/zilliztech/woodpecker/proto"
)

// Exercise the SDK against real etcd transactions, controlling only when object cleanup finishes.
func TestDeleteLogSync_Lifecycle(t *testing.T) {
	u := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	ec := embed.NewConfig()
	ec.Dir, ec.LogLevel = t.TempDir(), "error"
	ec.ListenClientUrls, ec.AdvertiseClientUrls = []url.URL{u}, []url.URL{u}
	ec.ListenPeerUrls, ec.AdvertisePeerUrls = []url.URL{u}, []url.URL{u}
	ec.InitialCluster = ec.Name + "=" + u.String()
	server, err := embed.StartEtcd(ec)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(10 * time.Second):
		t.Fatal("test etcd did not become ready")
	}

	newClient := func(t *testing.T) (*woodpeckerClient, *mocks_objectstorage.ObjectStorage) {
		t.Helper()
		cfg, err := config.NewConfiguration()
		require.NoError(t, err)
		cfg.Woodpecker.Storage.Type = "service"
		cfg.Woodpecker.Client.DirectRead.Enabled = false
		cfg.Woodpecker.Meta.Prefix = t.Name() // isolate the two scenarios
		cli := v3client.New(server.Server)
		t.Cleanup(func() { _ = cli.Close() })
		md := meta.NewMetadataProvider(t.Context(), cli, cfg)
		t.Cleanup(func() { _ = md.Close() })
		require.NoError(t, md.InitIfNecessary(t.Context()))
		storage := mocks_objectstorage.NewObjectStorage(t)
		return &woodpeckerClient{cfg: cfg, Metadata: md, cleanupStorageClient: storage}, storage
	}

	t.Run("delayed delete preserves replacement and its segments", func(t *testing.T) {
		ctx := t.Context()
		const name = "recreated"
		a, storeA := newClient(t)
		b, storeB := newClient(t)
		cfg := a.cfg
		require.NoError(t, a.CreateLog(ctx, name))
		original, err := a.Metadata.GetLogMeta(ctx, name)
		require.NoError(t, err)
		prefix := logObjectPrefix(cfg.Minio.RootPath, original.Metadata.LogId)
		storeB.EXPECT().
			WalkWithObjects(mock.Anything, cfg.Minio.BucketName, prefix, true, mock.Anything, mock.Anything, mock.Anything).
			Return(nil).Once()

		// Finish B's delete and recreate the name while A is still sweeping the old prefix.
		var replacementID int64
		storeA.EXPECT().
			WalkWithObjects(mock.Anything, cfg.Minio.BucketName, prefix, true, mock.Anything, mock.Anything, mock.Anything).
			Run(func(context.Context, string, string, bool, objectstorage.ChunkObjectWalkFunc, string, string) {
				stats, err := b.DeleteLogSync(ctx, name)
				require.NoError(t, err)
				require.Equal(t, 1, stats.Logs)
				require.NoError(t, b.CreateLog(ctx, name))
				replacement, err := b.Metadata.GetLogMeta(ctx, name)
				require.NoError(t, err)
				replacementID = replacement.Metadata.LogId
				require.NotEqual(t, original.Metadata.LogId, replacementID)
				require.NoError(t, b.Metadata.StoreSegmentMetadata(ctx, name, replacementID, &meta.SegmentMeta{
					Metadata: &proto.SegmentMetadata{SegNo: 0, LastEntryId: 10, State: proto.SegmentState_Completed},
				}))
			}).Return(nil).Once()
		stats, err := a.DeleteLogSync(ctx, name)
		require.NoError(t, err)
		current, err := a.Metadata.GetLogMeta(ctx, name)
		require.NoError(t, err)
		require.Equal(t, replacementID, current.Metadata.LogId)
		segment, err := a.Metadata.GetSegmentMetadata(ctx, name, 0)
		require.NoError(t, err)
		require.EqualValues(t, 10, segment.Metadata.LastEntryId)
		require.Zero(t, stats.Logs)
		parked, err := a.Metadata.ListParkedLogIds(ctx)
		require.NoError(t, err)
		require.Contains(t, parked, original.Metadata.LogId)
		require.NotContains(t, parked, replacementID)
	})

	t.Run("bulk delete resumes failed cleanup", func(t *testing.T) {
		ctx := t.Context()
		const name = "retry"
		c, store := newClient(t)
		cfg := c.cfg
		require.NoError(t, c.CreateLog(ctx, name))
		original, err := c.Metadata.GetLogMeta(ctx, name)
		require.NoError(t, err)
		prefix := logObjectPrefix(cfg.Minio.RootPath, original.Metadata.LogId)
		fail := errors.New("object listing failed")
		store.EXPECT().
			WalkWithObjects(mock.Anything, cfg.Minio.BucketName, prefix, true, mock.Anything, mock.Anything, mock.Anything).
			Return(fail).Once()
		stats, err := c.DeleteLogSync(ctx, name)
		require.ErrorIs(t, err, fail)
		require.Zero(t, stats.Logs)
		pending, err := c.Metadata.GetLogMeta(ctx, name)
		require.NoError(t, err)
		require.Equal(t, original.Metadata.LogId, pending.Metadata.LogId)
		require.Equal(t, proto.LogState_LOG_STATE_DELETING, pending.Metadata.State)

		// A fresh client cannot open the pending log but must still discover it for cleanup.
		retry, retryStore := newClient(t)
		_, err = retry.OpenLog(ctx, name)
		require.ErrorIs(t, err, werr.ErrLogBeingDeleted)
		retryStore.EXPECT().
			WalkWithObjects(mock.Anything, cfg.Minio.BucketName, prefix, true, mock.Anything, mock.Anything, mock.Anything).
			Return(nil).Once()
		stats, err = retry.DeleteAllLogsSync(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, stats.Logs)
		exists, err := c.LogExists(ctx, name)
		require.NoError(t, err)
		require.False(t, exists)
	})
}
