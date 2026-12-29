// Copyright (C) 2025 Zilliz. All rights reserved.
//
// This file is part of the Woodpecker project.
//
// Woodpecker is dual-licensed under the GNU Affero General Public License v3.0
// (AGPLv3) and the Server Side Public License v1 (SSPLv1). You may use this
// file under either license, at your option.
//
// AGPLv3 License: https://www.gnu.org/licenses/agpl-3.0.html
// SSPLv1 License: https://www.mongodb.com/licensing/server-side-public-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under these licenses is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the license texts for specific language governing permissions and
// limitations under the licenses.

package disk

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/werr"
)

func TestLocalFileWriter_FenceOwnLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		ctx := t.Context()
		w, err := NewLocalFileWriter(ctx, dir, 1, 0, localWriterTestConfig(t, dir))
		require.NoError(t, err)
		defer w.Close(ctx)

		for id := int64(0); id < 3; id++ {
			_, err = w.WriteDataAsync(ctx, id, []byte("data"), nil)
			require.NoError(t, err)
		}
		require.EqualValues(t, -1, w.GetLastEntryId(ctx), "entries should still be buffered")
		require.FileExists(t, getSegmentLockPath(dir, 1, 0))

		// The flush should drain well within the five-second wait for another writer.
		fenceCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		last, err := w.Fence(fenceCtx)
		require.NoError(t, err)
		require.NoError(t, fenceCtx.Err())
		require.EqualValues(t, 2, last)
		require.FileExists(t, getFenceFlagPath(dir, 1, 0))
		_, err = w.WriteDataAsync(ctx, 3, []byte("late"), nil)
		require.ErrorIs(t, err, werr.ErrSegmentFenced)
	})
}

func TestLocalFileWriter_FenceRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		cfg := localWriterTestConfig(t, dir)
		ctx := t.Context()
		owner, err := NewLocalFileWriter(ctx, dir, 1, 0, cfg)
		require.NoError(t, err)
		defer owner.Close(ctx)
		recovery, err := NewLocalFileWriterWithMode(ctx, dir, 1, 0, cfg, true)
		require.NoError(t, err)
		defer recovery.Close(ctx)

		// A separate recovery writer must wait even if the owner is in this process.
		fenceCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, err = recovery.Fence(fenceCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.FileExists(t, getFenceFlagPath(dir, 1, 0))

		// Model the window between unlocking and removing write.lock in Close.
		// A retained lock handle alone does not establish ownership.
		require.NoError(t, owner.lockFile.Unlock())
		start := time.Now()
		_, err = owner.Fence(ctx)
		require.NoError(t, err)
		require.GreaterOrEqual(t, time.Since(start), 5*time.Second)

		// A leftover lock file still requires the full wait on recovery retry.
		start = time.Now()
		_, err = recovery.Fence(ctx)
		require.NoError(t, err)
		require.Equal(t, 5*time.Second, time.Since(start))

		// Once the lock file is gone, recovery has no one to wait for.
		require.NoError(t, owner.Close(ctx))
		require.NoFileExists(t, getSegmentLockPath(dir, 1, 0))
		start = time.Now()
		_, err = recovery.Fence(ctx)
		require.NoError(t, err)
		require.Less(t, time.Since(start), time.Second)
	})
}

func TestLocalFileWriter_FenceOwnLockMarkerFailure(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	w, err := NewLocalFileWriter(ctx, dir, 1, 0, localWriterTestConfig(t, dir))
	require.NoError(t, err)
	defer w.Close(ctx)

	require.NoError(t, os.Mkdir(getFenceFlagPath(dir, 1, 0), 0o755))
	_, err = w.Fence(ctx)
	require.ErrorContains(t, err, "not a regular file")
}

func TestLocalFileWriter_FenceOwnLockDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		w, err := NewLocalFileWriter(t.Context(), dir, 1, 0, localWriterTestConfig(t, dir))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		defer w.Close(ctx)

		_, err = w.WriteDataAsync(ctx, 0, []byte("pending"), nil)
		require.NoError(t, err)
		// Stop the worker before it can acknowledge the flush barrier.
		w.runCancel()
		synctest.Wait()
		_, err = w.Fence(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoFileExists(t, getFenceFlagPath(dir, 1, 0))
	})
}

func TestLocalFileWriter_RepeatFenceDuringClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		ctx := t.Context()
		w, err := NewLocalFileWriter(ctx, dir, 1, 0, localWriterTestConfig(t, dir))
		require.NoError(t, err)
		_, err = w.Fence(ctx)
		require.NoError(t, err)

		// A repeat fence on the drained writer may observe either side of Unlock.
		done := make(chan error, 1)
		go func() { done <- w.Close(ctx) }()
		_, err = w.Fence(ctx)
		require.NoError(t, err)
		require.NoError(t, <-done)
		require.NoFileExists(t, getSegmentLockPath(dir, 1, 0))
	})
}
