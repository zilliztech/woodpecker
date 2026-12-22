package workload

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zilliztech/woodpecker/mocks/mocks_woodpecker/mocks_log_handle"
	"github.com/zilliztech/woodpecker/woodpecker/log"
)

func TestReadNextForVerifyRecovers(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "connection refused")
	synctest.Test(t, func(t *testing.T) {
		r := mocks_log_handle.NewLogReader(t)
		r.EXPECT().GetName().Return("verify-test").Maybe()
		want := &log.LogMessage{Payload: []byte("entry-2")}
		r.EXPECT().ReadNext(mock.Anything).Return(nil, unavailable).Twice()
		r.EXPECT().ReadNext(mock.Anything).Return(want, nil).Once()
		start := time.Now()
		got, err := readNextForVerify(t.Context(), t, r)
		require.NoError(t, err)
		require.Same(t, want, got)
		require.Equal(t, 3*time.Second, time.Since(start))
	})
}

func TestReadNextForVerifyLimitsRetries(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "connection refused")
	synctest.Test(t, func(t *testing.T) {
		r := mocks_log_handle.NewLogReader(t)
		r.EXPECT().GetName().Return("verify-test").Maybe()
		r.EXPECT().ReadNext(mock.Anything).Return(nil, unavailable).Times(6)
		start := time.Now()
		_, err := readNextForVerify(t.Context(), t, r)
		require.ErrorIs(t, err, unavailable)
		require.Equal(t, 15*time.Second, time.Since(start))
	})
}

func TestReadNextForVerifyRejectsPermanentError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := mocks_log_handle.NewLogReader(t)
		permanent := status.Error(codes.DataLoss, "corrupt record")
		r.EXPECT().ReadNext(mock.Anything).Return(nil, permanent).Once()
		_, err := readNextForVerify(t.Context(), t, r)
		require.ErrorIs(t, err, permanent)
	})
}

func TestReadNextForVerifyHonorsDeadline(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "connection refused")
	synctest.Test(t, func(t *testing.T) {
		r := mocks_log_handle.NewLogReader(t)
		r.EXPECT().GetName().Return("verify-test").Maybe()
		r.EXPECT().ReadNext(mock.Anything).Return(nil, unavailable).Once()
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := readNextForVerify(ctx, t, r)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
