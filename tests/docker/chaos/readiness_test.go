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

package chaos

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/client"
)

func TestReadinessRequiresConsecutiveSuccesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		calls := 0
		err := waitForStableReadiness(ctx, func(context.Context) error {
			calls++
			if calls == 2 {
				return errors.New("node restarted")
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 4, calls)
		require.Equal(t, 3*time.Second, time.Since(start))
	})
}

func TestReadinessTimeoutReportsLastFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		err := waitForStableReadiness(ctx, func(context.Context) error {
			return errors.New("woodpecker-node4 unavailable")
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "woodpecker-node4 unavailable")
	})
}

type readinessServer struct {
	proto.UnimplementedLogStoreServer
	response *proto.SelectNodesResponse
}

func (s *readinessServer) SelectNodes(context.Context, *proto.SelectNodesRequest) (*proto.SelectNodesResponse, error) {
	return s.response, nil
}

func TestReadinessChecksEveryNode(t *testing.T) {
	serve := func(response *proto.SelectNodesResponse) int {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer()
		proto.RegisterLogStoreServer(server, &readinessServer{response: response})
		t.Cleanup(server.Stop)
		go func() { _ = server.Serve(listener) }()
		return listener.Addr().(*net.TCPAddr).Port
	}
	cluster := NewChaosCluster(t)
	pool := client.NewLogStoreClientPool(1<<20, 1<<20)
	defer pool.Close(context.Background())
	healthy := &proto.SelectNodesResponse{
		Status: werr.Success(),
		Nodes:  []*proto.NodeMeta{{Endpoint: "a"}, {Endpoint: "b"}, {Endpoint: "c"}},
	}
	for i := range cluster.Nodes {
		cluster.Nodes[i].ServicePort = serve(healthy)
	}
	require.NoError(t, cluster.checkNodeSelection(t.Context(), pool, 3))

	// Even when the first seeds work, a failed selection or a short ensemble must block readiness.
	cluster.Nodes[2].ServicePort = serve(&proto.SelectNodesResponse{Status: werr.Status(werr.ErrServiceInsufficientQuorum)})
	cluster.Nodes[3].ServicePort = serve(&proto.SelectNodesResponse{
		Status: werr.Success(),
		Nodes:  []*proto.NodeMeta{{Endpoint: "a"}, {Endpoint: "a"}, {}, {Endpoint: "b"}},
	})
	err := cluster.checkNodeSelection(t.Context(), pool, 3)
	require.ErrorContains(t, err, "woodpecker-node3")
	require.ErrorContains(t, err, "woodpecker-node4")
	require.ErrorContains(t, err, "2 distinct endpoints, need 3")
}
