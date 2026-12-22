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
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/client"
)

const readinessTimeout = 30 * time.Second

// WaitForWoodpeckerReady is for phases that require the entire cluster.
// A successful SelectNodes on one seed says nothing about the other gRPC servers.
func (cc *ChaosCluster) WaitForWoodpeckerReady(t *testing.T, timeout time.Duration) {
	t.Helper()
	cfg := cc.NewConfig(t)
	want := cfg.Woodpecker.Client.Quorum.GetEnsembleSize()
	send, recv, _, _ := cfg.Woodpecker.ResolveClientGRPCMessageSizes()
	pool := client.NewLogStoreClientPool(send, recv, client.WithGRPCClientConfig(cfg.Woodpecker.Client.GRPC))
	defer pool.Close(context.Background())

	// Check container state in a single bounded call, including etcd and MinIO on full restart.
	args := []string{"inspect", "--type", "container", "-f", `{{if ne .State.Status "running"}}{{.Name}}={{.State.Status}}{{end}}`}
	args = append(args, cc.AllContainers()...)
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	err := waitForStableReadiness(ctx, func(ctx context.Context) error {
		out, err := exec.CommandContext(ctx, "docker", args...).Output()
		if err != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				return fmt.Errorf("docker inspect: %w (%s)", err, strings.TrimSpace(string(exit.Stderr)))
			}
			return fmt.Errorf("docker inspect: %w", err)
		}
		if stopped := strings.TrimSpace(string(out)); stopped != "" {
			return fmt.Errorf("containers not running: %s", stopped)
		}
		return cc.checkNodeSelection(ctx, pool, want)
	})
	if err != nil {
		t.Fatalf("Woodpecker cluster not ready within %v: %v", timeout, err)
	}
	t.Logf("All %d Woodpecker nodes passed two SelectNodes checks in %v", len(cc.Nodes), time.Since(start).Round(time.Millisecond))
}

func waitForStableReadiness(ctx context.Context, probe func(context.Context) error) error {
	var lastErr error
	previousOK := false
	for {
		err := probe(ctx)
		if err != nil {
			lastErr = err
		} else if previousOK && ctx.Err() == nil {
			return nil
		}
		previousOK = err == nil
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("%w, last failed check: %v", ctx.Err(), lastErr)
			}
			return fmt.Errorf("%w before two consecutive successful checks", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

func (cc *ChaosCluster) checkNodeSelection(ctx context.Context, pool client.LogStoreClientPool, want int) error {
	var wg sync.WaitGroup
	errs := make([]error, len(cc.Nodes))
	for i, node := range cc.Nodes {
		wg.Go(func() {
			addr := fmt.Sprintf("localhost:%d", node.ServicePort)
			if err := checkSelectNodes(ctx, pool, addr, want); err != nil {
				errs[i] = fmt.Errorf("%s (%s): %w", node.ContainerName, addr, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func checkSelectNodes(ctx context.Context, pool client.LogStoreClientPool, addr string, want int) error {
	cl, err := pool.GetLogStoreClient(ctx, addr)
	if err != nil {
		return err
	}
	nodes, err := cl.SelectNodes(ctx, proto.StrategyType_RANDOM, proto.AffinityMode_SOFT, []*proto.NodeFilter{{Limit: int32(want)}})
	if err != nil {
		return fmt.Errorf("SelectNodes: %w", err)
	}
	distinct := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		if endpoint := node.GetEndpoint(); endpoint != "" {
			distinct[endpoint] = true
		}
	}
	if len(distinct) < want {
		return fmt.Errorf("SelectNodes returned %d distinct endpoints, need %d", len(distinct), want)
	}
	return nil
}
