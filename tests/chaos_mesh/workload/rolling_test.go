package workload

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/metrics"
	"github.com/zilliztech/woodpecker/woodpecker/segment"
)

func TestPhaseRollingSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "client.yaml")
	const fixture = "woodpecker:\n  client:\n    segmentRollingPolicy:\n      maxSize: 1000\n"
	require.NoError(t, os.WriteFile(path, []byte(fixture), 0o600))

	for _, tc := range []struct {
		phase string
		want  config.ByteSize
	}{
		{"warmup", 4096},
		{"under-chaos", 1000},
		{"recovery", 4096},
		{"verify", 1000},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			cfg := loadPhaseConfig(t, path, tc.phase)
			require.Equal(t, tc.want, cfg.Woodpecker.Client.SegmentRollingPolicy.MaxSize)
		})
	}
}

func TestCompletedRolls(t *testing.T) {
	cfg := &config.Configuration{}
	cfg.Minio.BucketName = "chaos-test"
	cfg.Minio.RootPath = "logs"
	const ns = "chaos-test/logs"
	defer metrics.WpSegmentRolledTotal.DeletePartialMatch(prometheus.Labels{"log_ns": ns})

	require.Zero(t, completedRolls(cfg, 7))
	metrics.WpSegmentRolledTotal.WithLabelValues(ns, "7", segment.RollReasonSize).Add(3)
	metrics.WpSegmentRolledTotal.WithLabelValues(ns, "7", segment.RollReasonForce).Inc()
	metrics.WpSegmentRolledTotal.WithLabelValues(ns, "8", segment.RollReasonBlocks).Inc()
	require.Equal(t, 4, completedRolls(cfg, 7))
	require.Equal(t, 1, completedRolls(cfg, 8))
}
