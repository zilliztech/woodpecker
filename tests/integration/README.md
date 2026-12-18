# Integration Tests

## Overview

The integration test suite provides comprehensive end-to-end testing for Woodpecker, validating functionality across different storage backends, deployment modes, and component interactions. These tests ensure that all parts of the system work correctly together in realistic scenarios.

## Prerequisites

### Required External Services
- **Etcd**: Metadata storage and distributed coordination
- **MinIO/S3**: Object storage for segment persistence

### Optional Monitoring Stack
- **Prometheus**: Metrics collection
- **Grafana**: Metrics visualization
- **Jaeger**: Distributed tracing

### Docker Compose Setup Example

For local testing, use the following `docker-compose.yaml` to set up external dependencies:

```yaml
version: '3.5'

services:
  jaeger:
    image: ${REGISTRY:-}jaegertracing/jaeger:${JAEGER_VERSION:-latest}
    command:
      - --set=receivers.otlp.protocols.grpc.endpoint="0.0.0.0:4317"
      - --set=receivers.otlp.protocols.http.endpoint="0.0.0.0:4318"
    ports:
      - "16686:16686"
      - "4317:4317"
      - "4318:4318"
    environment:
      - LOG_LEVEL=debug

  etcd:
    container_name: milvus-etcd
    image: bitnami/etcd:3.5.16
    environment:
      - ETCD_AUTO_COMPACTION_MODE=revision
      - ETCD_AUTO_COMPACTION_RETENTION=1000
      - ETCD_QUOTA_BACKEND_BYTES=4294967296
      - ETCD_SNAPSHOT_COUNT=50000
      - ETCD_EXPERIMENTAL_ENABLE_DISTRIBUTED_TRACING=true
      - ETCD_EXPERIMENTAL_DISTRIBUTED_TRACING_SAMPLING_RATE=1000000
      - ETCD_EXPERIMENTAL_DISTRIBUTED_TRACING_ADDRESS=jaeger:4317
      - ETCD_EXPERIMENTAL_DISTRIBUTED_TRACING_SERVICE_NAME=etcd
      - ETCD_EXPERIMENTAL_DISTRIBUTED_TRACING_INSTANCE_ID=etcd1
    ports:
      - "2379:2379"
    volumes:
      - ${DOCKER_VOLUME_DIRECTORY:-.}/volumes/etcd2:/etcd
    command: etcd 
    healthcheck:
      test: ["CMD", "etcdctl", "endpoint", "health"]
      interval: 30s
      timeout: 20s
      retries: 3
    depends_on:
      - "jaeger"

  minio:
    container_name: milvus-minio
    image: milvusdb/minio:RELEASE.2024-12-18T13-15-44Z 
    environment:
      MINIO_ACCESS_KEY: minioadmin
      MINIO_SECRET_KEY: minioadmin
      MINIO_TRACING_ENABLED: 1
      MINIO_TRACING_ENDPOINT: http://jaeger:4318
      MINIO_TRACING_COLLECTOR_TYPE: jaeger
      MINIO_PROFILING: "cpu,mem,block,goroutine"
      MINIO_PPROF_ADDR: ":6060"
      MINIO_CI_CD: true
      MINIO_SUBNET_LICENSE: ""
    ports:
      - "9001:9001"
      - "9000:9000"
      - "6060:6060"
    volumes:
      - ${DOCKER_VOLUME_DIRECTORY:-.}/volumes/minio:/minio_data
    command: minio server /minio_data --console-address ":9001"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 30s
      timeout: 20s
      retries: 3
    depends_on:
      - "jaeger"

networks:
  default:
    name: milvus
```

## Test Categories

### Service decommission with an idle writer

Configure etcd and MinIO in `config/woodpecker.yaml` and run from the repository root.

```bash
go test -race -count=1 -v -timeout=4m \
  -run '^TestServiceUpgrade_DecommissionRolls(Idle|Empty)Segment$' ./tests/integration
```

The test starts four service nodes, writes one entry to a three-replica segment
and leaves the writer open without further appends. It checks that a replica
has a non-empty local WAL before requesting decommission. With the regular
600 s roll interval and 10 s auditor, the test allows 35 s for an early roll
with reason `decommission`. The new quorum must exclude the retiring node.

The test logs elapsed times from the request to handoff, old segment sealing
and the node reaching `decommissioned` with `safe_to_terminate=true`. It then
reads the original entry through a fresh handle. The deadlines apply to this
isolated cluster. Other segments can keep a production node draining longer.

The empty-segment case uses a 3 s roll interval and a 2 s auditor. It waits
for a timed roll, lets the empty successor age past its interval and verifies
that it stays put. Retiring one replica must then trigger exactly one roll.
The test checks the old segment's sealed boundary at entry -1, the replacement
quorum, the next write at entry 0 and a reader crossing the empty segment.

### Service OpenWriter recovery under a single-node failure

With etcd and MinIO configured in `config/woodpecker.yaml`, run:

```bash
go test ./tests/integration \
  -run '^TestServiceStabilityProcess_OpenWriter' -count=3 -v -timeout=10m
```

These tests also run under the existing process stability CI selector. They
start four service nodes with real gRPC connections and fault proxies, and seed
durable entries plus Active metadata to represent a crashed writer. The old
segments use a three-node quorum; the first
new segment uses the three healthy nodes. The matrix covers an empty log and
one or three Active segments under healthy fresh/warm connections, an immediate
connection refusal, a refusal delayed by 200 ms, a silent fresh connection, and
a silent established connection. Each scenario must successfully open a writer
within its observation context (10 seconds, or 5 seconds for an established
silent connection); these limits do not add production RPC deadlines.

`OPEN_WRITER_RESULT` JSON reports foreground OpenWriter and its existing
`fenceAllActiveSegments` trace duration separately from per-node Fence/Complete
RPC durations. RPC wall envelopes include replies recorded by the time of the
snapshot. Slower replicas may still be finishing Fence and Complete in order. Setup,
compaction, and read-back are outside the measured interval. Every case checks
the recovered boundary, writes a new entry, compacts the old segments, and reads
all entries with a fresh handle using direct object-storage reads for sealed
segments.

`OpenWriterMissingFenceReply` keeps the old quorum order fixed and makes each
index (0, 1, 2) unavailable in turn. Each time, the unavailable replica holds
entry 4 and the two healthy replicas report tails 4 and -1. Recovery must
preserve all acknowledged entries through compaction and read-back (#320).
Run without `t.Parallel`: timing uses a temporary process-wide trace recorder.

### Embedded MinIO without conditional writes: rollover regression

`integration-test-embed-minio-without-conditionwrite.yaml` runs this suite on
matching pull requests, from the nightly workflow, and via manual dispatch.
It explicitly enables the test below and runs the disable cases plus enable
controls. Other integration workflows exclude this suite through their test
selection rules; the component workflow explicitly skips it. The dedicated job
uploads test results and latency measurements on every run, and checks that the
disable subtests actually passed rather than allowing an all-skipped result.

Rerun its PR check with `/rerun-embed-minio-without-conditionwrite`.

To investigate #437 using the external MinIO and etcd configured in
`config/woodpecker.yaml`, run from the repository root:

```bash
WP_TEST_ROLLOVER_REPRO=1 go test ./tests/integration \
  -run '^TestEmbedMinioRolloverConditionWrite$' -count=1 -v -timeout=10m
```

`TestEmbedMinioRolloverConditionWrite` compares explicit `enable` and `disable`
with size-triggered and interval-triggered rolling. Each case keeps one writer
alive through two rolls, checks that its own `write.lock` exists before rolling,
records append, cross-segment read and writer-close latency, and reads back all
six entries. Additional `enable_frequent_size` and `disable_frequent_size` cases
perform twenty consecutive rolls and read back all 42 entries, exercising writes
while earlier segments are still completing in the background. The auditor is
delayed so foreground writes trigger the rolls. Test logs and object prefixes are
unique; `WP_TEST_ETCD_ENDPOINTS` can override etcd endpoints.

The test is opt-in outside its dedicated CI job because fallback fencing can
take several minutes. It asserts that every append finishes within five seconds,
rollover-write p95 is at most one second above ordinary-write p95 in the same case,
all entries are readable,
and explicit writer close waits until every segment is finalized. Background
completion may still be running when a rollover append returns. The latency
allowances tolerate local service jitter; they do not assert zero overhead.

### 1. End-to-End Integration Tests

These tests validate complete workflows across the entire Woodpecker stack:

#### `client_read_write_test.go`
**Purpose:** Comprehensive concurrent read/write testing across different storage backends.

**Test Scenarios:**
- Sequential reads of written data
- Concurrent multi-client reads and writes
- Storage backend compatibility (local filesystem, object storage, service mode)
- Data consistency verification
- Reader lag and catch-up behavior

**Key Features:**
- Tests all three storage modes: local, object storage, and distributed service
- Validates data integrity across replicas
- Measures throughput and latency under load

#### `client_test.go`
**Purpose:** Additional concurrent read/write patterns and edge cases.

**Test Coverage:**
- High-concurrency scenarios
- Mixed workload patterns
- Error handling and recovery

#### `service_failover_test.go`
**Purpose:** Tests failover and recovery in distributed service mode.

**Test Scenarios:**
- Node failure and automatic failover
- Writer lock loss and recovery
- Multi-replica consistency during failures
- Graceful degradation under partial failures

**Deployment:** Requires multi-node cluster (typically 3+ nodes)

#### `truncate_test.go`
**Purpose:** Validates log truncation and cleanup operations.

**Test Scenarios:**
- Basic truncate operation
- Truncate with concurrent readers
- Truncate with active writers
- Storage space reclamation
- Metadata consistency after truncation

---

### 2. Client-Side Component Tests

Tests focusing on client library components and their interactions:

#### `internal_log_writer_test.go`
**Purpose:** Tests the lock-free internal log writer implementation.

**Test Coverage:**
- Basic open-write-close-reopen flow
- Concurrent writes without mutual exclusion
- End-to-end write path validation
- Performance characteristics
- Error handling and recovery

**Key Insight:** Validates the internal writer used within the client library for high-throughput scenarios.

#### `log_writer_test.go`
**Purpose:** Tests the distributed lock-based log writer for multi-client exclusivity.

**Test Coverage:**
- Writer lock acquisition and release
- Session expiry and lock loss detection
- Manual lock release and recovery
- Mutual exclusion across multiple clients
- Automatic failover on lock loss

**Key Insight:** Ensures only one writer can hold the lock at a time, critical for multi-replica consistency.

#### `metadata_test.go`
**Purpose:** Tests metadata operations and etcd integration.

**Test Coverage:**
- Log registration and discovery
- Metadata CRUD operations
- Concurrent metadata access
- Consistency guarantees

#### `quorum_discovery_test.go`
**Purpose:** Tests service discovery and node selection in distributed mode.

**Test Coverage:**
- Node discovery via gossip protocol
- Quorum selection strategies (random, zone-aware, affinity-based)
- Performance of discovery operations
- Dynamic node addition/removal
- Health check integration

**Key Metrics:**
- Node discovery latency
- Selection strategy effectiveness
- Failover time

---

### 3. Server-Side Component Tests

Tests focusing on server-side storage layer and segment management:

#### Local Filesystem Storage

##### `local_file_rw_test.go`
Basic read/write operations on local filesystem storage.

##### `local_file_adv_r_test.go`
Advanced read patterns including:
- Random access
- Range queries
- Large batch reads
- Cache effectiveness

#### MinIO/Object Storage

##### `minio_file_rw_test.go`
Basic read/write operations on MinIO/S3-compatible storage.

##### `minio_file_adv_r_test.go`
Advanced MinIO read patterns including:
- Multi-part reads
- Concurrent access
- Large object handling

##### `minio_condition_write_test.go`
Conditional write operations:
- Put-if-not-exists semantics
- Optimistic concurrency control
- Conflict detection and resolution

#### Generic Object Storage

##### `objectstorage_condition_write_test.go`
Tests conditional writes across different object storage backends (MinIO, Azure, GCP).

#### Staged Storage (Hybrid)

##### `staged_file_rw_test.go`
Tests the staged storage layer that combines local cache with object storage:
- Write-through caching
- Cache eviction policies
- Consistency between layers

##### `staged_file_adv_r_test.go`
Advanced staged storage reads:
- Cache hit/miss patterns
- Read-ahead optimization
- Multi-tier access

#### Cluster and Remote Access

##### `mini_cluster_test.go`
Tests in-process mini-cluster for development and testing:
- Multi-node coordination
- Inter-node communication
- Cluster lifecycle management

##### `logstore_client_remote_test.go`
Tests remote gRPC client access to logstore server:
- Client-server communication
- Network failure handling
- Request retries and timeouts

---

## Running Integration Tests

### Setup External Services

```bash
# Start external dependencies
docker-compose up -d

# Verify services are healthy
docker-compose ps
```

### Run All Integration Tests

```bash
# Run all tests
go test -v ./tests/integration/

# Run with timeout for long-running tests
go test -timeout=30m -v ./tests/integration/
```
