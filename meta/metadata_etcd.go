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
	"fmt"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
	pb "google.golang.org/protobuf/proto"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/metrics"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
)

const (
	CurrentScopeName = "Meta"

	// maxTxnOps is the maximum number of operations per etcd transaction.
	// etcd's default --max-txn-ops is 128; we stay well under it to leave headroom.
	maxTxnOps = 120
)

var _ MetadataProvider = (*metadataProviderEtcd)(nil)

// SessionLock encapsulates a mutex and its associated session for distributed locking
// It provides a way to track the validity of the lock and session
type SessionLock struct {
	mutex   *concurrency.Mutex
	session *concurrency.Session
	valid   atomic.Bool
}

// IsValid returns whether the session lock is still valid
func (sl *SessionLock) IsValid() bool {
	return sl.valid.Load()
}

// MarkInvalid marks the session lock as invalid
// This allows logWriter to proactively invalidate the lock when it detects issues
func (sl *SessionLock) MarkInvalid() {
	sl.valid.Store(false)
}

// SetValid marks the session lock as valid
// This is mainly used for testing purposes
func (sl *SessionLock) SetValid() {
	sl.valid.Store(true)
}

// NewSessionLockForTest creates a SessionLock for testing purposes
// This allows tests to create a SessionLock with a mock session
func NewSessionLockForTest(session *concurrency.Session) *SessionLock {
	sl := &SessionLock{
		session: session,
	}
	sl.valid.Store(true)
	return sl
}

// GetSession returns the underlying etcd session
func (sl *SessionLock) GetSession() *concurrency.Session {
	return sl.session
}

// metadataProviderEtcd is the etcd-backed MetadataProvider.
//
// Locking model. Per-log metadata writes take no lock at all. Each of them is a
// single etcd transaction already guarded by the compare it needs:
// StoreSegmentMetadata compares the parent log's existence and the segment's
// absence, UpdateSegmentMetadata compares the segment's ModRevision,
// DeleteSegmentMetadata compares its CreateRevision, DeleteLogMetadata compares
// the log key's ModRevision. Those compares are not optional - a second client
// process is not excluded by anything in this process, so etcd, not a mutex
// here, is what makes concurrent metadata writes correct. A provider-wide lock
// on top of them bought nothing and cost blast radius: one slow etcd write
// stalled metadata writes for every log the client hosts.
//
// The two locks that remain each carry their reason at the field.
type metadataProviderEtcd struct {
	// skipRangeCache keeps the read path off etcd entirely: the reader asks on every report tick
	// while its position is not moving, which a parked tail reader also looks like, and there may
	// be many readers per log. skipRangeRefreshing holds one refresh at a time.
	skipRangeCache      atomic.Pointer[cachedSkipRanges]
	skipRangeRefreshing atomic.Bool
	// skipRangeRefreshInterval is how stale the held record may be before a request starts a
	// refresh behind the caller. It bounds how often refreshes happen once readers start asking,
	// not the absolute age of the held copy. From the client configuration, since how often a
	// reader re-reads the record is a property of the deployment, not of this package.
	skipRangeRefreshInterval time.Duration

	// instanceMu serializes the two operations that write instance-level keys
	// shared by every log: CreateLog, which allocates from the log id
	// generator, and ClearMeta, which wipes and re-seeds it. Both are rare and
	// neither sits on a per-log write path.
	//
	// For CreateLog this is liveness, not correctness - its transaction is
	// CAS-guarded and createLogUnsafe retries. But that retry budget is five
	// attempts, which concurrent creation of more than five logs in one process
	// would exhaust for no reason.
	instanceMu sync.Mutex

	client           *clientv3.Client
	requestTimeout   time.Duration
	logNs            string // for metrics label
	configuredPrefix string
	effectivePrefix  string
	keyBuilder       *KeyBuilder

	// Distributed locks for embed mode, used as fallback when object storage doesn't support condition write
	// Most mainstream cloud storage backends support condition write: MinIO, AWS S3, Azure Blob, GCP Cloud Storage, Aliyun OSS, Tencent COS
	// But some open-source or self-hosted object storage may not support it, requiring distributed locks as fallback
	// Using sync.Map for fine-grained locking: each logName has its own lock, avoiding blocking other metadata operations
	logWriterLocks sync.Map // map[string]*SessionLock
}

func NewMetadataProvider(ctx context.Context, client *clientv3.Client, cfg *config.Configuration) MetadataProvider {
	requestTimeoutMs := cfg.Etcd.RequestTimeout.Milliseconds()
	if requestTimeoutMs <= 0 {
		requestTimeoutMs = 10000
	}
	timeoutDuration := time.Duration(requestTimeoutMs) * time.Millisecond
	configuredPrefix := buildConfiguredMetadataPrefix(cfg)
	effectivePrefix := detectEffectiveMetadataPrefix(ctx, client, timeoutDuration, configuredPrefix)
	return &metadataProviderEtcd{
		client:           client,
		requestTimeout:   timeoutDuration,
		logNs:            metrics.BuildLogNs(cfg.Minio.BucketName, cfg.Minio.RootPath),
		configuredPrefix: configuredPrefix,
		effectivePrefix:  effectivePrefix,

		skipRangeRefreshInterval: cfg.Woodpecker.Client.GetSkipRangeRefreshInterval(),
		keyBuilder:               NewKeyBuilder(effectivePrefix),
		// logWriterLocks is a sync.Map, no initialization needed
	}
}

func buildConfiguredMetadataPrefix(cfg *config.Configuration) string {
	return NewKeyBuilder(path.Join(cfg.Etcd.RootPath, cfg.Woodpecker.Meta.Prefix)).Prefix()
}

func detectEffectiveMetadataPrefix(ctx context.Context, client *clientv3.Client, requestTimeout time.Duration, configuredPrefix string) string {
	legacyPrefix := LegacyServicePrefix
	ctx1, cancel := getEtcdContextWithTimeout(ctx, requestTimeout)
	defer cancel()

	exists, err := hasLegacyMetadata(ctx1, client)
	if err != nil {
		logger.Ctx(ctx).Warn("detect legacy Woodpecker metadata prefix failed, using configured metadata prefix",
			zap.String("legacyPrefix", legacyPrefix),
			zap.String("configuredPrefix", configuredPrefix),
			zap.Error(err))
		return configuredPrefix
	}
	if exists {
		logger.Ctx(ctx).Info("using legacy Woodpecker metadata prefix",
			zap.String("legacyPrefix", legacyPrefix),
			zap.String("configuredPrefix", configuredPrefix))
		return legacyPrefix
	}
	logger.Ctx(ctx).Info("using configured Woodpecker metadata prefix",
		zap.String("configuredPrefix", configuredPrefix))
	return configuredPrefix
}

func hasLegacyMetadata(ctx context.Context, client *clientv3.Client) (bool, error) {
	legacyKeyBuilder := NewKeyBuilder(LegacyServicePrefix)
	legacyKeys := []string{
		legacyKeyBuilder.ServiceInstanceKey(),
		legacyKeyBuilder.VersionKey(),
		legacyKeyBuilder.LogIdGeneratorKey(),
		legacyKeyBuilder.QuorumIdGeneratorKey(),
		legacyKeyBuilder.ConditionWriteKey(),
	}
	legacyPrefixes := []string{
		legacyKeyBuilder.LogsPrefix(),
		legacyKeyBuilder.QuorumsPrefix(),
		legacyKeyBuilder.NodesPrefix(),
		legacyKeyBuilder.ReaderTempInfoPrefix(),
		legacyKeyBuilder.SegmentCleanupStatusPrefix(),
	}

	ops := make([]clientv3.Op, 0, len(legacyKeys)+len(legacyPrefixes))
	for _, key := range legacyKeys {
		ops = append(ops, clientv3.OpGet(key, clientv3.WithLimit(1)))
	}
	for _, prefix := range legacyPrefixes {
		ops = append(ops, clientv3.OpGet(prefix+"/", clientv3.WithPrefix(), clientv3.WithLimit(1)))
	}

	resp, err := client.Txn(ctx).Then(ops...).Commit()
	if err != nil {
		return false, err
	}
	if !resp.Succeeded {
		return false, fmt.Errorf("legacy metadata detection transaction failed")
	}
	for _, response := range resp.Responses {
		if len(response.GetResponseRange().Kvs) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// onlyLogIdGenSurvives reports whether the sole surviving instance-level key is logidgen.
//
// ClearMeta deliberately preserves the log id counter while clearing everything else, because
// logId appears in object-storage and node-local data paths and restarting it would let a new
// log reuse a directory an old one may still have objects in. That leaves exactly one of the
// four keys present, which the all-or-nothing check above would otherwise reject — the node
// would refuse to start after a legitimate clear.
//
// Any other partial combination is still an error: it means something wrote or deleted these
// keys outside of ClearMeta, and guessing at the intent is worse than refusing.
//
// The response order matches `keys` in InitIfNecessary: instance, version, logidgen,
// quorumidgen.
func onlyLogIdGenSurvives(responses []*etcdserverpb.ResponseOp) bool {
	if len(responses) != 4 {
		return false
	}
	const logIdGenIndex = 2
	for i, rp := range responses {
		present := len(rp.GetResponseRange().Kvs) > 0
		if (i == logIdGenIndex) != present {
			return false
		}
	}
	return true
}

// InitIfNecessary initializes the metadata provider if necessary.
// It checks if there is logIdGen,instance,quorumIdGen keys in etcd.
// If not, it creates them.
func (e *metadataProviderEtcd) InitIfNecessary(ctx context.Context) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "InitIfNecessary")
	defer sp.End()
	startTime := time.Now()
	keys := []string{
		e.keyBuilder.ServiceInstanceKey(),
		e.keyBuilder.VersionKey(),
		e.keyBuilder.LogIdGeneratorKey(),
		e.keyBuilder.QuorumIdGeneratorKey(),
	}
	ops := make([]clientv3.Op, 0, 4)
	ops = append(ops, clientv3.OpGet(keys[0]))
	ops = append(ops, clientv3.OpGet(keys[1]))
	ops = append(ops, clientv3.OpGet(keys[2]))
	ops = append(ops, clientv3.OpGet(keys[3]))
	ctx1, cancel1 := e.getContextWithTimeout(ctx)
	defer cancel1()

	log := logger.Ctx(ctx)
	resp, err := e.client.Txn(ctx1).If().Then(ops...).Commit()
	if err != nil || !resp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "init_if_necessary", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "init_if_necessary", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		log.Warn("init service metadata failed", zap.Error(err))
		return werr.ErrMetadataRead.WithCauseErr(err)
	}
	sp.AddEvent("GetServiceMetaCompleted", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	initOps := make([]clientv3.Op, 0, 4)
	for index, rp := range resp.Responses {
		if len(rp.GetResponseRange().Kvs) == 0 {
			if index == 0 {
				// instance initial value is a uuid
				initOps = append(initOps, clientv3.OpPut(keys[index], uuid.New().String()))
			} else if index == 1 {
				// meta version initial value
				v := &proto.Version{
					Major: VersionMajor,
					Minor: VersionMinor,
					Patch: VersionPatch,
				}
				data, encodeErr := pb.Marshal(v)
				if encodeErr != nil {
					metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "init_if_necessary", "error").Inc()
					metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "init_if_necessary", "error").Observe(float64(time.Since(startTime).Milliseconds()))
					log.Warn("encode version failed", zap.Error(encodeErr))
					return werr.ErrMetadataEncode.WithCauseErr(encodeErr)
				}
				initOps = append(initOps, clientv3.OpPut(keys[index], string(data)))
			} else {
				// idgen initial value is 0
				initOps = append(initOps, clientv3.OpPut(keys[index], "0"))
			}
			log.Debug("service metadata key not found, will initialize", zap.String("key", keys[index]))
		}
	}
	if len(initOps) == 0 {
		// cluster already initialized successfully
		log.Debug("cluster already initialized, skipping initialization")
		return nil
	} else if len(initOps) != len(keys) && !onlyLogIdGenSurvives(resp.Responses) {
		// cluster already initialized partially, but not all
		err = werr.ErrMetadataInit.WithCauseErrMsg("some keys already exists")
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "init_if_necessary", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "init_if_necessary", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		log.Warn("init operation failed, some keys already exists", zap.Error(err))
		return err
	}
	// cluster not initialized, initialize it
	ctx2, cancel2 := e.getContextWithTimeout(ctx)
	defer cancel2()
	initResp, initErr := e.client.Txn(ctx2).If().Then(initOps...).Commit()
	if initErr != nil || !initResp.Succeeded {
		err = werr.ErrMetadataInit.WithCauseErr(initErr)
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "init_if_necessary", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "init_if_necessary", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		log.Warn("init operation failed", zap.Error(err))
		return err
	}
	sp.AddEvent("InitServiceMetaCompleted", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	// cluster initialized successfully
	log.Info("cluster initialized successfully")
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "init_if_necessary", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "init_if_necessary", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

func (e *metadataProviderEtcd) GetVersionInfo(ctx context.Context) (*proto.Version, error) {
	startTime := time.Now()
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	getResp, getErr := e.client.Get(ctx1, e.keyBuilder.VersionKey())
	if getErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_version_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_version_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get version info failed", zap.Error(getErr))
		return nil, werr.ErrMetadataRead.WithCauseErr(getErr)
	}
	if len(getResp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_version_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_version_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("version not found")
		return nil, werr.ErrMetadataRead.WithCauseErrMsg("version not found")
	}
	expectedVersion := &proto.Version{}
	decodedErr := pb.Unmarshal(getResp.Kvs[0].Value, expectedVersion)
	if decodedErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_version_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_version_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("decode version info failed", zap.Error(decodedErr))
		return nil, werr.ErrMetadataDecode.WithCauseErr(decodedErr)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_version_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_version_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return expectedVersion, nil
}

func (e *metadataProviderEtcd) CreateLog(ctx context.Context, logName string) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CreateLog")
	defer sp.End()
	startTime := time.Now()
	// The log id generator is the one key every log contends on, so this read
	// and the transaction that consumes it stay serialized within the process.
	e.instanceMu.Lock()
	defer e.instanceMu.Unlock()
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Get the current id value from logIdGenerator
	resp, err := e.client.Get(ctx1, e.keyBuilder.LogIdGeneratorKey())
	sp.AddEvent("GetIdGen", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get log id generator failed", zap.Error(err))
		return werr.ErrMetadataCreateLog.WithCauseErr(err)
	}

	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("log id generator key not found", zap.String("key", e.keyBuilder.LogIdGeneratorKey()))
		return werr.ErrMetadataCreateLog.WithCauseErrMsg(fmt.Sprintf("%s key not found", e.keyBuilder.LogIdGeneratorKey()))
	}

	// check if logName exists
	exists, err := e.CheckExists(ctx, logName)
	sp.AddEvent("CheckExists", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("check log exists failed", zap.Error(err))
		return werr.ErrMetadataCreateLog.WithCauseErr(err)
	}
	if exists {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("log already exists", zap.String("logName", logName))
		return werr.ErrMetadataCreateLogAlreadyExists.WithCauseErrMsg(fmt.Sprintf("%s already exists", logName))
	}

	// create a New Log with default Options
	currentIdStr := string(resp.Kvs[0].Value)
	currentID, err := atoi(currentIdStr)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("parse log id failed", zap.Error(err))
		return werr.ErrMetadataCreateLog.WithCauseErr(err)
	}
	nextID := currentID + 1
	logMeta := &proto.LogMeta{
		LogId: int64(nextID),
		// Reserved fields for log-level configuration
		MaxSegmentRollTimeSeconds: 60,
		MaxSegmentRollSizeBytes:   256 * 1024 * 1024, // 256MB
		CompactionBufferSizeBytes: 128 * 1024 * 1024, // 128MB
		MaxCompactionFileCount:    600,
		CreationTimestamp:         uint64(time.Now().Unix()),
		ModificationTimestamp:     uint64(time.Now().Unix()),
		TruncatedSegmentId:        -1,
		TruncatedEntryId:          -1,
	}
	// Serialize to binary
	logMetaValue, err := pb.Marshal(logMeta)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal log meta failed", zap.Error(err))
		return werr.ErrMetadataCreateLog.WithCauseErr(err)
	}
	// Start a transaction
	txn := e.client.Txn(ctx1)

	// Create logs/<logName>  and update logs/idgen atomically
	txnResp, err := txn.If(
		// Ensure logs/idgen has not changed since we read it
		clientv3.Compare(clientv3.Value(e.keyBuilder.LogIdGeneratorKey()), "=", fmt.Sprintf("%d", currentID)),
	).Then(
		// Create logs/<logName> with logValue
		clientv3.OpPut(e.keyBuilder.BuildLogKey(logName), string(logMetaValue)),
		// Update logs/idgen to nextID
		clientv3.OpPut(e.keyBuilder.LogIdGeneratorKey(), fmt.Sprintf("%d", nextID)),
	).Commit()
	sp.AddEvent("Committed", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("create log transaction failed", zap.Error(err))
		return werr.ErrMetadataCreateLog.WithCauseErr(err)
	}

	if !txnResp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("create log transaction failed due to idgen mismatch")
		return werr.ErrMetadataCreateLogTxn.WithCauseErrMsg("transaction failed due to idgen mismatch, please try again")
	}
	logger.Ctx(ctx).Info("log created successfully", zap.String("logName", logName), zap.Int64("logId", logMeta.LogId))
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_log", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_log", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// atoi converts string to int with error handling
func atoi(s string) (int, error) {
	value, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	return value, nil
}

func (e *metadataProviderEtcd) GetLogMeta(ctx context.Context, logName string) (*LogMeta, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetLogMeta")
	defer sp.End()
	startTime := time.Now()

	// Get log meta for the path = logs/<logName>
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	logResp, err := e.client.Get(ctx1, e.keyBuilder.BuildLogKey(logName))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get log meta failed", zap.Error(err))
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}
	if len(logResp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("log not found", zap.String("logName", logName))
		return nil, werr.ErrMetadataRead.WithCauseErrMsg(fmt.Sprintf("log not found: %s", logName))
	}
	revision := logResp.Kvs[0].ModRevision
	logMeta := &proto.LogMeta{}
	if err = pb.Unmarshal(logResp.Kvs[0].Value, logMeta); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal log meta failed", zap.Error(err))
		return nil, werr.ErrMetadataDecode.WithCauseErr(err)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_log_meta", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_log_meta", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return &LogMeta{
		Metadata: logMeta,
		Revision: revision,
	}, nil
}

func (e *metadataProviderEtcd) UpdateLogMeta(ctx context.Context, logName string, logMeta *LogMeta) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateLogMeta")
	defer sp.End()
	startTime := time.Now()
	logKey := e.keyBuilder.BuildLogKey(logName)
	logMetaValue, err := pb.Marshal(logMeta.Metadata)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal log meta failed", zap.Error(err))
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a transaction to update the log metadata
	txn := e.client.Txn(ctx1)

	// Update the log metadata if it exists
	txnResp, err := txn.If(
		// Ensure the log exists
		clientv3.Compare(clientv3.ModRevision(logKey), "=", logMeta.Revision),
	).Then(
		// Update the log metadata
		clientv3.OpPut(logKey, string(logMetaValue)),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update log meta transaction failed", zap.Error(err))
		return werr.ErrMetadataRead.WithCauseErr(err)
	}

	if !txnResp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_log_meta", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_log_meta", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("log metadata revision is invalid or outdated", zap.String("logName", logName))
		return werr.ErrMetadataRevisionInvalid.WithCauseErrMsg(fmt.Sprintf("log metadata revision is invalid or outdated: %s", logName))
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_log_meta", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_log_meta", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// GetAllSkipRanges reads the record holding every log's declared skip ranges, with the revision it
// was read at. An absent record reads as an empty one: most clusters never have one, and a read that
// reported a failure for the normal case is how a real signal gets ignored.
func (e *metadataProviderEtcd) GetAllSkipRanges(ctx context.Context) (*AllSkipRanges, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetAllSkipRanges")
	defer sp.End()
	startTime := time.Now()

	ranges, err := e.readAllSkipRanges(ctx)
	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_skip_ranges", status).Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_skip_ranges", status).
		Observe(float64(time.Since(startTime).Milliseconds()))
	return ranges, err
}

func (e *metadataProviderEtcd) readAllSkipRanges(ctx context.Context) (*AllSkipRanges, error) {
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	return ReadSkipRangeRecord(ctx1, e.client, e.keyBuilder)
}

// ReadSkipRangeRecord reads the one record holding every log's declared skip ranges straight from
// etcd, without the provider's tracing or metrics and without touching the cache. It is the plain
// primitive the provider methods build on, and what tests use to see the record exactly as etcd
// holds it.
func ReadSkipRangeRecord(ctx context.Context, client *clientv3.Client, kb *KeyBuilder) (*AllSkipRanges, error) {
	resp, err := client.Get(ctx, kb.AllSkipRangesKey())
	if err != nil {
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}
	ranges := &AllSkipRanges{Metadata: &proto.AllSkipRanges{}}
	if len(resp.Kvs) == 0 {
		// Revision stays 0, which is exactly what a write compares against: etcd reads a missing
		// key's ModRevision as 0 too.
		return ranges, nil
	}
	ranges.Revision = resp.Kvs[0].ModRevision
	if err = pb.Unmarshal(resp.Kvs[0].Value, ranges.Metadata); err != nil {
		return nil, werr.ErrMetadataDecode.WithCauseErr(err)
	}
	return ranges, nil
}

// UpdateAllSkipRanges stores the record, refusing it if it moved since it was read.
func (e *metadataProviderEtcd) UpdateAllSkipRanges(ctx context.Context, ranges *AllSkipRanges) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateAllSkipRanges")
	defer sp.End()
	startTime := time.Now()

	err := e.putAllSkipRanges(ctx, ranges)
	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_all_skip_ranges", status).Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_all_skip_ranges", status).
		Observe(float64(time.Since(startTime).Milliseconds()))
	return err
}

func (e *metadataProviderEtcd) putAllSkipRanges(ctx context.Context, ranges *AllSkipRanges) error {
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	return WriteSkipRangeRecord(ctx1, e.client, e.keyBuilder, ranges)
}

// WriteSkipRangeRecord stores the record under a compare-and-swap on the revision it was read at,
// without the provider's tracing or metrics. It is the plain primitive the provider methods build on,
// and what tests use to write a record straight past the cache.
func WriteSkipRangeRecord(ctx context.Context, client *clientv3.Client, kb *KeyBuilder, ranges *AllSkipRanges) error {
	value, err := pb.Marshal(ranges.Metadata)
	if err != nil {
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}
	if len(value) > MaxAllSkipRangesBytes {
		return werr.ErrMetadataEncode.WithCauseErrMsg(fmt.Sprintf(
			"skip ranges would be %d bytes, over the %d-byte limit for one record; remove ranges that no longer apply",
			len(value), MaxAllSkipRangesBytes,
		))
	}
	return commitSkipRangesTx(ctx, client, kb, clientv3.OpPut(kb.AllSkipRangesKey(), string(value)), ranges.Revision)
}

// RemoveAllSkipRanges drops the record under the same revision compare, for when the last range has
// been lifted and the cluster should look like one that never declared any.
func (e *metadataProviderEtcd) RemoveAllSkipRanges(ctx context.Context, ranges *AllSkipRanges) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "RemoveAllSkipRanges")
	defer sp.End()
	startTime := time.Now()

	err := e.commitSkipRanges(ctx, clientv3.OpDelete(e.keyBuilder.AllSkipRangesKey()), ranges.Revision)
	status := "success"
	if err != nil {
		status = "error"
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "remove_all_skip_ranges", status).Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "remove_all_skip_ranges", status).
		Observe(float64(time.Since(startTime).Milliseconds()))
	return err
}

func (e *metadataProviderEtcd) commitSkipRanges(ctx context.Context, op clientv3.Op, revision int64) error {
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	return commitSkipRangesTx(ctx1, e.client, e.keyBuilder, op, revision)
}

// commitSkipRangesTx applies op only while the record still stands at the revision it was read at.
// One key holds every log's ranges, so a blind write would drop whatever another operator added in
// between. The one compare covers a create too: etcd reads a missing key's ModRevision as 0, which is
// the revision a read of an absent record reports, so a record someone else created in between fails
// this the same way an edited one does.
func commitSkipRangesTx(ctx context.Context, client *clientv3.Client, kb *KeyBuilder, op clientv3.Op, revision int64) error {
	key := kb.AllSkipRangesKey()
	txn, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", revision)).
		Then(op).Commit()
	if err != nil {
		return werr.ErrMetadataWrite.WithCauseErr(err)
	}
	if !txn.Succeeded {
		return werr.ErrMetadataRevisionInvalid.WithCauseErrMsg("skip ranges changed since they were read")
	}
	return nil
}

type cachedSkipRanges struct {
	ranges *AllSkipRanges
	readAt time.Time
}

// GetLogSkipRanges answers from the copy this provider holds and never waits for etcd. A stale copy
// starts a refresh in the background and the caller gets what was already held.
//
// It must not block, because the caller is the read path and the state that makes it ask -- a
// position that has not moved -- is indistinguishable from a reader that has simply caught up with
// the tail of its log. Reading inline put an etcd round trip inside ReadNext for every parked tail
// reader, which showed up as a second of tail-read lag in the stability suite. The cost of not
// waiting is that a declaration takes effect one tick later than it could, which is nothing next to
// the time an operator spends establishing that the data is gone.
func (e *metadataProviderEtcd) GetLogSkipRanges(ctx context.Context, logID int64) *proto.LogSkipRanges {
	held := e.skipRangeCache.Load()
	if held == nil || time.Since(held.readAt) >= e.skipRangeRefreshInterval {
		e.refreshSkipRangesInBackground(ctx)
	}
	if held == nil {
		// Nothing read yet. A record most clusters never have reads as absent rather than as unknown:
		// the alternative is a reader that behaves differently on its first poll than on its second.
		return nil
	}
	return held.ranges.For(logID)
}

// refreshSkipRangesInBackground re-reads the record without the caller waiting, and reports whether
// it started one. At most one runs at a time however many readers ask: a burst of parked readers all
// seeing the same stale copy would otherwise each pay for a read of the same record.
func (e *metadataProviderEtcd) refreshSkipRangesInBackground(ctx context.Context) bool {
	if !e.skipRangeRefreshing.CompareAndSwap(false, true) {
		return false
	}
	// The caller's context belongs to one read and is cancelled when that read returns, so it
	// cannot carry a refresh that outlives it. The provider's own timeout still applies.
	go func() {
		defer e.skipRangeRefreshing.Store(false)
		readCtx := context.WithoutCancel(ctx)
		ranges, err := e.GetAllSkipRanges(readCtx)
		if err != nil {
			// Keep whatever is held: a reader that cannot reach etcd should go on behaving as it
			// did, rather than start or stop skipping because of a failed read.
			logger.Ctx(readCtx).Warn("refresh skip ranges failed; keeping the previous view", zap.Error(err))
			return
		}
		// The whole value is replaced rather than mutated: one provider hands the same record to
		// every reader of every log, and nothing may write through it.
		e.skipRangeCache.Store(&cachedSkipRanges{ranges: ranges, readAt: time.Now()})
	}()
	return true
}

func (e *metadataProviderEtcd) OpenLog(ctx context.Context, logName string) (*LogMeta, map[int64]*SegmentMeta, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "OpenLog")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Get log meta for the path = logs/<logName>
	logMeta, err := e.GetLogMeta(ctx1, logName)
	sp.AddEvent("GetLogMeta", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "open_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "open_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, nil, err
	}

	// Get segments meta with prefix = logs/<logName>/segments/<segmentId>
	segmentMetaList, err := e.GetAllSegmentMetadata(ctx, logName)
	sp.AddEvent("GetAllSegmentMetadata", trace.WithAttributes(attribute.Int64("elapsedTime", time.Since(startTime).Milliseconds())))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "open_log", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "open_log", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, nil, err
	}

	logger.Ctx(ctx).Info("log opened successfully", zap.String("logName", logName), zap.Int64("logId", logMeta.Metadata.LogId))
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "open_log", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "open_log", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return logMeta, segmentMetaList, nil
}

func (e *metadataProviderEtcd) CheckExists(ctx context.Context, logName string) (bool, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CheckExists")
	defer sp.End()
	startTime := time.Now()
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Get log meta for the path = logs/<logName>
	logResp, err := e.client.Get(ctx1, e.keyBuilder.BuildLogKey(logName))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "check_exists", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "check_exists", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("check log exists failed", zap.Error(err))
		return false, werr.ErrMetadataRead.WithCauseErr(err)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "check_exists", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "check_exists", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	if len(logResp.Kvs) == 0 {
		return false, nil
	}
	return true, nil
}

// ListParkedLogIds returns the log ids recorded in the parked (soft-deleted) log metadata.
//
// A soft delete copies LogMeta and every segment record under logs-deleted/<name>-<ts>/ before
// removing the active keys. Nothing else in the codebase reads that prefix, and ListLogs is
// scoped to logs/, so parked logs are invisible to every enumeration — including the one that
// drives object cleanup. Since ClearMeta deletes the prefix outright, the ids have to be
// harvested before the records go, or the objects of anything deleted by an older client
// (which did not clean object storage) become unreachable.
//
// Only the LogMeta keys are decoded. Their key has exactly one segment after the prefix
// (logs-deleted/<name>-<ts>); the parked segment records sit one level deeper
// (logs-deleted/<name>-<ts>/segments/<id>) and are skipped by that shape check rather than by
// trusting protobuf to reject them.
func (e *metadataProviderEtcd) ListParkedLogIds(ctx context.Context) ([]int64, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ListParkedLogIds")
	defer sp.End()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	prefix := e.keyBuilder.LogDeletedPrefix() + "/"
	resp, err := e.client.Get(ctx1, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}

	seen := make(map[int64]struct{}, len(resp.Kvs))
	ids := make([]int64, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		rel := strings.TrimPrefix(string(kv.Key), prefix)
		if strings.Contains(rel, "/") {
			continue // a parked segment record, not the LogMeta
		}
		logMeta := &proto.LogMeta{}
		if err := pb.Unmarshal(kv.Value, logMeta); err != nil {
			logger.Ctx(ctx).Warn("skipping undecodable parked log metadata",
				zap.String("key", string(kv.Key)), zap.Error(err))
			continue
		}
		if logMeta.LogId == 0 {
			continue
		}
		if _, dup := seen[logMeta.LogId]; dup {
			continue
		}
		seen[logMeta.LogId] = struct{}{}
		ids = append(ids, logMeta.LogId)
	}
	return ids, nil
}

func (e *metadataProviderEtcd) ListLogs(ctx context.Context) ([]string, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ListLogs")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	list, err := e.ListLogsWithPrefix(ctx1, "")
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "ListLogs", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "ListLogs", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, err
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "ListLogs", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "ListLogs", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return list, err
}

func (e *metadataProviderEtcd) ListLogsWithPrefix(ctx context.Context, logNamePrefix string) ([]string, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ListLogsWithPrefix")
	defer sp.End()
	startTime := time.Now()
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	logResp, err := e.client.Get(ctx1, e.keyBuilder.BuildLogKey(logNamePrefix), clientv3.WithPrefix())
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_logs_with_prefix", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_logs_with_prefix", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("list logs with prefix failed", zap.Error(err))
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}
	if len(logResp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_logs_with_prefix", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_logs_with_prefix", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return []string{}, nil
	}
	logs := make(map[string]int)
	for _, path := range logResp.Kvs {
		logName, extractErr := e.extractLogName(string(path.Key))
		if extractErr != nil {
			metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_logs_with_prefix", "error").Inc()
			metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_logs_with_prefix", "error").Observe(float64(time.Since(startTime).Milliseconds()))
			logger.Ctx(ctx).Warn("extract log name failed", zap.Error(extractErr))
			return nil, werr.ErrMetadataRead.WithCauseErr(extractErr)
		}
		logs[logName] = 1
	}
	logNames := make([]string, 0)
	for logName := range logs {
		logNames = append(logNames, logName)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_logs_with_prefix", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_logs_with_prefix", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return logNames, nil
}

func (e *metadataProviderEtcd) extractLogName(key string) (string, error) {
	return extractLogNameWithKeyBuilder(e.keyBuilder, key)
}

func extractLogNameWithKeyBuilder(keyBuilder *KeyBuilder, key string) (string, error) {
	logsPrefix := keyBuilder.LogsPrefix() + "/"
	if !strings.HasPrefix(key, logsPrefix) {
		return "", werr.ErrMetadataDecode.WithCauseErrMsg(
			fmt.Sprintf("extract logName failed, invalid path format: %s", key),
		)
	}

	remaining := strings.TrimPrefix(key, logsPrefix)
	parts := strings.SplitN(remaining, "/", 2)
	if len(parts) == 0 || parts[0] == "" {
		return "", werr.ErrMetadataDecode.WithCauseErrMsg(
			fmt.Sprintf("extract logName failed, invalid path format: %s", key),
		)
	}
	return parts[0], nil
}

func (e *metadataProviderEtcd) AcquireLogWriterLock(ctx context.Context, logName string) (*SessionLock, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "AcquireLogWriterLock")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Check if lock already exists for this log using sync.Map
	if existingLockValue, exists := e.logWriterLocks.Load(logName); exists {
		existingLock := existingLockValue.(*SessionLock)
		// Check if the lock is still valid
		if existingLock.IsValid() {
			// We can't directly check session status through mutex, so try lock
			// If it fails with a lease-related error, we'll create a new one
			err := existingLock.mutex.TryLock(ctx1)
			if err == nil {
				// Lock is still valid and can be acquired, return it
				metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "acquire_log_writer_lock", "success").Inc()
				metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "acquire_log_writer_lock", "success").Observe(float64(time.Since(startTime).Milliseconds()))
				return existingLock, nil
			}
			// TryLock failed, mark as invalid and create new
			existingLock.MarkInvalid()
		}

		// Lock is invalid, clean up and create new
		logger.Ctx(ctx).Warn("Existing lock is invalid, creating new lock",
			zap.String("logName", logName))

		// Close the old session if it exists
		if existingLock.session != nil {
			_ = existingLock.session.Close()
		}
		// Remove from map
		e.logWriterLocks.Delete(logName)
	}

	// Create a new session specifically for this lock with TTL
	newSession, err := concurrency.NewSession(e.client, concurrency.WithTTL(15))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "acquire_log_writer_lock", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "acquire_log_writer_lock", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, fmt.Errorf("failed to create session for lock: %w", err)
	}

	// Create a new lock with this session
	lockKey := e.keyBuilder.BuildLogLockKey(logName)
	lock := concurrency.NewMutex(newSession, lockKey)

	// Try to acquire the lock
	err = lock.TryLock(ctx1)
	if err != nil {
		// If we can't acquire the lock, clean up the session
		_ = newSession.Close()
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "acquire_log_writer_lock", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "acquire_log_writer_lock", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}

	// Store the lock and session together in sync.Map
	sessionLock := &SessionLock{
		mutex:   lock,
		session: newSession,
	}
	sessionLock.valid.Store(true)
	e.logWriterLocks.Store(logName, sessionLock)

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "acquire_log_writer_lock", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "acquire_log_writer_lock", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return sessionLock, nil
}

func (e *metadataProviderEtcd) ReleaseLogWriterLock(ctx context.Context, logName string) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ReleaseLogWriterLock")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Load and delete atomically using sync.Map
	lockValue, exists := e.logWriterLocks.LoadAndDelete(logName)
	if !exists {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "release_log_writer_lock", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "release_log_writer_lock", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil
	}

	sessionLock := lockValue.(*SessionLock)

	// First unlock the mutex
	err := sessionLock.mutex.Unlock(ctx1)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "release_log_writer_lock", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "release_log_writer_lock", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("Failed to unlock writer lock", zap.String("logName", logName), zap.Error(err))
	}

	// Close the associated session
	if sessionLock.session != nil {
		closeErr := sessionLock.session.Close()
		if closeErr != nil {
			metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "release_log_writer_lock", "error").Inc()
			metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "release_log_writer_lock", "error").Observe(float64(time.Since(startTime).Milliseconds()))
			logger.Ctx(ctx).Warn("Failed to close lock session", zap.String("logName", logName), zap.Error(closeErr))
		}
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "release_log_writer_lock", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "release_log_writer_lock", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

func (e *metadataProviderEtcd) StoreSegmentMetadata(ctx context.Context, logName string, logId int64, segmentMeta *SegmentMeta) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "StoreSegmentMetadata")
	defer sp.End()
	startTime := time.Now()
	segmentKey := e.keyBuilder.BuildSegmentInstanceKey(logName, fmt.Sprintf("%d", segmentMeta.Metadata.GetSegNo()))
	segmentMetadata, err := pb.Marshal(segmentMeta.Metadata)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment metadata failed", zap.Error(err))
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a transaction
	txn := e.client.Txn(ctx1)

	// Create segmentKey if it does not already exist AND the parent log still exists.
	txnResp, err := txn.If(
		// Ensure the parent log key exists (resurrection guard).
		clientv3.Compare(clientv3.CreateRevision(e.keyBuilder.BuildLogKey(logName)), "!=", 0),
		// Ensure segmentKey does not exist.
		clientv3.Compare(clientv3.CreateRevision(segmentKey), "=", 0),
	).Then(
		// Create segmentKey with segmentMetadata
		clientv3.OpPut(segmentKey, string(segmentMetadata)),
	).Else(
		clientv3.OpGet(e.keyBuilder.BuildLogKey(logName), clientv3.WithKeysOnly()),
		clientv3.OpGet(segmentKey),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("store segment metadata transaction failed", zap.Error(err))
		return werr.ErrMetadataCreateSegment.WithCauseErr(err)
	}

	if !txnResp.Succeeded && !recoverSegmentCreate(txnResp, segmentMeta) {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		if len(txnResp.Responses[0].GetResponseRange().Kvs) == 0 {
			logger.Ctx(ctx).Warn("reject segment store: parent log no longer exists",
				zap.String("logName", logName), zap.Int64("segmentId", segmentMeta.Metadata.GetSegNo()))
			return werr.ErrMetadataKeyNotExists.WithCauseErrMsg(
				fmt.Sprintf("parent log no longer exists for logName:%s segmentId:%d", logName, segmentMeta.Metadata.GetSegNo()),
			)
		}
		logger.Ctx(ctx).Warn("segment metadata already exists", zap.String("logName", logName), zap.Int64("segmentId", segmentMeta.Metadata.GetSegNo()))
		return werr.ErrMetadataSegmentAlreadyExists.WithCauseErrMsg(
			fmt.Sprintf("segment metadata already exists for logName:%s segmentId:%d", logName, segmentMeta.Metadata.GetSegNo()),
		)
	}
	if txnResp.Succeeded {
		segmentMeta.Revision = txnResp.Header.Revision
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_segment_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	// Update segment state metric: new segment created
	logIdStr := strconv.FormatInt(logId, 10)
	metrics.WpClientSegmentState.WithLabelValues(e.logNs, logIdStr, segmentMeta.Metadata.State.String()).Inc()
	return nil
}

// Read the winner at the same revision as the failed compare. A token
// identifies a create, not continuing ownership. Only an unmodified Active
// record can be adopted, with the original quorum and revision.
func recoverSegmentCreate(resp *clientv3.TxnResponse, segment *SegmentMeta) bool {
	want := segment.Metadata
	if want.CreationToken == "" || want.State != proto.SegmentState_Active || len(resp.Responses[0].GetResponseRange().Kvs) == 0 {
		return false
	}
	kvs := resp.Responses[1].GetResponseRange().Kvs
	if len(kvs) == 0 || kvs[0].CreateRevision != kvs[0].ModRevision {
		return false
	}
	var existing proto.SegmentMetadata
	if err := pb.Unmarshal(kvs[0].Value, &existing); err != nil || existing.CreationToken != want.CreationToken ||
		existing.SegNo != want.SegNo || existing.State != proto.SegmentState_Active {
		return false
	}
	segment.Metadata = &existing
	segment.Revision = kvs[0].ModRevision
	return true
}

func (e *metadataProviderEtcd) UpdateSegmentMetadata(ctx context.Context, logName string, logId int64, segmentMeta *SegmentMeta, oldState proto.SegmentState) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateSegmentMetadata")
	defer sp.End()
	startTime := time.Now()
	segmentKey := e.keyBuilder.BuildSegmentInstanceKey(logName, fmt.Sprintf("%d", segmentMeta.Metadata.GetSegNo()))
	segmentMetadata, err := pb.Marshal(segmentMeta.Metadata)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment metadata failed", zap.Error(err))
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a transaction
	txn := e.client.Txn(ctx1)

	// Update segmentKey if it exists
	txnResp, err := txn.If(
		// Ensure segmentKey exists
		clientv3.Compare(clientv3.ModRevision(segmentKey), "=", segmentMeta.Revision),
	).Then(
		// Update segmentKey with segmentMetadata
		clientv3.OpPut(segmentKey, string(segmentMetadata)),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update segment metadata transaction failed", zap.Error(err))
		return err
	}

	if !txnResp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment metadata revision is invalid or outdated", zap.String("logName", logName), zap.Int64("segmentId", segmentMeta.Metadata.GetSegNo()))
		return werr.ErrMetadataRevisionInvalid.WithCauseErrMsg(
			fmt.Sprintf("segment metadata revision is invalid or outdated for logName:%s segmentId:%d", logName, segmentMeta.Metadata.GetSegNo()),
		)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	// Update segment state metric if state changed
	newState := segmentMeta.Metadata.State
	if oldState != newState {
		logIdStr := strconv.FormatInt(logId, 10)
		metrics.UpdateSegmentState(e.logNs, logIdStr, oldState.String(), newState.String())
	}
	return nil
}

func (e *metadataProviderEtcd) GetSegmentMetadata(ctx context.Context, logName string, segmentId int64) (*SegmentMeta, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetSegmentMetadata")
	defer sp.End()
	startTime := time.Now()
	segmentKey := e.keyBuilder.BuildSegmentInstanceKey(logName, fmt.Sprintf("%d", segmentId))
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	getResp, getErr := e.client.Get(ctx1, segmentKey)
	if getErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get segment metadata failed", zap.Error(getErr))
		return nil, getErr
	}
	if len(getResp.Kvs) == 0 {
		logger.Ctx(ctx).Warn("segment meta not found", zap.String("logName", logName), zap.Int64("segmentId", segmentId))
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, werr.ErrSegmentNotFound.WithCauseErrMsg(
			fmt.Sprintf("segment meta not found for log:%s segment:%d", logName, segmentId),
		)
	}
	revision := getResp.Kvs[0].ModRevision
	segmentMetadata := &proto.SegmentMetadata{}
	if err := pb.Unmarshal(getResp.Kvs[0].Value, segmentMetadata); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal segment metadata failed", zap.Error(err))
		return nil, werr.ErrMetadataDecode.WithCauseErr(err)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return &SegmentMeta{
		Metadata: segmentMetadata,
		Revision: revision,
	}, nil
}

func (e *metadataProviderEtcd) GetAllSegmentMetadata(ctx context.Context, logName string) (map[int64]*SegmentMeta, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetAllSegmentMetadata")
	defer sp.End()
	startTime := time.Now()
	segmentKey := e.keyBuilder.BuildSegmentInstanceKey(logName, "")
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	getResp, getErr := e.client.Get(ctx1, segmentKey, clientv3.WithPrefix())
	if getErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get all segment metadata failed", zap.Error(getErr))
		return nil, getErr
	}

	segmentMetaMap := make(map[int64]*SegmentMeta)
	if len(getResp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_segment_metadata", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return segmentMetaMap, nil
	}

	segIds := make([]int64, 0)
	for _, kv := range getResp.Kvs {
		metadata := &proto.SegmentMetadata{}
		if err := pb.Unmarshal(kv.Value, metadata); err != nil {
			metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_segment_metadata", "error").Inc()
			metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
			logger.Ctx(ctx).Warn("unmarshal segment metadata failed", zap.Error(err))
			return nil, werr.ErrMetadataDecode.WithCauseErr(err)
		}
		segmentMeta := &SegmentMeta{
			Metadata: metadata,
			Revision: kv.ModRevision,
		}
		segmentMetaMap[metadata.SegNo] = segmentMeta
		segIds = append(segIds, metadata.SegNo)
	}
	logger.Ctx(ctx).Debug("GetAllSegmentMetadata", zap.String("logName", logName), zap.Int("segmentCount", len(segmentMetaMap)), zap.Int64s("segmentIds", segIds))
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_segment_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return segmentMetaMap, nil
}

func (e *metadataProviderEtcd) CheckSegmentExists(ctx context.Context, logName string, segmentId int64) (bool, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CheckSegmentExists")
	defer sp.End()
	startTime := time.Now()
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	segmentResp, err := e.client.Get(ctx1, e.keyBuilder.BuildSegmentInstanceKey(logName, fmt.Sprintf("%d", segmentId)))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "check_segment_exists", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "check_segment_exists", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("check segment exists failed", zap.Error(err))
		return false, err
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "check_segment_exists", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "check_segment_exists", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	if len(segmentResp.Kvs) == 0 {
		return false, nil
	}
	return true, nil
}

// DeleteSegmentMetadata deletes a segment metadata entry.
// It returns an error if the segment does not exist or if the deletion fails.
func (e *metadataProviderEtcd) DeleteSegmentMetadata(ctx context.Context, logName string, logId int64, segmentId int64, oldState proto.SegmentState) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "DeleteSegmentMetadata")
	defer sp.End()
	startTime := time.Now()

	segmentKey := e.keyBuilder.BuildSegmentInstanceKey(logName, fmt.Sprintf("%d", segmentId))
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a transaction
	txn := e.client.Txn(ctx1)

	// Delete the segment metadata if it exists
	txnResp, err := txn.If(
		// Ensure the segment exists
		clientv3.Compare(clientv3.CreateRevision(segmentKey), ">", 0),
	).Then(
		// Delete the segment metadata
		clientv3.OpDelete(segmentKey),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("delete segment metadata transaction failed", zap.Error(err))
		return werr.ErrMetadataWrite.WithCauseErr(err)
	}

	if !txnResp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment not found for deletion", zap.String("logName", logName), zap.Int64("segmentId", segmentId))
		return werr.ErrSegmentNotFound.WithCauseErrMsg(
			fmt.Sprintf("segment not found for logName:%s segmentId:%d", logName, segmentId),
		)
	}

	logger.Ctx(ctx).Info("Deleted segment metadata",
		zap.String("logName", logName),
		zap.Int64("logId", logId),
		zap.Int64("segmentId", segmentId),
		zap.String("segmentKey", segmentKey),
		zap.String("oldState", oldState.String()))

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	// Update segment state metric: decrement old state count
	logIdStr := strconv.FormatInt(logId, 10)
	metrics.WpClientSegmentState.WithLabelValues(e.logNs, logIdStr, oldState.String()).Dec()
	return nil
}

func (e *metadataProviderEtcd) StoreQuorumInfo(ctx context.Context, info *proto.QuorumInfo) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "StoreQuorumInfo")
	defer sp.End()
	startTime := time.Now()
	quorumKey := e.keyBuilder.BuildQuorumInfoKey(fmt.Sprintf("%d", info.Id))
	quorumInfoValue, err := pb.Marshal(info)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal quorum info failed", zap.Error(err))
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a transaction
	txn := e.client.Txn(ctx1)

	// Create quorum info if it does not already exist
	txnResp, err := txn.If(
		// Ensure quorumKey does not exist
		clientv3.Compare(clientv3.CreateRevision(quorumKey), "=", 0),
	).Then(
		// Create quorumKey with quorumInfoValue
		clientv3.OpPut(quorumKey, string(quorumInfoValue)),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("store quorum info transaction failed", zap.Error(err))
		return werr.ErrMetadataUpdateQuorum.WithCauseErr(err)
	}

	if !txnResp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("quorum info already exists", zap.Int64("quorumId", info.Id))
		return werr.ErrMetadataUpdateQuorum.WithCauseErrMsg(
			fmt.Sprintf("quorum info already exists for id:%d", info.Id),
		)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_quorum_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_quorum_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

func (e *metadataProviderEtcd) GetQuorumInfo(ctx context.Context, quorumId int64) (*proto.QuorumInfo, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetQuorumInfo")
	defer sp.End()
	startTime := time.Now()
	quorumKey := e.keyBuilder.BuildQuorumInfoKey(fmt.Sprintf("%d", quorumId))
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	getResp, getErr := e.client.Get(ctx1, quorumKey)
	if getErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get quorum info failed", zap.Error(getErr))
		return nil, werr.ErrMetadataRead.WithCauseErr(getErr)
	}
	if len(getResp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("quorum info not found", zap.Int64("quorumId", quorumId))
		return nil, werr.ErrMetadataRead.WithCauseErrMsg(fmt.Sprintf("quorum info not found for id:%d", quorumId))
	}

	quorumInfo := &proto.QuorumInfo{}
	if err := pb.Unmarshal(getResp.Kvs[0].Value, quorumInfo); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_quorum_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_quorum_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal quorum info failed", zap.Error(err))
		return nil, werr.ErrMetadataDecode.WithCauseErr(err)
	}
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_quorum_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_quorum_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return quorumInfo, nil
}

// readerTempInfoSessionTTLSeconds is the lease TTL protecting reader temp info
// keys in etcd. The session heartbeats the lease at ~TTL/3 independently of
// read progress, so an idle or lagging reader keeps its metadata (and the
// truncated-segment cleanup protection it provides) until the reader closes or
// its process dies. A variable so tests can shrink it to seconds.
var readerTempInfoSessionTTLSeconds = 60

// readerTempSession is the etcd implementation of ReaderTempInfoSession: the
// session guarding one reader's temp info, plus the open-position fields
// needed to rebuild the full ReaderTempInfo on update without a
// read-modify-write of the stored value. The owning reader holds it for its
// whole lifetime and hands it back on every update.
type readerTempSession struct {
	sync.Mutex
	session    *concurrency.Session
	logId      int64
	readerName string
	// closed is set (under the mutex) by DeleteReaderTempInfo / provider
	// Close(). An update handed a closed session must be refused: writing with
	// it would resurrect a deleted key on a session that nothing tracks or
	// closes anymore.
	closed        bool
	openTimestamp uint64
	openSegmentId int64
	openEntryId   int64
}

var _ ReaderTempInfoSession = (*readerTempSession)(nil)

func (s *readerTempSession) LogId() int64 { return s.logId }

func (s *readerTempSession) ReaderName() string { return s.readerName }

func (s *readerTempSession) IsActive() bool {
	s.Lock()
	defer s.Unlock()
	return !s.closed
}

// resolveReaderTempSession rejects a session this provider did not hand out.
// A nil or foreign session carries no ownership proof, and blindly writing the
// key for it would resurrect metadata for a reader that is gone.
func (e *metadataProviderEtcd) resolveReaderTempSession(session ReaderTempInfoSession) (*readerTempSession, error) {
	if session == nil {
		return nil, werr.ErrMetadataRead.WithCauseErrMsg("reader temp info session is nil")
	}
	entry, ok := session.(*readerTempSession)
	if !ok || entry == nil {
		return nil, werr.ErrMetadataRead.WithCauseErrMsg(fmt.Sprintf("unknown reader temp info session type %T", session))
	}
	return entry, nil
}

// newReaderTempSession grants a lease within the caller's deadline and wraps
// it in a session whose keepalive runs on the etcd client's own context.
// Handing the request context to concurrency.NewSession directly would be
// wrong on both ends: without it the Grant blocks on the client lifetime
// context while etcd is unreachable, and with it the keepalive would die as
// soon as the request context does, quietly expiring the key after one TTL —
// the exact defect this session exists to fix.
func (e *metadataProviderEtcd) newReaderTempSession(ctx context.Context) (*concurrency.Session, error) {
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	lease, err := e.client.Grant(ctx1, int64(readerTempInfoSessionTTLSeconds))
	if err != nil {
		return nil, err
	}
	session, err := concurrency.NewSession(e.client, concurrency.WithLease(lease.ID), concurrency.WithTTL(readerTempInfoSessionTTLSeconds))
	if err != nil {
		// Best effort: don't leave the fresh lease lingering for a full TTL
		revokeCtx, revokeCancel := e.getContextWithTimeout(context.Background())
		_, _ = e.client.Revoke(revokeCtx, lease.ID)
		revokeCancel()
		return nil, err
	}
	return session, nil
}

// closeReaderTempSession stops the keepalive and revokes the lease (which
// deletes every key attached to it) within the provider's request timeout.
// concurrency.Session.Close() is deliberately not used: it revokes under a
// deadline of one full session TTL on the etcd client's own context, so a
// reader closing while etcd is unreachable would block its caller — and
// provider Close() would block once per open reader — for a minute at a time.
// Orphaning alone is already safe: the lease then expires within its TTL.
func (e *metadataProviderEtcd) closeReaderTempSession(session *concurrency.Session) error {
	session.Orphan()
	ctx, cancel := e.getContextWithTimeout(context.Background())
	defer cancel()
	if _, err := e.client.Revoke(ctx, session.Lease()); err != nil {
		if rpctypes.Error(err) == rpctypes.ErrLeaseNotFound {
			// Already expired or revoked; the key is gone either way
			return nil
		}
		return err
	}
	return nil
}

// retireReaderTempSession marks a session closed and stops its keepalive.
// Idempotent, so retiring a session twice cannot revoke the same lease twice.
func (e *metadataProviderEtcd) retireReaderTempSession(ctx context.Context, entry *readerTempSession) {
	entry.Lock()
	defer entry.Unlock()
	if entry.closed {
		return
	}
	entry.closed = true
	if closeErr := e.closeReaderTempSession(entry.session); closeErr != nil {
		logger.Ctx(ctx).Warn("close reader temp info session failed",
			zap.String("readerName", entry.readerName),
			zap.Int64("logId", entry.logId),
			zap.Error(closeErr))
	}
}

// CreateReaderTempInfo registers one open reader and returns the session that
// keeps its temp info alive.
//
// readerName must be unique among live readers of the same log. Sessions are
// tracked per session object, not per name, so reopening a name that is still
// open does NOT swap out the old session: both would keep their own lease
// alive, and DeleteReaderTempInfo deletes by name, so closing either one would
// remove the surviving reader's key. Callers satisfy this by making the name
// unique per open (see OpenLogReader, which appends a nanosecond timestamp).
func (e *metadataProviderEtcd) CreateReaderTempInfo(ctx context.Context, readerName string, logId int64, fromSegmentId int64, fromEntryId int64) (ReaderTempInfoSession, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CreateReaderTempInfo")
	defer sp.End()
	startTime := time.Now()

	// Create a key path for the reader temporary information
	readerKey := e.keyBuilder.BuildLogReaderTempInfoKey(logId, readerName)

	// Create reader info structure
	ts := uint64(time.Now().UnixMilli())
	readerInfo := &proto.ReaderTempInfo{
		ReaderName:          readerName,
		OpenTimestamp:       ts,
		LogId:               logId,
		OpenSegmentId:       fromSegmentId,
		OpenEntryId:         fromEntryId,
		RecentReadSegmentId: fromSegmentId,
		RecentReadEntryId:   fromEntryId,
		RecentReadTimestamp: ts,
	}

	// Serialize to binary
	readerInfoValue, err := pb.Marshal(readerInfo)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal reader temp info failed", zap.Error(err))
		return nil, werr.ErrMetadataEncode.WithCauseErr(err)
	}

	// Create a session whose keepalive protects the key for the reader lifetime
	session, err := e.newReaderTempSession(ctx)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("create reader temp info session failed", zap.Error(err))
		return nil, werr.ErrMetadataWrite.WithCauseErr(err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Put reader info in etcd with the session lease
	_, err = e.client.Put(ctx1, readerKey, string(readerInfoValue), clientv3.WithLease(session.Lease()))
	if err != nil {
		if closeErr := e.closeReaderTempSession(session); closeErr != nil {
			logger.Ctx(ctx).Warn("close reader temp info session failed", zap.Error(closeErr))
		}
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("put reader temp info failed", zap.Error(err))
		return nil, werr.ErrMetadataWrite.WithCauseErr(err)
	}

	// Hand the session to the caller; the registry only exists so provider
	// Close() can stop keepalives whose reader never closed.
	readerSession := &readerTempSession{
		session:       session,
		logId:         logId,
		readerName:    readerName,
		openTimestamp: ts,
		openSegmentId: fromSegmentId,
		openEntryId:   fromEntryId,
	}

	logger.Ctx(ctx).Debug("Created reader temporary information with session lease",
		zap.String("readerName", readerName),
		zap.Int64("logId", logId),
		zap.Int64("openSegmentId", fromSegmentId),
		zap.Int64("openEntryId", fromEntryId),
		zap.Int64("leaseTTL", int64(readerTempInfoSessionTTLSeconds)),
		zap.Int64("leaseID", int64(session.Lease())))

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_reader_temp_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_reader_temp_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return readerSession, nil
}

// GetReaderTempInfo returns the temporary information for a specific reader
func (e *metadataProviderEtcd) GetReaderTempInfo(ctx context.Context, logId int64, readerName string) (*proto.ReaderTempInfo, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetReaderTempInfo")
	defer sp.End()
	startTime := time.Now()
	// Create the key path for the reader temporary information
	readerKey := e.keyBuilder.BuildLogReaderTempInfoKey(logId, readerName)
	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Get reader info from etcd
	resp, err := e.client.Get(ctx1, readerKey)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get reader temp info failed", zap.Error(err))
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}

	// Check if reader info exists
	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("reader temp info not found", zap.Int64("logId", logId), zap.String("readerName", readerName))
		return nil, werr.ErrMetadataRead.WithCauseErrMsg(fmt.Sprintf("reader temp info not found for logId:%d readerName:%s", logId, readerName))
	}

	// Decode reader info
	readerInfo := &proto.ReaderTempInfo{}
	if err := pb.Unmarshal(resp.Kvs[0].Value, readerInfo); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal reader temp info failed", zap.Error(err))
		return nil, werr.ErrMetadataDecode.WithCauseErr(err)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_reader_temp_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_reader_temp_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return readerInfo, nil
}

// GetAllReaderTempInfoForLog returns all reader temporary information for a given log
func (e *metadataProviderEtcd) GetAllReaderTempInfoForLog(ctx context.Context, logId int64) ([]*proto.ReaderTempInfo, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetAllReaderTempInfoForLog")
	defer sp.End()
	startTime := time.Now()
	// Create the prefix for all readers of this log
	readerPrefix := e.keyBuilder.BuildLogAllReaderTempInfosKey(logId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Get all reader infos with this prefix
	resp, err := e.client.Get(ctx1, readerPrefix, clientv3.WithPrefix())
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get all reader temp info failed", zap.Error(err))
		return nil, werr.ErrMetadataRead.WithCauseErr(err)
	}

	// Create result slice
	readers := make([]*proto.ReaderTempInfo, 0, len(resp.Kvs))

	// Decode each reader info
	for _, kv := range resp.Kvs {
		readerInfo := &proto.ReaderTempInfo{}
		if err := pb.Unmarshal(kv.Value, readerInfo); err != nil {
			logger.Ctx(ctx).Warn("Failed to decode reader temp info",
				zap.String("key", string(kv.Key)),
				zap.Error(err))
			continue
		}
		readers = append(readers, readerInfo)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_all_reader_temp_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_all_reader_temp_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return readers, nil
}

// UpdateReaderTempInfo updates the recent read position of the reader owning
// the given session.
func (e *metadataProviderEtcd) UpdateReaderTempInfo(ctx context.Context, session ReaderTempInfoSession, reportedAtMs int64, recentReadSegmentId int64, recentReadEntryId int64) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateReaderTempInfo")
	defer sp.End()
	startTime := time.Now()

	entry, err := e.resolveReaderTempSession(session)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update reader temp info with an unusable session", zap.Error(err))
		return err
	}

	logId, readerName := entry.logId, entry.readerName
	// Create the key path for the reader temporary information
	readerKey := e.keyBuilder.BuildLogReaderTempInfoKey(logId, readerName)

	entry.Lock()
	defer entry.Unlock()

	// The write is gated on the session still being live, not on the key still
	// existing in etcd: an open reader may recreate its temp info after a lease
	// loss, but a closed one must never resurrect it — a resurrected key with a
	// live keepalive would pin the cleanup low-watermark forever.
	if entry.closed {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("reader temp info not found", zap.Int64("logId", logId), zap.String("readerName", readerName))
		return werr.ErrMetadataRead.WithCauseErrMsg(fmt.Sprintf("reader temp info not found for logId:%d readerName:%s", logId, readerName))
	}

	// Rebuild the full reader info from the cached open position; the write is
	// an unconditional upsert so a key lost with an expired lease self-heals.
	readerInfo := &proto.ReaderTempInfo{
		ReaderName:          readerName,
		OpenTimestamp:       entry.openTimestamp,
		LogId:               logId,
		OpenSegmentId:       entry.openSegmentId,
		OpenEntryId:         entry.openEntryId,
		RecentReadSegmentId: recentReadSegmentId,
		RecentReadEntryId:   recentReadEntryId,
		RecentReadTimestamp: uint64(reportedAtMs),
	}
	bytes, err := pb.Marshal(readerInfo)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal reader temp info failed", zap.Error(err))
		return werr.ErrMetadataEncode.WithCauseErr(err)
	}

	leaseSession := entry.session
	select {
	case <-leaseSession.Done():
		// The session lease expired (e.g. an etcd partition outliving the TTL).
		// Orphan it before dropping it: its keepalive goroutine is gone but its
		// cancel func is not, and that context is a child of the etcd client's
		// long-lived one, so skipping this leaks a context per lost lease.
		leaseSession.Orphan()
		leaseSession = nil
	default:
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if leaseSession == nil {
			newSession, sessionErr := e.newReaderTempSession(ctx)
			if sessionErr != nil {
				metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Inc()
				metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
				logger.Ctx(ctx).Warn("recreate reader temp info session failed",
					zap.Int64("logId", logId), zap.String("readerName", readerName), zap.Error(sessionErr))
				return werr.ErrMetadataWrite.WithCauseErr(sessionErr)
			}
			entry.session = newSession
			leaseSession = newSession
			logger.Ctx(ctx).Info("recreated reader temp info session",
				zap.Int64("logId", logId), zap.String("readerName", readerName),
				zap.Int64("leaseID", int64(newSession.Lease())))
		}

		ctx1, cancel := e.getContextWithTimeout(ctx)
		_, lastErr = e.client.Put(ctx1, readerKey, string(bytes), clientv3.WithLease(leaseSession.Lease()))
		cancel()
		if lastErr == nil {
			break
		}
		// Rotate the session only when the lease itself is gone (revoked or
		// expired between the Done check and the Put). Closing a session
		// revokes its lease and etcd deletes every key attached to it, so
		// rotating on an unrelated failure (caller cancelled, etcd slow)
		// would delete the live reader's own temp info.
		leaseGone := rpctypes.Error(lastErr) == rpctypes.ErrLeaseNotFound
		if !leaseGone {
			select {
			case <-leaseSession.Done():
				leaseGone = true
			default:
			}
		}
		if !leaseGone {
			break
		}
		logger.Ctx(ctx).Warn("reader temp info lease lost, retrying with a fresh session",
			zap.Int64("logId", logId), zap.String("readerName", readerName), zap.Error(lastErr))
		if closeErr := e.closeReaderTempSession(leaseSession); closeErr != nil {
			logger.Ctx(ctx).Debug("close dead reader temp info session failed",
				zap.Int64("logId", logId), zap.String("readerName", readerName), zap.Error(closeErr))
		}
		leaseSession = nil
	}
	if lastErr != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update reader temp info failed", zap.Error(lastErr))
		return werr.ErrMetadataWrite.WithCauseErr(lastErr)
	}

	logger.Ctx(ctx).Debug("Updated reader temporary information",
		zap.String("readerName", readerName),
		zap.Int64("logId", logId),
		zap.Int64("recentReadSegmentId", recentReadSegmentId),
		zap.Int64("recentReadEntryId", recentReadEntryId))

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_reader_temp_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_reader_temp_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// DeleteReaderTempInfo retires the session and deletes the temporary
// information for its reader when it closes
func (e *metadataProviderEtcd) DeleteReaderTempInfo(ctx context.Context, session ReaderTempInfoSession) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "DeleteReaderTempInfo")
	defer sp.End()
	startTime := time.Now()

	entry, err := e.resolveReaderTempSession(session)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("delete reader temp info with an unusable session", zap.Error(err))
		return err
	}

	logId, readerName := entry.logId, entry.readerName
	// Create the key path for the reader temporary information
	readerKey := e.keyBuilder.BuildLogReaderTempInfoKey(logId, readerName)

	// Retire the session first so no keepalive outlives the reader; revoking
	// its lease already removes the key. The explicit delete below still runs:
	// it is the fallback for a key this process no longer owns (e.g. one the
	// reader recreated under a lease that has since been revoked elsewhere).
	e.retireReaderTempSession(ctx, entry)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Delete the reader information
	resp, err := e.client.Delete(ctx1, readerKey)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_reader_temp_info", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_reader_temp_info", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("delete reader temp info failed", zap.Error(err))
		return werr.ErrMetadataWrite.WithCauseErr(err)
	}

	// Check if the key existed
	if resp.Deleted == 0 {
		logger.Ctx(ctx).Warn("Reader temp info not found during deletion",
			zap.String("readerName", readerName),
			zap.Int64("logId", logId))
		// We don't return an error here since the end result is the same - the reader info doesn't exist
	} else {
		logger.Ctx(ctx).Debug("Deleted reader temporary information",
			zap.String("readerName", readerName),
			zap.Int64("logId", logId))
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_reader_temp_info", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_reader_temp_info", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

func (e *metadataProviderEtcd) CheckSessionLockAlive(ctx context.Context, sessionLock *SessionLock) (bool, error) {
	if sessionLock == nil || sessionLock.session == nil {
		return false, fmt.Errorf("session lock is not properly initialized")
	}

	leaseID := sessionLock.session.Lease()
	ttlResp, err := e.client.KeepAliveOnce(ctx, leaseID)
	if err != nil {
		return false, fmt.Errorf("failed to check lease TTL: %w", err)
	}

	return ttlResp.TTL > 0, nil
}

// Close releases the writer locks this provider holds.
//
// It releases only those. A writer lock is the provider's because a caller asks
// for it by log name and gives it back by log name; a reader temp info session
// is not, because CreateReaderTempInfo hands it to a reader that then owns it
// for its lifetime and retires it on its own Close. A reader that is never
// closed leaks its session, and that is a bug where the reader is, not something
// to absorb here - absorbing it would only clean up at shutdown anyway, leaving
// the low-watermark pinned for as long as the process runs.
//
// Stopping the keepalives is the stage with the correctness dependency: once
// nothing renews, every lease expires within one TTL even if every revocation
// below fails. Revocation only makes the keys disappear sooner than that, so it
// must never hold shutdown hostage - serial revocations against a partitioned
// etcd cost one request timeout each, which on a SIGTERM path exceeds any
// container termination grace period.
func (e *metadataProviderEtcd) Close() error {
	startTime := time.Now()

	writerLocks := make(map[string]*SessionLock)
	e.logWriterLocks.Range(func(key, value interface{}) bool {
		logName := key.(string)
		if sessionLock, ok := value.(*SessionLock); ok && sessionLock != nil {
			writerLocks[logName] = sessionLock
		}
		e.logWriterLocks.Delete(key)
		return true
	})

	// Stop every keepalive first; the revocations below are the best-effort half.
	for logName, sessionLock := range writerLocks {
		sessionLock.MarkInvalid()
		leaseId := int64(-1)
		if sessionLock.session != nil {
			leaseId = int64(sessionLock.session.Lease())
			// Orphan rather than Session.Close(): Close() revokes under a
			// deadline of one full session TTL on the etcd client's own context.
			sessionLock.session.Orphan()
		}
		logger.Ctx(context.Background()).Info("Closed writer lock for log", zap.String("logName", logName), zap.Int64("leaseID", leaseId))
	}

	// Best-effort cleanup, all of it inside one request timeout.
	ctx, cancel := e.getContextWithTimeout(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for logName, sessionLock := range writerLocks {
		wg.Add(1)
		go func(logName string, sessionLock *SessionLock) {
			defer wg.Done()
			if sessionLock.mutex != nil {
				if err := sessionLock.mutex.Unlock(ctx); err != nil {
					logger.Ctx(ctx).Warn("Failed to unlock writer lock during close",
						zap.String("logName", logName), zap.Error(err))
				}
			}
			if sessionLock.session != nil {
				if _, err := e.client.Revoke(ctx, sessionLock.session.Lease()); err != nil && rpctypes.Error(err) != rpctypes.ErrLeaseNotFound {
					logger.Ctx(ctx).Warn("Failed to revoke lock session lease during close",
						zap.String("logName", logName), zap.Error(err))
				}
			}
		}(logName, sessionLock)
	}
	wg.Wait()

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "close", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "close", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// CreateSegmentCleanupStatus creates a new segment cleanup status record
func (e *metadataProviderEtcd) CreateSegmentCleanupStatus(ctx context.Context, status *proto.SegmentCleanupStatus) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CreateSegmentCleanupStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCleanupStatusKey(status.LogId, status.SegmentId)
	bytes, err := proto.MarshalSegmentCleanupStatus(status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment cleanup status failed", zap.Error(err))
		return fmt.Errorf("failed to marshal segment cleanup status: %w", err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a new transaction
	txn := e.client.Txn(ctx1)

	// First check if it already exists
	cmp := clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
	put := clientv3.OpPut(key, string(bytes))

	resp, err := txn.If(cmp).Then(put).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("create segment cleanup status transaction failed", zap.Error(err))
		return fmt.Errorf("failed to create segment cleanup status: %w", err)
	}

	if !resp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment cleanup status already exists", zap.String("key", key))
		return fmt.Errorf("segment cleanup status already exists: %s", key)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_cleanup_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// UpdateSegmentCleanupStatus updates an existing segment cleanup status
func (e *metadataProviderEtcd) UpdateSegmentCleanupStatus(ctx context.Context, status *proto.SegmentCleanupStatus) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateSegmentCleanupStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCleanupStatusKey(status.LogId, status.SegmentId)
	bytes, err := proto.MarshalSegmentCleanupStatus(status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment cleanup status failed", zap.Error(err))
		return fmt.Errorf("failed to marshal segment cleanup status: %w", err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Start a new transaction
	txn := e.client.Txn(ctx1)

	// Check if it exists
	cmp := clientv3.Compare(clientv3.CreateRevision(key), ">", 0)
	put := clientv3.OpPut(key, string(bytes))

	resp, err := txn.If(cmp).Then(put).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update segment cleanup status transaction failed", zap.Error(err))
		return fmt.Errorf("failed to update segment cleanup status: %w", err)
	}

	if !resp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment cleanup status does not exist", zap.String("key", key))
		return fmt.Errorf("segment cleanup status does not exist: %s", key)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_cleanup_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// GetSegmentCleanupStatus retrieves the cleanup status for a segment
func (e *metadataProviderEtcd) GetSegmentCleanupStatus(ctx context.Context, logId, segmentId int64) (*proto.SegmentCleanupStatus, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetSegmentCleanupStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCleanupStatusKey(logId, segmentId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	resp, err := e.client.Get(ctx1, key)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get segment cleanup status failed", zap.Error(err))
		return nil, fmt.Errorf("failed to get segment cleanup status: %w", err)
	}

	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_cleanup_status", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, nil
	}

	status := &proto.SegmentCleanupStatus{}
	err = proto.UnmarshalSegmentCleanupStatus(resp.Kvs[0].Value, status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal segment cleanup status failed", zap.Error(err))
		return nil, fmt.Errorf("failed to unmarshal segment cleanup status: %w", err)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_cleanup_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return status, nil
}

// DeleteSegmentCleanupStatus deletes the cleanup status for a segment
func (e *metadataProviderEtcd) DeleteSegmentCleanupStatus(ctx context.Context, logId, segmentId int64) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "DeleteSegmentCleanupStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCleanupStatusKey(logId, segmentId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	_, err := e.client.Delete(ctx1, key)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("delete segment cleanup status failed", zap.Error(err))
		return fmt.Errorf("failed to delete segment cleanup status: %w", err)
	}

	logger.Ctx(ctx).Info("Deleted segment cleanup status",
		zap.Int64("logId", logId),
		zap.Int64("segmentId", segmentId),
		zap.String("key", key))

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_cleanup_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// ListSegmentCleanupStatus lists all cleanup statuses for a log
func (e *metadataProviderEtcd) ListSegmentCleanupStatus(ctx context.Context, logId int64) ([]*proto.SegmentCleanupStatus, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ListSegmentCleanupStatus")
	defer sp.End()
	startTime := time.Now()
	// Create a prefix key for the log to retrieve all segments
	// Trailing-slash prefix so listing cleaning/12 cannot also match cleaning/123, cleaning/120, ...
	// (records are handled by SegmentId alone downstream, so a cross-log match would corrupt state).
	prefix := e.keyBuilder.BuildLogCleanupStatusPrefix(logId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	resp, err := e.client.Get(ctx1, prefix, clientv3.WithPrefix())
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_cleanup_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_cleanup_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("list segment cleanup statuses failed", zap.Error(err))
		return nil, fmt.Errorf("failed to list segment cleanup statuses: %w", err)
	}

	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_cleanup_status", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return []*proto.SegmentCleanupStatus{}, nil
	}

	statuses := make([]*proto.SegmentCleanupStatus, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		status := &proto.SegmentCleanupStatus{}
		err = proto.UnmarshalSegmentCleanupStatus(kv.Value, status)
		if err != nil {
			// Skip the corrupt record instead of failing the whole list (same hardening as the
			// sibling marking list): one bad value must not poison the truncate cleanup and the
			// orphan sweep for the entire log.
			logger.Ctx(ctx).Warn("skipping unparseable segment cleanup status",
				zap.String("key", string(kv.Key)), zap.Error(err))
			continue
		}
		statuses = append(statuses, status)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_cleanup_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_cleanup_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return statuses, nil
}

// CreateSegmentCompactedNotifyStatus creates a new compacted-mark distribution status record
func (e *metadataProviderEtcd) CreateSegmentCompactedNotifyStatus(ctx context.Context, status *proto.SegmentCompactedNotifyStatus) (int64, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "CreateSegmentCompactedNotifyStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCompactedNotifyStatusKey(status.LogId, status.SegmentId)
	bytes, err := proto.MarshalSegmentCompactedNotifyStatus(status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment compacted notify status failed", zap.Error(err))
		return 0, fmt.Errorf("failed to marshal segment compacted notify status: %w", err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Create-if-absent transaction
	txn := e.client.Txn(ctx1)
	cmp := clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
	put := clientv3.OpPut(key, string(bytes))

	resp, err := txn.If(cmp).Then(put).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("create segment compacted notify status transaction failed", zap.Error(err))
		return 0, fmt.Errorf("failed to create segment compacted notify status: %w", err)
	}

	if !resp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment compacted notify status already exists", zap.String("key", key))
		return 0, fmt.Errorf("segment compacted notify status already exists: %s", key)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "create_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	// A single-put txn: the created key's ModRevision equals the txn's header revision.
	return resp.Header.Revision, nil
}

// UpdateSegmentCompactedNotifyStatus updates an existing compacted-mark distribution status
func (e *metadataProviderEtcd) UpdateSegmentCompactedNotifyStatus(ctx context.Context, status *proto.SegmentCompactedNotifyStatus, expectedRevision int64) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "UpdateSegmentCompactedNotifyStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCompactedNotifyStatusKey(status.LogId, status.SegmentId)
	bytes, err := proto.MarshalSegmentCompactedNotifyStatus(status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("marshal segment compacted notify status failed", zap.Error(err))
		return fmt.Errorf("failed to marshal segment compacted notify status: %w", err)
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	// Compare-and-swap on the record's ModRevision: the update lands only if the record is
	// exactly the version the caller read (expectedRevision). This closes the manager's
	// read → distribute (seconds) → write-back race against a concurrent operator action
	// ("wp marking confirm"): the stale write-back fails with ErrMetadataRevisionConflict
	// instead of silently clobbering NOTIFY_OPERATOR_CONFIRMED. A deleted (reaped) record
	// fails the same compare (ModRevision 0), which is equally correct — do not resurrect it.
	txn := e.client.Txn(ctx1)
	cmp := clientv3.Compare(clientv3.ModRevision(key), "=", expectedRevision)
	put := clientv3.OpPut(key, string(bytes))

	resp, err := txn.If(cmp).Then(put).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("update segment compacted notify status transaction failed", zap.Error(err))
		return fmt.Errorf("failed to update segment compacted notify status: %w", err)
	}

	if !resp.Succeeded {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("segment compacted notify status modified concurrently (or deleted); not overwriting",
			zap.String("key", key), zap.Int64("expectedRevision", expectedRevision))
		return werr.ErrMetadataRevisionConflict.WithCauseErrMsg(fmt.Sprintf("segment compacted notify status %s changed since revision %d", key, expectedRevision))
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "update_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// GetSegmentCompactedNotifyStatus retrieves the compacted-mark distribution status for a segment
func (e *metadataProviderEtcd) GetSegmentCompactedNotifyStatus(ctx context.Context, logId, segmentId int64) (*proto.SegmentCompactedNotifyStatus, int64, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetSegmentCompactedNotifyStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCompactedNotifyStatusKey(logId, segmentId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	resp, err := e.client.Get(ctx1, key)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get segment compacted notify status failed", zap.Error(err))
		return nil, 0, fmt.Errorf("failed to get segment compacted notify status: %w", err)
	}

	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil, 0, nil
	}

	status := &proto.SegmentCompactedNotifyStatus{}
	err = proto.UnmarshalSegmentCompactedNotifyStatus(resp.Kvs[0].Value, status)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("unmarshal segment compacted notify status failed", zap.Error(err))
		return nil, 0, fmt.Errorf("failed to unmarshal segment compacted notify status: %w", err)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return status, resp.Kvs[0].ModRevision, nil
}

// DeleteSegmentCompactedNotifyStatus deletes the compacted-mark distribution status for a segment
func (e *metadataProviderEtcd) DeleteSegmentCompactedNotifyStatus(ctx context.Context, logId, segmentId int64) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "DeleteSegmentCompactedNotifyStatus")
	defer sp.End()
	startTime := time.Now()
	key := e.keyBuilder.BuildSegmentCompactedNotifyStatusKey(logId, segmentId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	_, err := e.client.Delete(ctx1, key)
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("delete segment compacted notify status failed", zap.Error(err))
		return fmt.Errorf("failed to delete segment compacted notify status: %w", err)
	}

	logger.Ctx(ctx).Info("Deleted segment compacted notify status",
		zap.Int64("logId", logId),
		zap.Int64("segmentId", segmentId),
		zap.String("key", key))

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_segment_compacted_notify_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// ListSegmentCompactedNotifyStatus lists all compacted-mark distribution statuses for a log
func (e *metadataProviderEtcd) ListSegmentCompactedNotifyStatus(ctx context.Context, logId int64) ([]*proto.SegmentCompactedNotifyStatus, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "ListSegmentCompactedNotifyStatus")
	defer sp.End()
	startTime := time.Now()
	// Trailing-slash prefix so listing marking/12 cannot also match marking/123, marking/120, ...
	// Without it a settled record from another log (segments start at 0 in every log) would seed
	// this log's same-numbered segment as settled and silently skip its mark distribution.
	prefix := e.keyBuilder.BuildLogCompactedNotifyStatusPrefix(logId)

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()
	resp, err := e.client.Get(ctx1, prefix, clientv3.WithPrefix())
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("list segment compacted notify statuses failed", zap.Error(err))
		return nil, fmt.Errorf("failed to list segment compacted notify statuses: %w", err)
	}

	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return []*proto.SegmentCompactedNotifyStatus{}, nil
	}

	statuses := make([]*proto.SegmentCompactedNotifyStatus, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		status := &proto.SegmentCompactedNotifyStatus{}
		err = proto.UnmarshalSegmentCompactedNotifyStatus(kv.Value, status)
		if err != nil {
			// Skip the corrupt record instead of failing the whole list: one bad value must not
			// poison every consumer (the notify seed, the orphan sweep, wp marking) for the
			// entire log — the CLI already tolerates unparseable records the same way. The bad
			// key itself is bounded (reaped with the log) and loudly logged here.
			logger.Ctx(ctx).Warn("skipping unparseable segment compacted notify status",
				zap.String("key", string(kv.Key)), zap.Error(err))
			continue
		}
		statuses = append(statuses, status)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "list_segment_compacted_notify_status", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return statuses, nil
}

// StoreOrGetConditionWriteResult attempts to store the condition write detection result.
// If the key doesn't exist, it stores the value and returns it.
// If the key already exists, it retrieves and returns the existing value.
func (e *metadataProviderEtcd) StoreOrGetConditionWriteResult(ctx context.Context, detected bool) (bool, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "StoreOrGetConditionWriteResult")
	defer sp.End()
	startTime := time.Now()

	// Convert bool to string for storage
	valueToStore := "false"
	if detected {
		valueToStore = "true"
	}

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Start a transaction with CAS logic
	txn := e.client.Txn(ctx1)

	// Try to create the key if it doesn't exist, otherwise get the existing value
	txnResp, err := txn.If(
		// Check if key doesn't exist
		clientv3.Compare(clientv3.CreateRevision(e.keyBuilder.ConditionWriteKey()), "=", 0),
	).Then(
		// Key doesn't exist, store our detected value
		clientv3.OpPut(e.keyBuilder.ConditionWriteKey(), valueToStore),
	).Else(
		// Key exists, read the existing value
		clientv3.OpGet(e.keyBuilder.ConditionWriteKey()),
	).Commit()
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_or_get_condition_write", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_or_get_condition_write", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("store or get condition write result failed", zap.Error(err))
		return false, werr.ErrMetadataWrite.WithCauseErr(err)
	}

	if txnResp.Succeeded {
		// We successfully stored our value, return it
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_or_get_condition_write", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_or_get_condition_write", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Info("stored condition write result as first node", zap.Bool("detected", detected))
		return detected, nil
	}

	// Key already exists, parse the existing value from Else operation
	if len(txnResp.Responses) == 0 || len(txnResp.Responses[0].GetResponseRange().Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_or_get_condition_write", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_or_get_condition_write", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("condition write key exists but failed to retrieve value")
		return false, werr.ErrMetadataRead.WithCauseErrMsg("condition write key exists but no value retrieved")
	}

	existingValue := string(txnResp.Responses[0].GetResponseRange().Kvs[0].Value)
	result := existingValue == "true"

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_or_get_condition_write", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_or_get_condition_write", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	logger.Ctx(ctx).Info("retrieved existing condition write result from another node",
		zap.Bool("ourDetection", detected),
		zap.Bool("agreedResult", result))

	return result, nil
}

// StoreConditionWriteEnabled overwrites the condition write cluster decision to enabled.
// Callers must only invoke this after capability verification succeeds under strict enable-style
// semantics: explicit enable mode, or legacy auto mode with no persisted cluster decision.
// Overwriting false is safe there because callers verify support before writing true, and the
// operation is idempotent.
func (e *metadataProviderEtcd) StoreConditionWriteEnabled(ctx context.Context) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "StoreConditionWriteEnabled")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	_, err := e.client.Put(ctx1, e.keyBuilder.ConditionWriteKey(), "true")
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_condition_write_enabled", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_condition_write_enabled", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("store condition write enabled result failed", zap.Error(err))
		return werr.ErrMetadataWrite.WithCauseErr(err)
	}

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "store_condition_write_enabled", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "store_condition_write_enabled", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	logger.Ctx(ctx).Info("stored condition write result as enabled")
	return nil
}

// GetConditionWriteResult retrieves the condition write detection result.
// Returns the stored value if the key exists.
// Returns an error if the key doesn't exist or if there's an etcd operation error.
func (e *metadataProviderEtcd) GetConditionWriteResult(ctx context.Context) (bool, error) {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "GetConditionWriteResult")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Get the condition write key from etcd
	resp, err := e.client.Get(ctx1, e.keyBuilder.ConditionWriteKey())
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_condition_write", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_condition_write", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("get condition write result failed", zap.Error(err))
		return false, werr.ErrMetadataRead.WithCauseErr(err)
	}

	// Check if key exists
	if len(resp.Kvs) == 0 {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_condition_write", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_condition_write", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		logger.Ctx(ctx).Warn("condition write key does not exist")
		return false, werr.ErrMetadataKeyNotExists
	}

	// Parse the value
	value := string(resp.Kvs[0].Value)
	result := value == "true"

	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "get_condition_write", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "get_condition_write", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	logger.Ctx(ctx).Info("retrieved condition write result", zap.Bool("result", result))

	return result, nil
}

func (e *metadataProviderEtcd) DeleteLogMetadata(ctx context.Context, logName string, force bool) error {
	ctx, sp := otel.Tracer(CurrentScopeName).Start(ctx, "DeleteLogMetadata")
	defer sp.End()
	startTime := time.Now()

	ctx1, cancel := e.getContextWithTimeout(ctx)
	defer cancel()

	// Read the active log key RAW so we can distinguish "absent" (idempotent no-op)
	// from a genuine read error, and capture ModRevision + logId for CAS/scoping.
	// The ModRevision compare below is what makes this safe against a concurrent
	// delete, or a delete and recreate of the same name, in this process or another.
	logResp, err := e.client.Get(ctx1, e.keyBuilder.BuildLogKey(logName))
	if err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return werr.ErrMetadataRead.WithCauseErr(err)
	}
	if len(logResp.Kvs) == 0 {
		// already deleted/freed — idempotent no-op, counts as success
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil
	}
	rev := logResp.Kvs[0].ModRevision
	logMetaValue := logResp.Kvs[0].Value
	logMeta := &proto.LogMeta{}
	if err := pb.Unmarshal(logMetaValue, logMeta); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return werr.ErrMetadataDecode.WithCauseErr(err)
	}
	logId := logMeta.LogId

	if !force {
		// force=false: two-phase approach to stay under etcd's --max-txn-ops limit.
		//
		// Phase 1 — park (idempotent plain puts, no CAS, batched to ≤maxTxnOps per txn).
		// We park everything BEFORE the delete so we never delete-without-parking even
		// if the process crashes between the two phases.
		//
		// Phase 2 — atomic delete with CAS (constant 5 ops, unchanged).
		// If the CAS misses (log was concurrently recreated), we return nil and leave
		// harmless orphan parked copies under logs-deleted/<name>-<ts>/ — acceptable.
		if err := e.parkLogInBatches(ctx1, logName, logMetaValue); err != nil {
			metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "error").Inc()
			metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
			return err
		}

		// Phase 2: constant-size atomic delete guarded by ModRevision CAS.
		if err := e.casDeleteActiveSubtree(ctx1, logName, rev, e.buildActiveSubtreeDeleteOps(logName, logId)); err != nil {
			metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "error").Inc()
			metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
			return err
		}
		logger.Ctx(ctx).Info("Deleted log metadata",
			zap.String("logName", logName),
			zap.Int64("logId", logId),
			zap.Bool("force", false),
			zap.Int64("truncatedSegmentId", logMeta.TruncatedSegmentId),
			zap.Int64("truncatedEntryId", logMeta.TruncatedEntryId))
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "success").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
		return nil
	}

	// force=true: single transaction — only 5 constant delete ops, no park puts, safe regardless of segment count.
	// CAS on the log key's ModRevision: if the name was deleted+recreated between
	// our read and now, the revision differs and we must NOT clobber the new log.
	if err := e.casDeleteActiveSubtree(ctx1, logName, rev, e.buildActiveSubtreeDeleteOps(logName, logId)); err != nil {
		metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "error").Inc()
		metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "error").Observe(float64(time.Since(startTime).Milliseconds()))
		return err
	}
	logger.Ctx(ctx).Info("Deleted log metadata",
		zap.String("logName", logName),
		zap.Int64("logId", logId),
		zap.Bool("force", true),
		zap.Int64("truncatedSegmentId", logMeta.TruncatedSegmentId),
		zap.Int64("truncatedEntryId", logMeta.TruncatedEntryId))
	metrics.WpEtcdMetaOperationsTotal.WithLabelValues(e.logNs, "delete_log_metadata", "success").Inc()
	metrics.WpEtcdMetaOperationLatency.WithLabelValues(e.logNs, "delete_log_metadata", "success").Observe(float64(time.Since(startTime).Milliseconds()))
	return nil
}

// buildActiveSubtreeDeleteOps returns the scoped, sibling-safe delete ops for a log's active subtree.
func (e *metadataProviderEtcd) buildActiveSubtreeDeleteOps(logName string, logId int64) []clientv3.Op {
	kb := e.keyBuilder
	return []clientv3.Op{
		clientv3.OpDelete(kb.BuildLogKey(logName)),
		clientv3.OpDelete(kb.BuildLogLockKey(logName)),
		clientv3.OpDelete(kb.BuildSegmentInstanceKey(logName, ""), clientv3.WithPrefix()),
		clientv3.OpDelete(kb.BuildLogAllReaderTempInfosKey(logId), clientv3.WithPrefix()),
		clientv3.OpDelete(kb.BuildLogCleanupStatusPrefix(logId), clientv3.WithPrefix()),
		clientv3.OpDelete(kb.BuildLogCompactedNotifyStatusPrefix(logId), clientv3.WithPrefix()),
	}
}

// casDeleteActiveSubtree runs the ModRevision-guarded delete txn; a CAS miss is treated as already-deleted (nil).
func (e *metadataProviderEtcd) casDeleteActiveSubtree(ctx context.Context, logName string, rev int64, ops []clientv3.Op) error {
	txnResp, err := e.client.Txn(ctx).If(
		clientv3.Compare(clientv3.ModRevision(e.keyBuilder.BuildLogKey(logName)), "=", rev),
	).Then(ops...).Commit()
	if err != nil {
		logger.Ctx(ctx).Warn("delete log metadata txn failed", zap.String("logName", logName), zap.Error(err))
		return werr.ErrMetadataDelete.WithCauseErr(err)
	}
	if !txnResp.Succeeded {
		logger.Ctx(ctx).Info("delete log metadata CAS miss; treating as already-deleted", zap.String("logName", logName))
	}
	return nil
}

// parkLogInBatches copies LogMeta + all segment records to logs-deleted/<name>-<ts>/
// using plain (no-CAS) transactions capped at maxTxnOps ops each. This keeps every
// batch well under etcd's default --max-txn-ops=128 limit regardless of segment count.
func (e *metadataProviderEtcd) parkLogInBatches(ctx context.Context, logName string, logMetaValue []byte) error {
	kb := e.keyBuilder
	// Use nanosecond granularity so that two soft-deletes of the same name within
	// the same second produce distinct parked keys rather than overwriting each other.
	ts := time.Now().UnixNano()

	// Read all segment kvs raw.
	//
	// A segment stored between this read and the delete below is deleted without
	// a parked copy. No lock here closes that window and none ever did: another
	// client process parks and deletes without consulting this one. What is lost
	// is one archived copy of a segment created while its own log was being
	// deleted; the delete itself stays atomic and CAS-guarded.
	segResp, err := e.client.Get(ctx, kb.BuildSegmentInstanceKey(logName, ""), clientv3.WithPrefix())
	if err != nil {
		return werr.ErrMetadataRead.WithCauseErr(err)
	}

	// Build the full list of park puts: 1 LogMeta put + N segment puts.
	allPuts := make([]clientv3.Op, 0, 1+len(segResp.Kvs))
	allPuts = append(allPuts, clientv3.OpPut(kb.BuildLogDeletedKey(logName, ts), string(logMetaValue)))
	for _, kv := range segResp.Kvs {
		segId, perr := segmentIdFromKey(string(kv.Key))
		if perr != nil {
			logger.Ctx(ctx).Warn("skipping unparseable segment key while parking deleted log",
				zap.String("key", string(kv.Key)), zap.Error(perr))
			continue
		}
		allPuts = append(allPuts, clientv3.OpPut(kb.BuildLogDeletedSegmentKey(logName, ts, segId), string(kv.Value)))
	}

	// Commit in chunks of at most maxTxnOps (plain puts, no If — always succeeds).
	for i := 0; i < len(allPuts); i += maxTxnOps {
		end := i + maxTxnOps
		if end > len(allPuts) {
			end = len(allPuts)
		}
		chunk := allPuts[i:end]
		if _, txnErr := e.client.Txn(ctx).Then(chunk...).Commit(); txnErr != nil {
			return werr.ErrMetadataWrite.WithCauseErr(txnErr)
		}
	}
	return nil
}

// segmentIdFromKey extracts the trailing numeric segment id from a .../segments/<id> key.
func segmentIdFromKey(key string) (int64, error) {
	idx := strings.LastIndex(key, "/")
	if idx < 0 {
		return 0, fmt.Errorf("not a segment key: %s", key)
	}
	return strconv.ParseInt(key[idx+1:], 10, 64)
}

// getContextWithTimeout returns a context with timeout
// NOTE: uniformly create etcd request context to avoid using upper-layer passed ctx with auth contamination
func (e *metadataProviderEtcd) getContextWithTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return getEtcdContextWithTimeout(ctx, e.requestTimeout)
}

func getEtcdContextWithTimeout(ctx context.Context, requestTimeout time.Duration) (context.Context, context.CancelFunc) {
	// Use original ctx as base to preserve context values,
	// but remove RBAC auth info to avoid auth contamination in etcd requests
	newCtx := ctx

	// Extract metadata from incoming context, copy it, and remove auth-related keys
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		mdCopy := md.Copy()
		mdCopy.Delete("authorization")
		mdCopy.Delete("token")
		newCtx = metadata.NewIncomingContext(ctx, mdCopy)
	}
	return context.WithTimeout(newCtx, requestTimeout)
}
