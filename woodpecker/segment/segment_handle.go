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

package segment

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/zilliztech/woodpecker/common/conc"
	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/metrics"
	storageclient "github.com/zilliztech/woodpecker/common/objectstorage"
	"github.com/zilliztech/woodpecker/common/topology"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/meta"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/server/storage"
	"github.com/zilliztech/woodpecker/server/storage/objectstorage"
	"github.com/zilliztech/woodpecker/woodpecker/client"
)

const (
	SegmentHandleScopeName = "SegmentHandle"
)

//go:generate mockery --dir=./woodpecker/segment --name=SegmentHandle --structname=SegmentHandle --output=mocks/mocks_woodpecker/mocks_segment_handle --filename=mock_segment_handle.go --with-expecter=true  --outpkg=mocks_segment_handle
type SegmentHandle interface {
	// GetLogName to which the segment belongs
	GetLogName() string
	// GetId of the segment
	GetId(ctx context.Context) int64
	// AppendAsync data to the segment asynchronously
	AppendAsync(ctx context.Context, bytes []byte, callback func(segmentId int64, entryId int64, err error))
	// ReadBatchAdv num of entries from the segment
	ReadBatchAdv(ctx context.Context, from int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error)
	// GetLastAddConfirmed entryId for the segment
	GetLastAddConfirmed(ctx context.Context) (int64, error)
	// GetLastAddPushed entryId for the segment
	GetLastAddPushed(ctx context.Context) (int64, error)
	// GetMetadata of the segment
	GetMetadata(ctx context.Context) *meta.SegmentMeta
	// RefreshAndGetMetadata of the segment
	RefreshAndGetMetadata(ctx context.Context) error
	// GetQuorumInfo of the segment if it's a active segment
	GetQuorumInfo(ctx context.Context) (*proto.QuorumInfo, error)
	// IsWritable check if the segment is writable
	IsWritable(ctx context.Context) (bool, error)
	// ForceCompleteAndClose the segment
	ForceCompleteAndClose(ctx context.Context) error
	// SendAppendSuccessCallbacks called when an appendOp operation is successful
	SendAppendSuccessCallbacks(ctx context.Context, triggerEntryId int64)
	// HandleAppendRequestFailure reports a final per-replica failure, after retry policy is exhausted.
	HandleAppendRequestFailure(ctx context.Context, triggerEntryId int64, err error, serverIndex int, serverAddr string)
	// GetSize get the size of the segment
	GetSize(ctx context.Context) int64
	// GetBlocksCount get the number of blocks in the segment
	GetBlocksCount(ctx context.Context) int64
	// Complete the segment writing
	// Deprecated, not used in main logic
	Complete(ctx context.Context) (int64, error)
	// FenceAndComplete recovers an active segment for OpenWriter and may return on a safe quorum.
	FenceAndComplete(ctx context.Context) (int64, error)
	// Compact is a recovery or compaction operation
	Compact(ctx context.Context) error
	// SetRollingReady rejects new appends and schedules background completion
	// once pending appends drain. Completion failures invalidate the writer
	// through its notifier; callers need not wait before creating the next segment.
	SetRollingReady(ctx context.Context) error
	// IsForceRollingReady check if the segment is ready for rolling
	IsForceRollingReady(ctx context.Context) bool
	// GetLastAccessTime get the last access time of the segment
	GetLastAccessTime() int64
	// SetWriterInvalidationNotifier set the expired trigger
	SetWriterInvalidationNotifier(ctx context.Context, f func(ctx context.Context, reason string))
}

func NewSegmentHandle(ctx context.Context, logId int64, logName string, segmentMeta *meta.SegmentMeta, metadata meta.MetadataProvider, clientPool client.LogStoreClientPool, cfg *config.Configuration, canWrite bool, objectStorageClient storageclient.ObjectStorage) SegmentHandle {
	segmentHandle := &segmentHandleImpl{
		bucketName:          cfg.Minio.BucketName,
		rootPath:            cfg.Minio.RootPath,
		logId:               logId,
		logName:             logName,
		segmentId:           segmentMeta.Metadata.SegNo,
		metadata:            metadata,
		ClientPool:          clientPool,
		quorumInfo:          segmentMeta.Metadata.Quorum,
		cfg:                 cfg,
		logNs:               metrics.BuildLogNs(cfg.Minio.BucketName, cfg.Minio.RootPath),
		objectStorageClient: objectStorageClient,
		lacSyncNotify:       make(chan struct{}, 1),
		lacSyncStop:         make(chan struct{}),
	}
	segmentHandle.lacSyncLatest.Store(segmentMeta.Metadata.LastEntryId)
	segmentHandle.finalLAC.Store(segmentMeta.Metadata.LastEntryId)
	segmentHandle.segmentMetaCache.Store(segmentMeta)
	segmentHandle.fencedState.Store(false)
	segmentHandle.rollingState.Store(false)
	segmentHandle.lastAccessTime.Store(time.Now().UnixMilli())
	if canWrite {
		segmentHandle.canWriteState.Store(true)
		metrics.SetWriteFrontier(
			segmentHandle.logNs,
			strconv.FormatInt(segmentHandle.logId, 10),
			segmentHandle.segmentId,
			segmentMeta.Metadata.LastEntryId,
		)
		metrics.SetActiveSegmentNodes(
			segmentHandle.logNs,
			strconv.FormatInt(segmentHandle.logId, 10),
			strconv.FormatInt(segmentHandle.segmentId, 10),
			activeSegmentNodes(segmentHandle.quorumInfo),
		)
		segmentHandle.appender = newSegmentAppender(clientPool, cfg, logId, segmentMeta.Metadata, segmentHandle.appendCallbacks())
		segmentHandle.completionMgr = newCompletionManager(segmentHandle)
		segmentHandle.completionMgr.Start(context.Background())
		segmentHandle.lacSyncStarted.Store(true)
		go segmentHandle.lacSyncLoop()
	}
	return segmentHandle
}

// NewSegmentHandleWithAppendOpsQueue is retained for tests that inject pending logical ops.
func NewSegmentHandleWithAppendOpsQueue(ctx context.Context, logId int64, logName string, segmentMeta *meta.SegmentMeta, metadata meta.MetadataProvider, clientPool client.LogStoreClientPool, cfg *config.Configuration, testAppendOpsQueue *list.List) SegmentHandle {
	return NewSegmentHandleWithAppendOpsQueueWithWritable(ctx, logId, logName, segmentMeta, metadata, clientPool, cfg, testAppendOpsQueue, false)
}

func NewSegmentHandleWithAppendOpsQueueWithWritable(ctx context.Context, logId int64, logName string, segmentMeta *meta.SegmentMeta, metadata meta.MetadataProvider, clientPool client.LogStoreClientPool, cfg *config.Configuration, testAppendOpsQueue *list.List, writable bool) SegmentHandle {
	s := NewSegmentHandle(ctx, logId, logName, segmentMeta, metadata, clientPool, cfg, writable, nil).(*segmentHandleImpl)
	if s.appender == nil {
		s.appender = newSegmentAppender(clientPool, cfg, logId, segmentMeta.Metadata, s.appendCallbacks())
	}
	s.appender.appendOpsQueue = testAppendOpsQueue
	return s
}

var _ SegmentHandle = (*segmentHandleImpl)(nil)

type segmentHandleImpl struct {
	// Segment identity and storage namespace.
	bucketName string
	rootPath   string
	logId      int64
	logName    string
	segmentId  int64
	logNs      string

	// Shared dependencies and cached segment metadata.
	cfg              *config.Configuration
	metadata         meta.MetadataProvider
	ClientPool       client.LogStoreClientPool
	segmentMetaCache atomic.Pointer[meta.SegmentMeta]
	quorumInfo       *proto.QuorumInfo

	// Serializes lifecycle transitions and append publication against closing.
	sync.RWMutex
	fencedState    atomic.Bool // false requires checking the backend fence marker
	canWriteState  atomic.Bool
	rollingState   atomic.Bool  // rejects new appends while accepted writes finish
	finalLAC       atomic.Int64 // confirmed position for handles without a write appender
	expiredTrigger func(ctx context.Context, reason string)

	// The handle coordinates lifecycle; the appender owns per-entry write state.
	appender      *segmentAppender
	completionMgr *completionManager // nil for readonly segments

	// Fence and Complete share a pool. Each busy replica has one worker and a FIFO of following calls.
	quorumRPCMu         sync.Mutex
	quorumRPCPool       *conc.Pool[struct{}]
	pendingReplicaTasks map[string][]func(string)

	// Failed endpoints excluded from the next quorum; protected by unreachableMu.
	unreachableMu sync.Mutex
	unreachable   map[string]struct{}

	// One background syncer coalesces advisory LAC updates to the latest value.
	lacSyncLatest   atomic.Int64
	lacSyncNotify   chan struct{}
	lacSyncStop     chan struct{}
	lacSyncStopOnce sync.Once
	lacSyncStarted  atomic.Bool // false for readonly/test handles: fall back to per-call fan-out

	// Maintenance: prevent concurrent compaction and track idle time.
	doingCompact   atomic.Bool
	lastAccessTime atomic.Int64

	// Read routing: timed-out nodes are tried last; protected by slowReadMu.
	slowReadMu    sync.Mutex
	slowReadNodes map[string]struct{}

	// Direct object-storage reads for sealed segments; reader guarded by directReaderMu.
	objectStorageClient storageclient.ObjectStorage
	directReader        *objectstorage.MinioFileReaderAdv
	directReaderMu      sync.Mutex
}

func (s *segmentHandleImpl) GetLogName() string {
	return s.logName
}

func (s *segmentHandleImpl) GetId(ctx context.Context) int64 {
	return s.segmentId
}

func (s *segmentHandleImpl) AppendAsync(ctx context.Context, bytes []byte, callback func(segmentId int64, entryId int64, err error)) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "AppendAsync")
	defer sp.End()
	s.updateAccessTime()
	if s.fencedState.Load() {
		callback(s.segmentId, -1, werr.ErrSegmentFenced)
		return
	}
	if s.rollingState.Load() {
		callback(s.segmentId, -1, werr.ErrSegmentHandleSegmentRolling)
		return
	}
	if s.appender == nil || !s.canWriteState.Load() {
		callback(s.segmentId, -1, werr.ErrSegmentHandleSegmentClosed)
		return
	}

	reservation, err := s.appender.reserve(ctx, int64(len(bytes)))
	if err != nil {
		callback(s.segmentId, -1, err)
		return
	}
	s.Lock()
	if !s.canWriteState.Load() {
		err = werr.ErrSegmentHandleSegmentClosed
	} else if s.segmentMetaCache.Load().Metadata.State != proto.SegmentState_Active {
		err = werr.ErrSegmentHandleSegmentStateInvalid
	} else if s.fencedState.Load() {
		err = werr.ErrSegmentFenced
	} else if s.rollingState.Load() {
		err = werr.ErrSegmentHandleSegmentRolling
	}
	if err == nil {
		err = s.appender.append(ctx, bytes, callback, reservation)
	}
	s.Unlock()
	if err != nil {
		reservation.release()
		callback(s.segmentId, -1, err)
	}
}

func (s *segmentHandleImpl) appendCallbacks() segmentAppendCallbacks {
	return segmentAppendCallbacks{
		onReplicaFailure: s.handleReplicaFailure,
		onConfirmed:      func(lac int64) { s.syncLAC(context.Background(), lac) },
		onDrained:        s.handleAppendDrained,
	}
}

func (s *segmentHandleImpl) handleReplicaFailure(address string, err error) {
	if isReplicaUnreachable(err) && address != "" {
		s.markUnreachable(address)
	}
	s.Lock()
	defer s.Unlock()
	s.rollingState.Store(true)
	s.triggerCompletionIfDrainedUnsafe()
}

func (s *segmentHandleImpl) handleAppendDrained() {
	s.Lock()
	defer s.Unlock()
	s.triggerCompletionIfDrainedUnsafe()
}

func (s *segmentHandleImpl) triggerCompletionIfDrainedUnsafe() {
	if s.rollingState.Load() && s.completionMgr != nil && (s.appender == nil || s.appender.drained()) {
		s.completionMgr.TriggerCompletion()
	}
}

func (s *segmentHandleImpl) confirmedLAC() int64 {
	if s.appender != nil {
		return s.appender.lastAddConfirmed.Load()
	}
	return s.finalLAC.Load()
}

func (s *segmentHandleImpl) observeFinalLAC(lac int64) {
	if s.appender != nil {
		s.appender.observeFinalLAC(lac)
		return
	}
	for prev := s.finalLAC.Load(); lac > prev; prev = s.finalLAC.Load() {
		if s.finalLAC.CompareAndSwap(prev, lac) {
			return
		}
	}
}

func (s *segmentHandleImpl) committedBytes() int64 {
	if s.appender != nil {
		return s.appender.commitedSize.Load()
	}
	return s.segmentMetaCache.Load().Metadata.Size
}

// SendAppendSuccessCallbacks is a compatibility entry point for pre-completed ops.
func (s *segmentHandleImpl) SendAppendSuccessCallbacks(ctx context.Context, triggerEntryId int64) {
	s.updateAccessTime()
	if s.appender != nil {
		s.appender.completeReadyAppends()
	}
}

// isReplicaUnreachable reports whether an append failure says the replica
// itself cannot be reached, rather than that it refused the entry.
func isReplicaUnreachable(err error) bool {
	if err == nil {
		return false
	}
	if werr.IsTransportError(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// A connection torn down because another call to the same replica failed.
	return strings.Contains(err.Error(), "client connection is closing")
}

// markUnreachable records a replica this segment could not reach. It is kept
// for the segment's lifetime only: the next segment is selected without it, and
// the segment after that sees the membership afresh.
func (s *segmentHandleImpl) markUnreachable(endpoint string) {
	s.unreachableMu.Lock()
	defer s.unreachableMu.Unlock()
	if s.unreachable == nil {
		s.unreachable = make(map[string]struct{})
	}
	s.unreachable[endpoint] = struct{}{}
}

// UnreachableReplicas returns the endpoints of replicas this segment failed to
// reach, for the log handle to exclude when it selects the next segment's
// quorum.
func (s *segmentHandleImpl) UnreachableReplicas() []string {
	s.unreachableMu.Lock()
	defer s.unreachableMu.Unlock()
	out := make([]string, 0, len(s.unreachable))
	for endpoint := range s.unreachable {
		out = append(out, endpoint)
	}
	sort.Strings(out)
	return out
}

// HandleAppendRequestFailure accepts a final replica failure. Attempt retry
// policy belongs to replicaAppender and never submits work through this method.
func (s *segmentHandleImpl) HandleAppendRequestFailure(ctx context.Context, triggerEntryId int64, err error, serverIndex int, serverAddr string) {
	if s.appender != nil {
		s.appender.handleReplicaResult(replicaResult{entryID: triggerEntryId, replica: serverIndex, address: serverAddr, err: err})
	} else {
		s.handleReplicaFailure(serverAddr, err)
	}
}

func (s *segmentHandleImpl) ReadBatchAdv(ctx context.Context, from int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "ReadBatch")
	defer sp.End()
	s.updateAccessTime()

	// Use direct read from object storage for sealed segments when enabled
	if s.canDirectRead() {
		logIdStr := strconv.FormatInt(s.logId, 10)
		start := time.Now()
		result, err := s.directReadBatch(ctx, from, maxEntries, lastReadState)
		if err != nil {
			status := "error"
			if werr.ErrFileReaderEndOfFile.Is(err) {
				status = "eof"
				logger.Ctx(ctx).Debug("direct read batch reached EOF",
					zap.String("logName", s.logName), zap.Int64("logId", s.logId),
					zap.Int64("segId", s.segmentId), zap.Int64("from", from),
					zap.Error(err))
			} else if !werr.ErrFileReaderCorrupted.Is(err) {
				logger.Ctx(ctx).Warn("direct read batch failed",
					zap.String("logName", s.logName), zap.Int64("logId", s.logId),
					zap.Int64("segId", s.segmentId), zap.Int64("from", from),
					zap.Error(err))
			}
			metrics.WpClientDirectReadRequestsTotal.WithLabelValues(s.logNs, logIdStr, status).Inc()
			return nil, err
		}
		metrics.WpClientDirectReadRequestsTotal.WithLabelValues(s.logNs, logIdStr, "success").Inc()
		metrics.WpClientDirectReadLatency.WithLabelValues(s.logNs, logIdStr).Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Debug("direct read batch success",
			zap.String("logName", s.logName), zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segmentId), zap.Int64("from", from),
			zap.Int("count", len(result.Entries)))
		return result, nil
	}

	return s.quorumReadBatch(ctx, from, maxEntries, lastReadState)
}

// canDirectRead returns true if the segment can be read directly from object storage.
// This requires: objectStorageClient is available, direct read is enabled in config,
// and the segment is in the Sealed state.
func (s *segmentHandleImpl) canDirectRead() bool {
	if s.objectStorageClient == nil {
		return false
	}
	if !s.cfg.Woodpecker.Client.DirectRead.Enabled {
		return false
	}
	currentMeta := s.segmentMetaCache.Load()
	return currentMeta.Metadata.State == proto.SegmentState_Sealed
}

// getOrCreateDirectReader lazily creates and caches a MinioFileReaderAdv for direct reads.
func (s *segmentHandleImpl) getOrCreateDirectReader(ctx context.Context) (*objectstorage.MinioFileReaderAdv, error) {
	s.directReaderMu.Lock()
	defer s.directReaderMu.Unlock()

	if s.directReader != nil {
		return s.directReader, nil
	}

	maxBatchSize := s.cfg.Woodpecker.Client.DirectRead.MaxBatchSize.Int64()
	maxFetchThreads := s.cfg.Woodpecker.Client.DirectRead.MaxFetchThreads
	reader, err := objectstorage.NewMinioFileReaderAdv(
		ctx, s.bucketName, s.rootPath, s.logId, s.segmentId,
		s.objectStorageClient, maxBatchSize, maxFetchThreads,
	)
	if err != nil {
		return nil, err
	}
	s.directReader = reader
	return reader, nil
}

// directReadBatch reads a batch of entries directly from object storage.
func (s *segmentHandleImpl) directReadBatch(ctx context.Context, from int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error) {
	reader, err := s.getOrCreateDirectReader(ctx)
	if err != nil {
		return nil, err
	}

	opt := storage.ReaderOpt{
		StartEntryID:    from,
		MaxBatchEntries: maxEntries,
	}

	result, err := reader.ReadNextBatchAdv(ctx, opt, lastReadState)
	if werr.ErrFileReaderEndOfFile.Is(err) {
		if closeErr := s.closeDirectReader(ctx, reader); closeErr != nil {
			logger.Ctx(ctx).Warn("failed to close direct reader after EOF",
				zap.String("logName", s.logName), zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segmentId), zap.Error(closeErr))
		}
	}
	return result, err
}

type quorumReadCandidate struct {
	node          string
	originalIndex int
	azScope       string
}

// quorumPlacements maps each quorum endpoint to the replica metadata that says
// where it sits. Endpoints absent from the replica list — quorum metadata
// written before placement was recorded — are simply missing from the map.
func quorumPlacements(quorumInfo *proto.QuorumInfo) map[string]*proto.QuorumNode {
	replicas := quorumInfo.GetReplicas()
	placements := make(map[string]*proto.QuorumNode, len(replicas))
	for _, replica := range replicas {
		if replica != nil && replica.Endpoint != "" {
			placements[replica.Endpoint] = replica
		}
	}
	return placements
}

func scopeOfReplica(localRegion, localAZ string, replica *proto.QuorumNode) string {
	if replica == nil {
		return topology.ScopeUnknown
	}
	return topology.Scope(localRegion, localAZ, replica.Region, replica.Az)
}

// quorumNodeScopes returns, per quorum node index, how far that replica sits
// from this client, for the per-replica traffic metrics.
func quorumNodeScopes(quorumInfo *proto.QuorumInfo) []string {
	nodes := quorumInfo.GetNodes()
	placements := quorumPlacements(quorumInfo)
	localRegion := topology.GetCurrentRegion()
	localAZ := topology.GetCurrentAvailabilityZone()

	scopes := make([]string, len(nodes))
	for i, node := range nodes {
		scopes[i] = scopeOfReplica(localRegion, localAZ, placements[node])
	}
	return scopes
}

// activeSegmentNodes pairs each quorum endpoint with its availability zone for
// the active-segment membership gauge.
func activeSegmentNodes(quorumInfo *proto.QuorumInfo) []metrics.ActiveSegmentNode {
	nodes := quorumInfo.GetNodes()
	placements := quorumPlacements(quorumInfo)

	members := make([]metrics.ActiveSegmentNode, 0, len(nodes))
	for _, node := range nodes {
		member := metrics.ActiveSegmentNode{Node: node}
		if placement := placements[node]; placement != nil {
			member.AZ = placement.Az
		}
		members = append(members, member)
	}
	return members
}

// batchReadBytes is the payload size a quorum read actually moved.
func batchReadBytes(result *proto.BatchReadResult) int {
	total := 0
	for _, entry := range result.GetEntries() {
		total += len(entry.GetValues())
	}
	return total
}

func orderedQuorumReadCandidates(quorumInfo *proto.QuorumInfo, lastReadState *proto.LastReadState) []quorumReadCandidate {
	nodes := quorumInfo.GetNodes()
	if len(nodes) == 0 {
		return nil
	}

	startNodeIndex := 0
	if lastReadState != nil && lastReadState.Node != "" {
		for i, node := range nodes {
			if node == lastReadState.Node {
				startNodeIndex = i
				break
			}
		}
	}

	placements := quorumPlacements(quorumInfo)
	localRegion := topology.GetCurrentRegion()
	localAZ := topology.GetCurrentAvailabilityZone()

	ordered := make([]quorumReadCandidate, 0, len(nodes))
	for i := 0; i < len(nodes); i++ {
		nodeIndex := (startNodeIndex + i) % len(nodes)
		node := nodes[nodeIndex]
		ordered = append(ordered, quorumReadCandidate{
			node:          node,
			originalIndex: nodeIndex,
			azScope:       scopeOfReplica(localRegion, localAZ, placements[node]),
		})
	}

	// Prefer a replica in this client's own zone. A replica only counts as
	// local when both sides know their placement, so a client without
	// REGION / AVAILABILITY_ZONE keeps the original order.
	localCandidates := make([]quorumReadCandidate, 0, len(ordered))
	remainingCandidates := make([]quorumReadCandidate, 0, len(ordered))
	for _, candidate := range ordered {
		if candidate.azScope == topology.ScopeLocal {
			localCandidates = append(localCandidates, candidate)
			continue
		}
		remainingCandidates = append(remainingCandidates, candidate)
	}
	if len(localCandidates) == 0 {
		return ordered
	}
	return append(localCandidates, remainingCandidates...)
}

// Default bounds on one quorum read call; see config.SegmentReadConfig.
const (
	defaultActiveReadTimeout  = 3 * time.Second
	defaultSettledReadTimeout = 20 * time.Second
)

// readTimeouts returns the bounds for successive passes over the replicas.
//
// The short bound only applies in service mode, to an active segment: there
// the replicas serve it from a buffer or local disk, and there are other
// replicas to move to. In the embedded modes the one "replica" is this
// process's own logstore, which may read an active segment from object storage,
// and a short bound would only repeat the same read.
//
// The segment state is this handle's cached view and can lag: a segment it
// still believes active may already have been compacted and be served from
// object storage. So a pass that the short bound cut short is retried once
// with the long one.
func (s *segmentHandleImpl) readTimeouts() []time.Duration {
	active, settled := defaultActiveReadTimeout, defaultSettledReadTimeout
	if s.cfg != nil {
		if d := s.cfg.Woodpecker.Client.SegmentRead.ActiveTimeout.Duration.Duration(); d > 0 {
			active = d
		}
		if d := s.cfg.Woodpecker.Client.SegmentRead.SettledTimeout.Duration.Duration(); d > 0 {
			settled = d
		}
	}
	if s.cfg == nil || !s.cfg.Woodpecker.Storage.IsStorageService() {
		return []time.Duration{settled}
	}
	if meta := s.segmentMetaCache.Load(); meta != nil && meta.Metadata.GetState() == proto.SegmentState_Active {
		return []time.Duration{active, settled}
	}
	return []time.Duration{settled}
}

// quorumReadBatch reads a batch of entries from quorum nodes with intelligent node selection.
func (s *segmentHandleImpl) quorumReadBatch(ctx context.Context, from int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, error) {
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		return nil, err
	}

	candidates := s.slowReadNodesLast(orderedQuorumReadCandidates(quorumInfo, lastReadState))
	nodeCount := len(candidates)
	var lastError error
	for _, timeout := range s.readTimeouts() {
		result, retryLonger, passErr := s.quorumReadPass(ctx, candidates, notFoundQuorum(len(candidates), quorumInfo.GetAq()), timeout, from, maxEntries, lastReadState)
		if result != nil {
			return result, nil
		}
		lastError = passErr
		if !retryLonger || ctx.Err() != nil {
			break
		}
	}

	if !werr.ErrEntryNotFound.Is(lastError) && !werr.ErrFileReaderCorrupted.Is(lastError) {
		logger.Ctx(ctx).Warn("read batch failed on all quorum nodes",
			zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int("totalNodes", nodeCount), zap.Error(lastError))
	}

	if lastError != nil {
		return nil, lastError
	}
	return nil, werr.ErrFileReaderNoBlockFound.WithCauseErrMsg("all quorum nodes failed to read batch")
}

// notFoundQuorum is how many replicas must answer that they do not have an
// entry before that answer stands for the segment. An acked entry is on at
// least ackQuorum of the nodes replicas, so it can be missing from at most
// nodes-ackQuorum of them; one more "not here" rules it out.
func notFoundQuorum(nodes int, ackQuorum int32) int {
	if ackQuorum <= 0 || int(ackQuorum) > nodes {
		return nodes
	}
	return nodes - int(ackQuorum) + 1
}

// slowReadNodesLast moves the replicas a read timed out on to the end, keeping
// the order of the rest.
func (s *segmentHandleImpl) slowReadNodesLast(candidates []quorumReadCandidate) []quorumReadCandidate {
	s.slowReadMu.Lock()
	defer s.slowReadMu.Unlock()
	if len(s.slowReadNodes) == 0 {
		return candidates
	}
	ordered := make([]quorumReadCandidate, 0, len(candidates))
	var slow []quorumReadCandidate
	for _, c := range candidates {
		if _, ok := s.slowReadNodes[c.node]; ok {
			slow = append(slow, c)
			continue
		}
		ordered = append(ordered, c)
	}
	return append(ordered, slow...)
}

func (s *segmentHandleImpl) markReadNodeSlow(node string, slow bool) {
	s.slowReadMu.Lock()
	defer s.slowReadMu.Unlock()
	if !slow {
		delete(s.slowReadNodes, node)
		return
	}
	if s.slowReadNodes == nil {
		s.slowReadNodes = make(map[string]struct{})
	}
	s.slowReadNodes[node] = struct{}{}
}

// quorumReadPass tries each replica in order, bounding every call by timeout.
// It returns the first successful batch; otherwise, having asked every
// replica, whether the pass should be repeated with a longer bound, and the
// error that describes it.
//
// "Not found" describes the pass only once notFoundQuorum replicas said so.
// At the tail of an active segment that is the normal answer, and reporting an
// unreachable replica's error instead would turn "no new data yet" into a read
// failure. With fewer, a replica that did not answer in time may hold the
// entry (a restarted replica answers "not found" for entries it never
// received), so the pass is repeated with the longer bound, and if that one
// ends the same way it is reported as the timeout it is rather than as "not
// found", which the reader would take as "no data yet" and poll on silently.
func (s *segmentHandleImpl) quorumReadPass(ctx context.Context, candidates []quorumReadCandidate, notFoundNeeded int, timeout time.Duration, from int64, maxEntries int64, lastReadState *proto.LastReadState) (*proto.BatchReadResult, bool, error) {
	var lastError, notFoundErr, timeoutErr error
	notFoundCount, timedOutCount := 0, 0

	logIdStr := strconv.FormatInt(s.logId, 10)
	preferredScope := topology.ScopeUnknown
	if len(candidates) > 0 {
		preferredScope = candidates[0].azScope
	}

	for i, candidate := range candidates {
		node := candidate.node
		cli, err := s.ClientPool.GetLogStoreClient(ctx, node)
		if err != nil {
			logger.Ctx(ctx).Warn("failed to get client for node, trying next",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segmentId),
				zap.String("node", node),
				zap.Error(err))
			metrics.WpClientQuorumReadTotal.WithLabelValues(s.logNs, logIdStr, candidate.azScope, "error").Inc()
			lastError = err
			continue
		}

		var nodeLastReadState *proto.LastReadState
		if lastReadState != nil && lastReadState.Node == node {
			nodeLastReadState = lastReadState
		}

		callCtx, cancel := context.WithTimeout(ctx, timeout)
		batchResult, err := cli.ReadEntriesBatchAdv(callCtx, s.bucketName, s.rootPath, s.logId, s.segmentId, from, maxEntries, nodeLastReadState)
		timedOut := err != nil && ctx.Err() == nil && errors.Is(callCtx.Err(), context.DeadlineExceeded)
		cancel()
		if timedOut {
			// The replica did not answer within the bound. Its connection is left
			// alone: it is shared with this process's writers, and a replica that is
			// merely slow must not cost them their streams. A transport error still
			// evicts it; here the replica is only asked last from now on.
			logger.Ctx(ctx).Warn("read batch timed out on node, trying next",
				zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId),
				zap.String("node", node), zap.Duration("timeout", timeout), zap.Error(err))
			s.markReadNodeSlow(node, true)
			metrics.WpClientQuorumReadTotal.WithLabelValues(s.logNs, logIdStr, candidate.azScope, "error").Inc()
			timedOutCount++
			timeoutErr = werr.ErrTimeoutError.WithCauseErrMsg(fmt.Sprintf("read batch from %s timed out after %v: %v", node, timeout, err))
			continue
		}
		if err != nil {
			if !werr.ErrEntryNotFound.Is(err) && !werr.ErrFileReaderCorrupted.Is(err) {
				logger.Ctx(ctx).Warn("read batch failed on node",
					zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.String("node", node), zap.Error(err))
			}
			if werr.ErrEntryNotFound.Is(err) {
				// Not an early answer: a replica only serves entries up to its own
				// LAC, so one that holds the entry but has not learned it is
				// committed yet also answers "not found". Keep asking the rest.
				notFoundErr = err
				notFoundCount++
				continue
			}
			lastError = err
			if werr.ErrFileReaderEndOfFile.Is(err) {
				break
			}
			if !werr.ErrEntryNotFound.Is(err) {
				metrics.WpClientQuorumReadTotal.WithLabelValues(s.logNs, logIdStr, candidate.azScope, "error").Inc()
			}
			continue
		}

		s.markReadNodeSlow(node, false)
		if batchResult.LastReadState != nil {
			batchResult.LastReadState.Node = node
		}

		metrics.WpClientQuorumReadTotal.WithLabelValues(s.logNs, logIdStr, candidate.azScope, "success").Inc()
		metrics.WpClientQuorumReadBytesTotal.WithLabelValues(s.logNs, logIdStr, candidate.azScope).
			Add(float64(batchReadBytes(batchResult)))
		if candidate.azScope != preferredScope {
			metrics.WpClientReadFailoverTotal.WithLabelValues(s.logNs, logIdStr, preferredScope, candidate.azScope).Inc()
		}

		logger.Ctx(ctx).Debug("finish read batch successfully",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segmentId),
			zap.Int64("from", from),
			zap.Int64("maxEntries", maxEntries),
			zap.String("successfulNode", node),
			zap.Int("attempt", i+1),
			zap.Int("count", len(batchResult.Entries)))
		return batchResult, false, nil
	}
	switch {
	case werr.ErrFileReaderEndOfFile.Is(lastError):
		return nil, false, lastError
	case notFoundErr != nil && notFoundCount >= notFoundNeeded:
		return nil, false, notFoundErr
	case timedOutCount > 0:
		return nil, true, timeoutErr
	case lastError != nil:
		return nil, false, lastError
	default:
		// Only "not found", from too few replicas to stand for the segment,
		// and no other answer at all.
		return nil, false, notFoundErr
	}
}

// GetLastAddConfirmed call by reader
func (s *segmentHandleImpl) GetLastAddConfirmed(ctx context.Context) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "GetLastAddConfirmed")
	defer sp.End()
	s.updateAccessTime()
	currentSegmentMeta := s.segmentMetaCache.Load()
	// should get from meta if seg completed, otherwise get from data
	if currentSegmentMeta.Metadata.State != proto.SegmentState_Active {
		return s.confirmedLAC(), nil
	}

	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		return -1, err
	}

	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)

	// Cycle through all quorum nodes for failover
	nodeCount := len(quorumInfo.Nodes)
	var lastError error
	for i := 0; i < nodeCount; i++ {
		node := quorumInfo.Nodes[i]
		cli, clientErr := s.ClientPool.GetLogStoreClient(ctx, node)
		if clientErr != nil {
			logger.Ctx(ctx).Warn("failed to get client for node when getting LAC, trying next",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segmentId),
				zap.String("node", node),
				zap.Error(clientErr))
			lastError = clientErr
			continue
		}

		lac, lacErr := cli.GetLastAddConfirmed(ctx, s.bucketName, s.rootPath, s.logId, currentSegmentMeta.Metadata.SegNo)
		if lacErr != nil {
			logger.Ctx(ctx).Warn("get LAC failed on node, trying next",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segId", s.segmentId),
				zap.String("node", node),
				zap.Error(lacErr))
			lastError = lacErr
			continue
		}

		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "get_lac", "success").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "get_lac", "success").Observe(float64(time.Since(start).Milliseconds()))
		return lac, nil
	}

	// All nodes failed
	logger.Ctx(ctx).Warn("get LAC failed on all quorum nodes",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segId", s.segmentId),
		zap.Int("totalNodes", nodeCount),
		zap.Error(lastError))
	metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "get_lac", "error").Inc()
	metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "get_lac", "error").Observe(float64(time.Since(start).Milliseconds()))
	return -1, lastError
}

// Deprecated
func (s *segmentHandleImpl) GetLastAddPushed(ctx context.Context) (int64, error) {
	if s.appender != nil {
		return s.appender.lastPushed.Load(), nil
	}
	return s.segmentMetaCache.Load().Metadata.LastEntryId, nil
}

func (s *segmentHandleImpl) GetMetadata(ctx context.Context) *meta.SegmentMeta {
	s.RLock()
	defer s.RUnlock()
	return s.segmentMetaCache.Load()
}

func (s *segmentHandleImpl) RefreshAndGetMetadata(ctx context.Context) error {
	s.Lock()
	defer s.Unlock()
	return s.refreshAndGetMetadataUnsafe(ctx)
}

func (s *segmentHandleImpl) refreshAndGetMetadataUnsafe(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "RefreshAndGetMetadata")
	defer sp.End()
	s.updateAccessTime()
	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)
	newMeta, err := s.metadata.GetSegmentMetadata(ctx, s.logName, s.segmentId)
	if err != nil {
		logger.Ctx(ctx).Warn("refresh segment meta failed",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segId", s.segmentId),
			zap.Error(err))
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "refresh_meta", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "refresh_meta", "error").Observe(float64(time.Since(start).Milliseconds()))
		return err
	}
	s.segmentMetaCache.Store(newMeta)
	metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "refresh_meta", "success").Inc()
	metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "refresh_meta", "success").Observe(float64(time.Since(start).Milliseconds()))
	return nil
}

func (s *segmentHandleImpl) GetQuorumInfo(ctx context.Context) (*proto.QuorumInfo, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "GetQuorumInfo")
	defer sp.End()
	s.updateAccessTime()
	if s.quorumInfo != nil {
		return s.quorumInfo, nil
	}
	quorumId := s.segmentMetaCache.Load().Metadata.GetQuorumId()
	if quorumId <= 0 {
		s.quorumInfo = &proto.QuorumInfo{
			Id: 0,
			Es: 1,
			Wq: 1,
			Aq: 1,
			Nodes: []string{
				"127.0.0.1",
			},
		}
		return s.quorumInfo, nil
	}
	return s.metadata.GetQuorumInfo(ctx, quorumId)
}

func (s *segmentHandleImpl) IsWritable(ctx context.Context) (bool, error) {
	return s.canWriteState.Load(), nil
}

func (s *segmentHandleImpl) ForceCompleteAndClose(ctx context.Context) error {
	if !s.canWriteState.Load() {
		return nil
	}
	if s.completionMgr == nil {
		return nil
	}
	s.completionMgr.TriggerCompletion()
	return s.completionMgr.WaitForCompletion()
}

func (s *segmentHandleImpl) closeDirectReader(ctx context.Context, expectedReader *objectstorage.MinioFileReaderAdv) error {
	s.directReaderMu.Lock()
	reader := s.directReader
	if reader == nil || reader != expectedReader {
		s.directReaderMu.Unlock()
		return nil
	}
	s.directReader = nil
	s.directReaderMu.Unlock()

	return reader.Close(ctx)
}

func (s *segmentHandleImpl) doCloseWritingAndUpdateMetaIfNecessaryUnsafe(ctx context.Context, lastFlushedEntryId int64) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "Close")
	defer sp.End()
	s.updateAccessTime()
	if !s.stopWritingUnsafe(ctx, lastFlushedEntryId) {
		return nil
	}

	// update metadata as completed
	currentSegmentMeta := s.segmentMetaCache.Load()
	if currentSegmentMeta.Metadata.State != proto.SegmentState_Active {
		// not active writable segmentHandle, just return
		return nil
	}

	// A pinned -1 is a completed empty segment. Without a decision, leave
	// the unknown boundary for the auditor as before.
	if lastFlushedEntryId == -1 && currentSegmentMeta.Metadata.CompletionTargetLac == nil {
		return nil
	}

	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)
	newSegmentMetadata := currentSegmentMeta.Metadata.CloneVT()
	newSegmentMetadata.State = proto.SegmentState_Completed
	newSegmentMetadata.CompletionTargetLac = nil
	newSegmentMetadata.Size = s.committedBytes() // Update with approximate segment file size, only use for metrics
	newSegmentMetadata.LastEntryId = lastFlushedEntryId
	newSegmentMetadata.CompletionTime = time.Now().UnixMilli()
	newSegMeta := &meta.SegmentMeta{
		Metadata: newSegmentMetadata,
		Revision: currentSegmentMeta.Revision,
	}
	err := s.metadata.UpdateSegmentMetadata(ctx, s.logName, s.logId, newSegMeta, currentSegmentMeta.Metadata.State)
	if err != nil && werr.ErrMetadataRevisionInvalid.Is(err) {
		// metadata revision is invalid or outdated, some one updated it, trigger fence this segmentHandle to let client reopen new writer
		// new append will fail with ErrSegmentFenced, and application client should reopen new logWriter instead.
		s.NotifyWriterInvalidation(ctx, fmt.Sprintf("segment:%d meta update revision invalid", s.segmentId))
		logger.Ctx(ctx).Warn("segment close failed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int64("lastFlushedEntryId", lastFlushedEntryId), zap.Int64("lastAddConfirmed", s.confirmedLAC()), zap.Int64("completionTime", newSegmentMetadata.CompletionTime), zap.Error(err))
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "close", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "close", "error").Observe(float64(time.Since(start).Milliseconds()))
		return err
	}

	if err != nil {
		logger.Ctx(ctx).Warn("segment close failed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int64("lastFlushedEntryId", lastFlushedEntryId), zap.Int64("lastAddConfirmed", s.confirmedLAC()), zap.Int64("completionTime", newSegmentMetadata.CompletionTime), zap.Error(err))
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "close", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "close", "error").Observe(float64(time.Since(start).Milliseconds()))
	} else {
		logger.Ctx(ctx).Info("segment closed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int64("lastFlushedEntryId", lastFlushedEntryId), zap.Int64("lastAddConfirmed", s.confirmedLAC()), zap.Int64("completionTime", newSegmentMetadata.CompletionTime))
		s.segmentMetaCache.Store(newSegMeta)
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "close", "success").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "close", "success").Observe(float64(time.Since(start).Milliseconds()))
	}
	return err
}

// doCloseWritingWithoutMetaUnsafe stops the local writable handle after completion
// fails, but deliberately leaves coordinator metadata Active. Publishing Completed is
// only valid after Aq replicas have finalized at the fixed target LAC.
func (s *segmentHandleImpl) doCloseWritingWithoutMetaUnsafe(ctx context.Context, lastFlushedEntryId int64) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "CloseWithoutMeta")
	defer sp.End()
	s.updateAccessTime()
	s.stopWritingUnsafe(ctx, lastFlushedEntryId)
}

// stopWritingUnsafe performs the local, metadata-independent half of closing a
// writable segment. The caller must hold s.Lock().
func (s *segmentHandleImpl) stopWritingUnsafe(ctx context.Context, lastFlushedEntryId int64) bool {
	if !s.canWriteState.CompareAndSwap(true, false) {
		return false
	}
	// Segment is leaving the writable state -- drop its active-segment node series
	// so the metric only ever reflects the current active segment of each log.
	metrics.ClearActiveSegmentNodes(
		s.logNs,
		strconv.FormatInt(s.logId, 10),
		strconv.FormatInt(s.segmentId, 10),
	)

	// Resolve pending writes against the final durable prefix and stop I/O.
	if s.appender != nil {
		s.appender.closePending(lastFlushedEntryId, werr.ErrSegmentHandleSegmentClosed)
	}

	// stop the background LAC syncer (idempotent)
	s.lacSyncStopOnce.Do(func() { close(s.lacSyncStop) })
	return true
}

// GetSize returns the size of the segment
func (s *segmentHandleImpl) GetSize(ctx context.Context) int64 {
	if s.appender != nil {
		return s.appender.submittedSize.Load() + s.appender.commitedSize.Load()
	}
	return s.committedBytes()
}

// GetBlocksCount returns the number of blocks in the segment
// If an error occurs, return 0 to indicate that blocks count should not be used as a basis for rolling
// TODO If in the future it is in remote mode, frequent access is not necessary, only once every 5-10 seconds is ok
func (s *segmentHandleImpl) GetBlocksCount(ctx context.Context) int64 {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "GetLastAddConfirmed")
	defer sp.End()
	s.updateAccessTime()
	currentSegmentMeta := s.segmentMetaCache.Load()
	// should get from meta if seg completed, other wise get from data
	if currentSegmentMeta.Metadata.State != proto.SegmentState_Active {
		// quick return, this method is only used during the data writing process of active segments, otherwise the call is meaningless
		return 0
	}

	// write data to quorum
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get quorum info during get blocks count, return 0",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return 0
	}

	if len(quorumInfo.Nodes) > 1 {
		// In service mode, writes go to local disk and are not limited by block count,
		// rolling is only controlled by size and time constraints
		return 0
	}

	if len(quorumInfo.Nodes) != 1 || quorumInfo.Wq != 1 || quorumInfo.Aq != 1 || quorumInfo.Es != 1 {
		logger.Ctx(ctx).Warn("Unsupported quorum configuration during get blocks count, return 0",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("quorumId", quorumInfo.Id),
			zap.Int("nodeCount", len(quorumInfo.Nodes)))
		return 0
	}

	cli, err := s.ClientPool.GetLogStoreClient(ctx, quorumInfo.Nodes[0])
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get blocks count",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return 0
	}

	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)
	currentBlockCounts, err := cli.GetBlockCount(ctx, s.bucketName, s.rootPath, s.logId, currentSegmentMeta.Metadata.SegNo)
	if err != nil {
		logger.Ctx(ctx).Info("Failed to get blocks count",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return 0
	}
	metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "get_blocks_count", "success").Inc()
	metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "get_blocks_count", "success").Observe(float64(time.Since(start).Milliseconds()))
	return currentBlockCounts
}

// Complete segment
// Deprecated
func (s *segmentHandleImpl) Complete(ctx context.Context) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "Complete")
	defer sp.End()
	return s.doComplete(ctx)
}

// doComplete runs Phase 1 of segment completion (fence + complete quorum RPCs)
// without holding the segment lock. These are idempotent network calls.
func (s *segmentHandleImpl) doComplete(ctx context.Context) (int64, error) {
	quorumInfo, lastAddConfirmed, err := s.prepareComplete(ctx)
	if err != nil {
		return -1, err
	}
	return lastAddConfirmed, s.completePrepared(ctx, quorumInfo, lastAddConfirmed)
}

// prepareComplete fixes the target once for all Complete RPC retries.
func (s *segmentHandleImpl) prepareComplete(ctx context.Context) (*proto.QuorumInfo, int64, error) {
	// Get quorum information for complete operation
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get quorum info during doComplete",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return nil, -1, err
	}

	lastAddConfirmed, fencedErr := s.fenceForCompletion(ctx, quorumInfo, waitForAllReplicas)
	if fencedErr != nil {
		logger.Ctx(ctx).Warn("Failed to establish segment completion target",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(fencedErr))
		return nil, -1, fencedErr
	}
	return quorumInfo, lastAddConfirmed, nil
}

// A new Fence is required even on recovery to fence restarted replicas. Its
// replies can change, but a service replica may already have an immutable
// footer from an earlier Complete. Agree on one target before sending any RPC
// that can write a footer, without publishing it as a confirmed entry.
func (s *segmentHandleImpl) fenceForCompletion(ctx context.Context, quorum *proto.QuorumInfo, wait quorumWaitPolicy) (int64, error) {
	fence, err := s.fenceSegmentQuorum(ctx, quorum, wait)
	if err != nil {
		return -1, err
	}
	if !s.cfg.Woodpecker.Storage.IsStorageService() {
		return s.preserveKnownCompletionLAC(ctx, fence.lac), nil
	}

	current := s.segmentMetaCache.Load()
	// Revision zero would match a missing etcd key and recreate the segment.
	if current.Metadata.State != proto.SegmentState_Active || current.Revision <= 0 {
		return -1, werr.ErrMetadataRevisionInvalid
	}
	if current.Metadata.CompletionTargetLac == nil {
		current, err = s.resolveCompletionTarget(ctx, current, fence, int(quorum.Aq))
		if err != nil {
			return -1, err
		}
	}
	target := *current.Metadata.CompletionTargetLac
	if confirmed := s.confirmedLAC(); target < -1 || target < confirmed {
		return -1, werr.ErrInvalidLACAlignment.WithCauseErrMsg(
			fmt.Sprintf("segment %d completion target %d conflicts with confirmed LAC %d", s.segmentId, target, confirmed))
	}
	if target != fence.lac {
		logger.Ctx(ctx).Info("Using persisted completion target after Fence",
			zap.Int64("logId", s.logId), zap.Int64("segmentId", s.segmentId),
			zap.Int64("fenceLAC", fence.lac), zap.Int64("targetLAC", target))
	}
	return target, nil
}

func (s *segmentHandleImpl) resolveCompletionTarget(ctx context.Context, current *meta.SegmentMeta, fence fenceQuorumResult, aq int) (*meta.SegmentMeta, error) {
	candidate := s.preserveKnownCompletionLAC(ctx, fence.lac)
	if fence.footersMatch(candidate) {
		return s.pinCompletionTarget(ctx, current, candidate)
	}

	// Another opener may have pinned a target after this handle was cached.
	// Check for that decision before interpreting a conflict as a legacy footer.
	latest, err := s.readCompletionTarget(ctx, current)
	if err != nil || latest.Metadata.CompletionTargetLac != nil {
		return latest, err
	}

	// A short replica can record a higher decision, but its footer cannot prove
	// physical coverage or justify discarding a potentially acknowledged entry.
	footer := fence.finalizedLACs[0]
	if !fence.footersMatch(footer) {
		return nil, werr.ErrFileWriterFenceFailed.WithCauseErrMsg(
			fmt.Sprintf("log %d segment %d has conflicting finalized LACs %v, operator verification required", s.logId, s.segmentId, fence.finalizedLACs),
		)
	}
	if footer < candidate {
		return nil, werr.ErrFileWriterFenceFailed.WithCauseErrMsg(
			fmt.Sprintf("log %d segment %d finalized LAC %d is below safe completion target %d, verify replica coverage before retrying", s.logId, s.segmentId, footer, candidate),
		)
	}
	if fence.maxLastEntryID < footer {
		return nil, werr.ErrSegmentNoQualifiedReplica.WithCauseErrMsg(
			fmt.Sprintf("log %d segment %d highest physical tail %d is below finalized LAC %d, restore a covering replica", s.logId, s.segmentId, fence.maxLastEntryID, footer),
		)
	}
	if fence.successCount < aq {
		return nil, werr.ErrAppendOpQuorumFailed
	}
	return s.pinCompletionTarget(ctx, latest, footer)
}

// Only a new pin on the same Active segment may supersede this snapshot.
// FenceAndComplete already holds the segment lock, while background completion
// runs without it. Use the cache CAS for both paths.
func (s *segmentHandleImpl) readCompletionTarget(ctx context.Context, current *meta.SegmentMeta) (*meta.SegmentMeta, error) {
	winner, err := s.metadata.GetSegmentMetadata(ctx, s.logName, s.segmentId)
	if err != nil {
		return nil, err
	}
	if winner.Revision == current.Revision {
		return current, nil
	}
	if winner.Revision < current.Revision || winner.Metadata.CompletionTargetLac == nil {
		return nil, werr.ErrMetadataRevisionInvalid
	}
	expected := current.Metadata.CloneVT()
	expected.CompletionTargetLac = winner.Metadata.CompletionTargetLac
	if !expected.EqualVT(winner.Metadata) || !s.segmentMetaCache.CompareAndSwap(current, winner) {
		return nil, werr.ErrMetadataRevisionInvalid
	}
	return winner, nil
}

func (s *segmentHandleImpl) pinCompletionTarget(ctx context.Context, current *meta.SegmentMeta, target int64) (*meta.SegmentMeta, error) {
	next := &meta.SegmentMeta{Metadata: current.Metadata.CloneVT(), Revision: current.Revision}
	next.Metadata.CompletionTargetLac = &target
	if err := s.metadata.UpdateSegmentMetadata(ctx, s.logName, s.logId, next, proto.SegmentState_Active); err != nil {
		if !werr.ErrMetadataRevisionInvalid.Is(err) {
			return nil, err
		}
		// Another handle won the CAS, or our previous write lost its reply.
		winner, readErr := s.readCompletionTarget(ctx, current)
		if readErr != nil {
			return nil, readErr
		}
		if winner.Metadata.CompletionTargetLac == nil {
			return nil, err
		}
		return winner, nil
	}
	if !s.segmentMetaCache.CompareAndSwap(current, next) {
		return nil, werr.ErrMetadataRevisionInvalid
	}
	return next, nil
}

func (s *segmentHandleImpl) preserveKnownCompletionLAC(ctx context.Context, fenceLAC int64) int64 {
	knownConfirmed := s.confirmedLAC()
	if knownConfirmed <= fenceLAC {
		return fenceLAC
	}
	logger.Ctx(ctx).Warn("Fence result is behind the locally confirmed LAC; preserving the confirmed completion target",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("fenceLAC", fenceLAC),
		zap.Int64("knownConfirmedLAC", knownConfirmed))
	return knownConfirmed
}

func (s *segmentHandleImpl) completePrepared(ctx context.Context, quorumInfo *proto.QuorumInfo, lastAddConfirmed int64) error {
	logger.Ctx(ctx).Info("Starting quorum complete segment operation",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("quorumId", quorumInfo.Id),
		zap.Int("nodeCount", len(quorumInfo.Nodes)),
		zap.Int32("ackQuorum", quorumInfo.Aq),
		zap.Int64("targetLAC", lastAddConfirmed))

	// Send CompleteSegment requests to all quorum nodes in parallel
	return s.completeSegmentQuorum(ctx, quorumInfo, lastAddConfirmed, waitForAllReplicas)
}

// A short replica can durably record the boundary. Publication requires
// an ack quorum of such finalizations and at least one successful reply
// whose local tail reaches the target, even when all RPCs have returned.
func (s *segmentHandleImpl) completeSegmentQuorum(ctx context.Context, quorumInfo *proto.QuorumInfo, lac int64, wait quorumWaitPolicy) (retErr error) {
	nodeCount := len(quorumInfo.Nodes)
	ackQuorum := int(quorumInfo.Aq)
	received := 0
	if wait == returnOnSafeQuorum {
		started := time.Now()
		defer func() { observeOpenWriterQuorum("complete", started, received, nodeCount, retErr) }()
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	canReturnEarly := wait.canReturnEarly(quorumInfo)
	results, release := s.submitQuorumRPCs(ctx, quorumInfo, wait, "complete", &lac,
		func(ctx context.Context, node string) (int64, *int64, error) {
			tail, err := s.completeSegmentOnNode(ctx, node, lac)
			return tail, nil, err
		})
	defer release()

	// Collect results from nodes
	var finalizedResults []int64
	var qualifiedResults []int64
	canPublish := func() bool {
		return len(finalizedResults) >= ackQuorum && len(qualifiedResults) > 0
	}
	var lastError error

collect:
	for range nodeCount {
		select {
		case result := <-results:
			received++
			if err := ctx.Err(); err != nil {
				return err
			}
			if result.err != nil {
				lastError = result.err
			} else {
				finalizedResults = append(finalizedResults, result.lastEntryId)
				if result.lastEntryId >= lac {
					qualifiedResults = append(qualifiedResults, result.lastEntryId)
				}
			}
			// A pending RPC may still be finalizing the only replica that can compact at lac.
			// Early return assumes len(Nodes) == Wq == Es and Aq == Wq/2+1.
			// For lac == -1, any finalized quorum includes a replica that reported an empty tail to Fence.
			if canReturnEarly && canPublish() {
				break collect
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if !canPublish() {
		failure := werr.ErrAppendOpQuorumFailed
		if len(finalizedResults) >= ackQuorum {
			failure = werr.ErrSegmentNoQualifiedReplica
		}
		logger.Ctx(ctx).Warn("Cannot publish completed segment",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("targetLAC", lac),
			zap.Int("finalizedCount", len(finalizedResults)),
			zap.Int("qualifiedCount", len(qualifiedResults)),
			zap.Int("requiredAckQuorum", ackQuorum),
			zap.Error(failure))
		return failure.WithCauseErr(fmt.Errorf("logId=%d segmentId=%d targetLAC=%d finalized=%d qualified=%d required=%d lastError=%v",
			s.logId, s.segmentId, lac, len(finalizedResults), len(qualifiedResults), ackQuorum, lastError))
	}

	if len(qualifiedResults) < ackQuorum {
		logger.Ctx(ctx).Warn("Collected completion replies contain fewer covering replicas than the ack quorum",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("targetLAC", lac),
			zap.Int("finalizedCount", len(finalizedResults)),
			zap.Int("qualifiedCount", len(qualifiedResults)),
			zap.Int("ackQuorum", ackQuorum))
	}

	logger.Ctx(ctx).Info("Quorum complete responses collected",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("lac", lac),
		zap.Int("receivedCount", received),
		zap.Int("nodeCount", nodeCount),
		zap.Int("finalizedCount", len(finalizedResults)),
		zap.Int("qualifiedCount", len(qualifiedResults)),
		zap.Int("ackQuorum", ackQuorum),
		zap.Int64s("receivedFinalizedResults", finalizedResults),
		zap.Int64s("qualifiedResults", qualifiedResults))
	s.observeFinalLAC(lac)
	return nil
}

func (s *segmentHandleImpl) syncLAC(ctx context.Context, lac int64) {
	if !s.lacSyncStarted.Load() {
		// Readonly/test handle with no background syncer: preserve the legacy
		// per-call fan-out so behavior is unchanged for those paths.
		go s.syncLACToQuorumAsync(ctx, lac)
		return
	}
	// Coalesce: record the highest LAC (monotonic) and wake the single background
	// syncer, instead of spawning a fresh fan-out goroutine per ack round. A
	// full notify channel means a push is already pending/in-flight and will pick
	// up this newer value, so dropping the extra wake is safe.
	for {
		cur := s.lacSyncLatest.Load()
		if lac <= cur {
			break
		}
		if s.lacSyncLatest.CompareAndSwap(cur, lac) {
			break
		}
	}
	select {
	case s.lacSyncNotify <- struct{}{}:
	default:
	}
}

// lacSyncLoop is the single background LAC syncer for a writable segment. It
// runs one syncLACToQuorumAsync at a time for the latest LAC; while a push is
// in flight, newer LAC values coalesce into lacSyncLatest and trigger exactly
// one follow-up push. Exits when lacSyncStop is closed (segment close).
func (s *segmentHandleImpl) lacSyncLoop() {
	var lastPushed int64 = -1
	for {
		select {
		case <-s.lacSyncStop:
			// No final push needed: the authoritative final LAC is recorded via
			// segment completion (CompleteSegment); this advisory path is best-effort.
			return
		case <-s.lacSyncNotify:
			lac := s.lacSyncLatest.Load()
			if lac <= lastPushed {
				continue
			}
			lastPushed = lac
			s.syncLACToQuorumAsync(context.Background(), lac)
		}
	}
}

// lacSyncTimeout bounds a single LAC-sync fan-out so a hung node (connected but
// unresponsive) can't wedge the single background LAC syncer forever. Package var
// so tests can shrink it. TODO make configurable (like the 30s waits in the
// append path).
var lacSyncTimeout = 30 * time.Second

// syncLACToQuorumAsync asynchronously syncs LAC to all quorum nodes
func (s *segmentHandleImpl) syncLACToQuorumAsync(ctx context.Context, lac int64) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "syncLACToQuorumAsync")
	defer sp.End()

	// Bound the fan-out: the caller (lacSyncLoop) passes a deadline-less context,
	// so without this a node that is connected but unresponsive would block the
	// collection loop forever and stall LAC for the whole segment. On timeout the
	// collection loop's ctx.Done() case unblocks and cancel() releases any
	// still-in-flight per-node RPCs (their results land in the buffered channel).
	ctx, cancel := context.WithTimeout(ctx, lacSyncTimeout)
	defer cancel()

	// Get quorum info
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get quorum info for LAC sync",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("lac", lac),
			zap.Error(err))
		return
	}

	// Create result channel to collect sync results
	resultChan := make(chan nodeLACSyncResult, len(quorumInfo.Nodes))

	// Send LAC sync requests to all quorum nodes in parallel
	for _, node := range quorumInfo.Nodes {
		go s.syncLACToNode(ctx, node, lac, resultChan)
	}

	// Collect results (fire-and-forget style, just log results)
	successCount := 0
	totalNodes := len(quorumInfo.Nodes)

	for i := 0; i < totalNodes; i++ {
		select {
		case result := <-resultChan:
			if result.err != nil {
				logger.Ctx(ctx).Warn("Failed to sync LAC to node",
					zap.String("logName", s.logName),
					zap.Int64("logId", s.logId),
					zap.Int64("segmentId", s.segmentId),
					zap.String("node", result.node),
					zap.Int64("lac", lac),
					zap.Error(result.err))
			} else {
				successCount++
				logger.Ctx(ctx).Debug("Successfully synced LAC to node",
					zap.String("logName", s.logName),
					zap.Int64("logId", s.logId),
					zap.Int64("segmentId", s.segmentId),
					zap.String("node", result.node),
					zap.Int64("lac", lac))
			}
		case <-ctx.Done():
			logger.Ctx(ctx).Warn("LAC sync context cancelled",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segmentId", s.segmentId),
				zap.Int64("lac", lac),
				zap.Error(ctx.Err()))
			return
		}
	}

	logger.Ctx(ctx).Debug("LAC sync to quorum completed",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("lac", lac),
		zap.Int("successCount", successCount),
		zap.Int("totalNodes", totalNodes))
}

// nodeLACSyncResult represents the result of LAC sync operation on a single node
type nodeLACSyncResult struct {
	node string
	err  error
}

// syncLACToNode sends UpdateLastAddConfirmed request to a single node
func (s *segmentHandleImpl) syncLACToNode(ctx context.Context, node string, lac int64, resultChan chan<- nodeLACSyncResult) {
	cli, err := s.ClientPool.GetLogStoreClient(ctx, node)
	if err != nil {
		resultChan <- nodeLACSyncResult{
			node: node,
			err:  err,
		}
		return
	}

	err = cli.UpdateLastAddConfirmed(ctx, s.bucketName, s.rootPath, s.logId, s.segmentId, lac)
	resultChan <- nodeLACSyncResult{
		node: node,
		err:  err,
	}
}

// completeSegmentOnNode sends CompleteSegment request to a single node
func (s *segmentHandleImpl) completeSegmentOnNode(ctx context.Context, node string, lac int64) (int64, error) {
	cli, err := s.ClientPool.GetLogStoreClient(ctx, node)
	if err != nil {
		return -1, err
	}
	return cli.CompleteSegment(ctx, s.bucketName, s.rootPath, s.logId, s.segmentId, lac)
}

// resolveFenceLAC picks the completion target from the fence responses: the highest entry ID that
// cannot be shown to be below the acknowledged boundary. Sorted ascending, that is the element at
// index writeQuorum-ackQuorum -- skipping the replies that may legitimately be missing an
// acknowledged entry.
//
// The boundary is a fact about the replicas, not about the replies. An entry is acknowledged once
// at least ackQuorum replicas hold it, so at most writeQuorum-ackQuorum of them can be without it.
// A replica that did not answer is unknown, not empty, so the count of possibly-missing replies is
// that same tolerance whatever the reply count -- which is why the index does not depend on it.
//
// Every element is a successful fence response -- failed nodes take the result.err branch and never
// reach here -- so a -1 is an honest "I hold nothing" and must be counted like any other value.
//
// Fewer replies than the tolerance leaves nothing to conclude: even the highest reply could be the
// one stale replica. That is a failure to prove rather than a reason to pick a smaller element.
func (s *segmentHandleImpl) resolveFenceLAC(results []int64, writeQuorum, ackQuorum int) (int64, error) {
	// The tolerance is the same one the append path spends before giving up, at Wq-Aq+1 failures.
	//
	// This used to index by len(results)-ackQuorum, which equals it only when every replica
	// replied; one missing reply shifted it down a position and published a boundary below
	// acknowledged data. With tails [0,0,-1] and Aq=2, a failed fence reply from the second
	// replica left [0,-1] and selected -1, dropping an entry the client had been told was durable
	// (#320).
	//
	// A missing reply can leave only one reachable replica covering this target.
	// Requiring Aq covering copies would prevent recovery even with that copy.
	// If it disappears before Complete, fail without lowering the target.
	// A quorum where Aq exceeds Wq is not satisfiable -- no entry can ever collect more acks than
	// the replicas it was written to -- and would make the index below negative. Config derives
	// Aq as Wq/2+1 so this cannot arise from a valid configuration, but recovery must not panic
	// its way through a malformed one.
	if writeQuorum < ackQuorum || ackQuorum <= 0 {
		return -1, werr.ErrAppendOpQuorumFailed.WithCauseErrMsg(
			fmt.Sprintf("inconsistent quorum for fence resolution: writeQuorum %d, ackQuorum %d", writeQuorum, ackQuorum),
		)
	}

	missingTolerated := writeQuorum - ackQuorum
	if len(results) <= missingTolerated {
		return -1, werr.ErrAppendOpQuorumFailed.WithCauseErrMsg(
			fmt.Sprintf("insufficient successful fence responses: got %d, need more than %d (writeQuorum %d - ackQuorum %d)",
				len(results), missingTolerated, writeQuorum, ackQuorum),
		)
	}

	// Sort a copy in ascending order, leaving the caller's slice untouched.
	sorted := make([]int64, len(results))
	copy(sorted, results)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	return sorted[missingTolerated], nil
}

// fenceSegmentQuorum sends FenceSegment requests to all quorum nodes
// and calculates the Log All Committed (LAC) based on majority consensus
func (s *segmentHandleImpl) fenceSegmentQuorum(ctx context.Context, quorumInfo *proto.QuorumInfo, wait quorumWaitPolicy) (fence fenceQuorumResult, retErr error) {
	fence.lac = -1
	fence.maxLastEntryID = -1
	nodeCount := len(quorumInfo.Nodes)
	ackQuorum := int(quorumInfo.Aq)
	received := 0
	if wait == returnOnSafeQuorum {
		started := time.Now()
		defer func() { observeOpenWriterQuorum("fence", started, received, nodeCount, retErr) }()
	}

	if err := ctx.Err(); err != nil {
		return fence, err
	}
	canReturnEarly := wait.canReturnEarly(quorumInfo)
	results, release := s.submitQuorumRPCs(ctx, quorumInfo, wait, "fence", nil,
		func(ctx context.Context, node string) (int64, *int64, error) {
			reply, err := s.fenceSegmentOnNode(ctx, node)
			return reply.LastEntryID, reply.FinalizedLAC, err
		})
	defer release()

	// Collect results from nodes
	var successResults []int64
	tailCounts := make(map[int64]int)
	var fenceErrors []error
	var coverageDeadline <-chan time.Time

collect:
	for range nodeCount {
		select {
		case result := <-results:
			received++
			if err := ctx.Err(); err != nil {
				return fence, err
			}
			if result.err != nil {
				fenceErrors = append(fenceErrors, result.err)
				continue
			}
			successResults = append(successResults, result.lastEntryId)
			fence.maxLastEntryID = max(fence.maxLastEntryID, result.lastEntryId)
			if result.finalizedLAC != nil {
				fence.finalizedLACs = append(fence.finalizedLACs, *result.finalizedLAC)
			}
			if !canReturnEarly {
				continue
			}
			// Aq identical tails fix the physical LAC. Only an unpinned,
			// higher legacy footer needs evidence from the outstanding RPCs.
			tailCounts[result.lastEntryId]++
			if tailCounts[result.lastEntryId] < ackQuorum && coverageDeadline == nil {
				continue
			}
			if received == nodeCount || !fence.needsCoverage() || !s.cfg.Woodpecker.Storage.IsStorageService() {
				break collect
			}
			current := s.segmentMetaCache.Load()
			if current == nil || current.Metadata.CompletionTargetLac != nil {
				break collect
			}
			if coverageDeadline == nil {
				coverageDeadline = time.After(legacyFooterCoverageWait)
			}
		case <-coverageDeadline:
			if err := ctx.Err(); err != nil {
				return fence, err
			}
			break collect
		case <-ctx.Done():
			return fence, ctx.Err()
		}
	}

	// Resolve the completion target from the successful responses. This also enforces
	// that enough nodes responded to prove quorum coverage in the first place.
	lac, resolveErr := s.resolveFenceLAC(successResults, int(quorumInfo.Wq), ackQuorum)
	if resolveErr != nil {
		logger.Ctx(ctx).Warn("Insufficient successful responses for quorum fence",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int("successCount", len(successResults)),
			zap.Int("requiredAckQuorum", ackQuorum))
		if len(fenceErrors) > 0 {
			return fence, werr.Combine(fenceErrors...)
		}
		return fence, resolveErr
	}

	logger.Ctx(ctx).Info("Calculated LAC from quorum fence responses",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("lac", lac),
		zap.Int("receivedCount", received),
		zap.Int("nodeCount", nodeCount),
		zap.Int("successCount", len(successResults)),
		zap.Int("ackQuorum", ackQuorum),
		zap.Int64s("receivedResults", successResults))

	fence.lac = lac
	fence.successCount = len(successResults)
	return fence, nil
}

// fenceSegmentOnNode sends FenceSegment request to a single node
func (s *segmentHandleImpl) fenceSegmentOnNode(ctx context.Context, node string) (storage.FenceResult, error) {
	cli, err := s.ClientPool.GetLogStoreClient(ctx, node)
	if err != nil {
		return storage.FenceResult{LastEntryID: -1}, err
	}
	return cli.FenceSegment(ctx, s.bucketName, s.rootPath, s.logId, s.segmentId)
}

// compactSegmentQuorum tries SegmentCompact on each quorum node sequentially
// until one succeeds. Returns the result from the first successful node.
func (s *segmentHandleImpl) compactSegmentQuorum(ctx context.Context, quorumInfo *proto.QuorumInfo, expectedLastEntryId int64) (*proto.SegmentMetadata, error) {
	var lastError error
	nodeFailures := make([]string, 0, len(quorumInfo.Nodes))
	failureReasons := make([]string, 0, len(quorumInfo.Nodes))
	logIdStr := strconv.FormatInt(s.logId, 10)

	// Try each node sequentially until one succeeds
	for i, node := range quorumInfo.Nodes {
		// Stop once the caller is done, and report the cancellation rather than falling through
		// to the all-nodes-failed path. Without this the walk keeps going: GetLogStoreClient
		// returns a cached client without consulting the context, and WithTimeout on a context
		// that is already done yields an immediately-expired child, so every remaining node
		// "fails" instantly and is recorded in nodeFailures. That would count replicas which
		// were never contacted into WpSegmentCompactionFailuresTotal and the "all quorum nodes
		// failed" warning -- the signal operators use to find a broken node. Any node that did
		// fail before the cancellation has already been logged inside this loop.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		logger.Ctx(ctx).Info("Attempting compaction on node",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.String("node", node),
			zap.Int("nodeIndex", i+1),
			zap.Int("totalNodes", len(quorumInfo.Nodes)))

		cli, err := s.ClientPool.GetLogStoreClient(ctx, node)
		if err != nil {
			reason := classifyCompactionFailureReason(err)
			nodeFailures = append(nodeFailures, fmt.Sprintf("%s:%s", node, reason))
			failureReasons = append(failureReasons, reason)
			logger.Ctx(ctx).Warn("Failed to get logstore client for compaction",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segmentId", s.segmentId),
				zap.String("node", node),
				zap.Error(err))
			lastError = err
			continue
		}

		// Try compaction on this node. The node refuses (returns ErrSegmentCompactionDataBehind)
		// if its local data is behind expectedLastEntryId, so we fall through to the next node.
		//
		// The attempt carries this client's deadline, which gRPC sends to the node. The node
		// applies its own ceiling (logstore.segmentCompactionPolicy.timeout) on top and the
		// shorter wins; the two are separate because one node serves many tenants from one
		// configuration, so its ceiling cannot express what any single tenant wants.
		//
		// This side is also the only bound that survives a node that stops answering at all: the
		// node's ceiling is enforced by the node, so a wedged or black-holed one never reaches
		// it, and the auditor's context carries no deadline of its own. The pass budget cannot
		// stand in for it either -- that is checked between segments, and a call that never
		// returns never gets back to the check. It keeps this sequential walk moving too: one
		// hung node costs one attempt instead of the segment never reaching its healthy replicas.
		//
		// Guard against a non-positive value, which validation rejects but a Configuration
		// assembled programmatically can still carry. It must not become WithTimeout(ctx, 0):
		// that expires immediately and would fail every attempt on every node rather than
		// bounding one.
		attemptCtx, cancelAttempt := ctx, context.CancelFunc(func() {})
		if attemptTimeout := s.cfg.Woodpecker.Client.Auditor.CompactionAttemptTimeout.Duration.Duration(); attemptTimeout > 0 {
			attemptCtx, cancelAttempt = context.WithTimeout(ctx, attemptTimeout)
		}
		compactSegMetaInfo, compactErr := cli.SegmentCompact(attemptCtx, s.bucketName, s.rootPath, s.logId, s.segmentId, expectedLastEntryId)
		cancelAttempt()
		if compactErr != nil {
			reason := classifyCompactionFailureReason(compactErr)
			nodeFailures = append(nodeFailures, fmt.Sprintf("%s:%s", node, reason))
			failureReasons = append(failureReasons, reason)
			logger.Ctx(ctx).Warn("Segment compaction failed on node, trying next",
				zap.String("logName", s.logName),
				zap.Int64("logId", s.logId),
				zap.Int64("segmentId", s.segmentId),
				zap.String("node", node),
				zap.Int("nodeIndex", i+1),
				zap.Int("totalNodes", len(quorumInfo.Nodes)),
				zap.Error(compactErr))
			lastError = compactErr
			continue
		}

		// Success! Log and return the result
		logger.Ctx(ctx).Info("Segment compaction succeeded on node",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.String("successfulNode", node),
			zap.Int("nodeIndex", i+1),
			zap.Int("totalNodes", len(quorumInfo.Nodes)),
			zap.Int64("compactedSize", compactSegMetaInfo.Size),
			zap.Int64("lastEntryId", compactSegMetaInfo.LastEntryId))

		return compactSegMetaInfo, nil
	}

	// All nodes failed
	failureReason := summarizeCompactionFailureReasons(failureReasons)
	metrics.WpSegmentCompactionFailuresTotal.WithLabelValues(s.logNs, logIdStr, failureReason).Inc()
	logger.Ctx(ctx).Warn("Compaction failed on all quorum nodes",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("expectedLastEntryId", expectedLastEntryId),
		zap.String("failureReason", failureReason),
		zap.Int("totalNodes", len(quorumInfo.Nodes)),
		zap.Strings("nodeFailures", nodeFailures))

	if lastError != nil {
		return nil, lastError
	}
	return nil, werr.ErrSegmentHandleCompactionFailed.WithCauseErrMsg("all quorum nodes failed compaction")
}

const (
	compactionFailureReasonNone                = "none"
	compactionFailureReasonDataBehind          = "data_behind"
	compactionFailureReasonInvalidLACAlignment = "invalid_lac_alignment"
	compactionFailureReasonTransient           = "transient"
	compactionFailureReasonOther               = "other"
	compactionFailureReasonMixed               = "mixed"
)

// isDeadlineExceeded reports whether err is an expired deadline, from either side of the RPC.
//
// A local expiry is context.DeadlineExceeded, but once the deadline reaches the node over gRPC the
// client sees status.Error(codes.DeadlineExceeded, ...), which does not wrap the sentinel, is not a
// woodpeckerError, and is not codes.Unavailable -- so none of errors.Is, IsRetryableErr or
// IsTransportError match it. Only embedded mode returns the native error. Without the status check
// a node that stops responding is classified as "other" in exactly the deployment where the
// per-attempt deadline is what detects it.
func isDeadlineExceeded(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

func classifyCompactionFailureReason(err error) string {
	switch {
	case err == nil:
		return compactionFailureReasonNone
	case errors.Is(err, werr.ErrSegmentCompactionDataBehind):
		return compactionFailureReasonDataBehind
	case errors.Is(err, werr.ErrInvalidLACAlignment):
		return compactionFailureReasonInvalidLACAlignment
	case werr.IsTransportError(err), werr.IsRetryableErr(err), isDeadlineExceeded(err):
		return compactionFailureReasonTransient
	default:
		return compactionFailureReasonOther
	}
}

func summarizeCompactionFailureReasons(reasons []string) string {
	var first string
	for _, reason := range reasons {
		if reason == "" || reason == compactionFailureReasonNone {
			continue
		}
		if first == "" {
			first = reason
			continue
		}
		if reason != first {
			return compactionFailureReasonMixed
		}
	}
	if first == "" {
		return compactionFailureReasonOther
	}
	return first
}

// notifySegmentCompactedTimeout bounds each per-node NotifySegmentCompacted RPC so a node
// that connects but stalls cannot hold a distribution pass beyond this (used by
// SegmentCompactedNotifyManager; the next auditor cycle retries the node).
const notifySegmentCompactedTimeout = 10 * time.Second

// Retry only a missing covering reply. A lost Complete response may have
// left a durable footer, so every attempt must use the same Fence decision.
// Background completion already owns its own retry budget.
func (s *segmentHandleImpl) completeAfterFence(ctx context.Context, quorum *proto.QuorumInfo, lac int64) error {
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		err := s.completeSegmentQuorum(ctx, quorum, lac, returnOnSafeQuorum)
		if attempt == maxAttempts || !errors.Is(err, werr.ErrSegmentNoQualifiedReplica) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

func (s *segmentHandleImpl) FenceAndComplete(ctx context.Context) (int64, error) {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "Fence")
	defer sp.End()
	s.updateAccessTime()
	logger.Ctx(ctx).Info("Starting segment fence operation",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId))

	// Acquire lock to ensure mutual exclusion with AppendAsync
	s.Lock()
	defer s.Unlock()

	// check cached fenced flag to return fast
	if s.fencedState.Load() {
		logger.Ctx(ctx).Info("Segment already fenced, returning cached result",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("lastAddConfirmed", s.confirmedLAC()))
		return s.confirmedLAC(), nil
	}

	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)

	// fence segment, prevent new append operations
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		// Revert fenced state on error
		logger.Ctx(ctx).Warn("Failed to get quorum info during fence, reverting fenced state",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return -1, err
	}
	logger.Ctx(ctx).Info("Starting quorum fence segment operation",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("quorumId", quorumInfo.Id),
		zap.Int("nodeCount", len(quorumInfo.Nodes)),
		zap.Int32("ackQuorum", quorumInfo.Aq))

	// Send FenceSegment requests to all quorum nodes in parallel
	lastEntryId, fencedErr := s.fenceForCompletion(ctx, quorumInfo, returnOnSafeQuorum)
	if fencedErr != nil {
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "fence", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "fence", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("Failed to establish segment completion target",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(fencedErr))
		return -1, fencedErr
	}

	completeErr := s.completeAfterFence(ctx, quorumInfo, lastEntryId)
	if completeErr != nil {
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "complete", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "complete", "error").Observe(float64(time.Since(start).Milliseconds()))
		logger.Ctx(ctx).Warn("quorum complete segment failed",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(completeErr))
		return -1, completeErr
	}

	// update segment state and meta
	currentMeta := s.segmentMetaCache.Load()
	newSegmentMetadata := currentMeta.Metadata.CloneVT()
	newSegmentMetadata.LastEntryId = lastEntryId
	newSegmentMetadata.State = proto.SegmentState_Completed
	newSegmentMetadata.CompletionTargetLac = nil
	newSegmentMetadata.CompletionTime = time.Now().UnixMilli()
	newSegMeta := &meta.SegmentMeta{
		Metadata: newSegmentMetadata,
		Revision: currentMeta.Revision,
	}
	updateMetaErr := s.metadata.UpdateSegmentMetadata(ctx, s.logName, s.logId, newSegMeta, currentMeta.Metadata.State)
	if updateMetaErr != nil {
		logger.Ctx(ctx).Warn("Failed to update segment metadata after fence",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(updateMetaErr))
		return -1, updateMetaErr
	} else {
		logger.Ctx(ctx).Info("Successfully updated segment metadata after fence",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId))
	}

	logger.Ctx(ctx).Info("finish fence segment to completed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int64("lastEntryId", lastEntryId))
	// update segmentHandle meta cache
	refreshErr := s.refreshAndGetMetadataUnsafe(ctx)
	if refreshErr != nil {
		logger.Ctx(ctx).Warn("Failed to refresh segment metadata cache after compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(refreshErr))
	}

	if lastEntryId != -1 && s.confirmedLAC() < lastEntryId {
		logger.Ctx(ctx).Info("Updating last add confirmed from fence result",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Int64("previousLastAddConfirmed", s.confirmedLAC()),
			zap.Int64("newLastAddConfirmed", lastEntryId))
		s.observeFinalLAC(lastEntryId)
	}
	if lastEntryId >= 0 {
		metrics.SetWriteFrontier(s.logNs, logIdStr, s.segmentId, lastEntryId)
	}
	// Use the actual lastEntryId returned from FenceSegment, even in error cases
	// because these "errors" indicate the segment was already fenced, not a failure
	if s.appender != nil {
		s.appender.closePending(lastEntryId, werr.ErrSegmentFenced)
	}
	logger.Ctx(ctx).Info("Segment fence completed successfully",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("lastEntryId", lastEntryId),
		zap.Duration("duration", time.Since(start)))
	s.fencedState.Store(true) // Set fenced state to prevent new append operations
	metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "fence", "success").Inc()
	metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "fence", "success").Observe(float64(time.Since(start).Milliseconds()))
	return lastEntryId, nil
}

// Compact used for the auditor of this Log
func (s *segmentHandleImpl) Compact(ctx context.Context) error {
	ctx, sp := logger.NewIntentCtxWithParent(ctx, SegmentHandleScopeName, "Compact")
	defer sp.End()
	s.updateAccessTime()
	if s.cfg.Woodpecker.Storage.IsStorageLocal() {
		// Defensive: the auditor already skips the whole compaction pass on local storage
		// (see compactCompletedSegments), so reaching here means a caller bypassed that gate.
		// Debug, not Info -- at Info this fires once per Completed segment per auditor cycle,
		// which is O(segments) lines every cycle for work that does nothing.
		logger.Ctx(ctx).Debug("Local storage detected, skipping compaction (not yet implemented)",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId))
		// TODO: currently local fs no need to compact due to it is already a single file.
		// If local backend support compaction in the future, it may be necessary to use a last flushed entry id for safe compaction,
		// because in local fs mode, data might be written but the flush could fail,
		// while the system might have fsync it to disk. This data is beyond the business's flush entry id.
		return nil
	}

	start := time.Now()
	logIdStr := strconv.FormatInt(s.logId, 10)
	logger.Ctx(ctx).Info("Starting segment compaction from Completed to Sealed",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId))
	err := s.RefreshAndGetMetadata(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to refresh segment metadata",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return err
	}
	currentSegmentMeta := s.GetMetadata(ctx)
	logger.Ctx(ctx).Info("Validating segment state for compaction",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.String("currentState", currentSegmentMeta.Metadata.State.String()),
		zap.Int64("currentLastEntryId", currentSegmentMeta.Metadata.LastEntryId),
		zap.Int64("currentSize", currentSegmentMeta.Metadata.Size))

	// A repeated request after another handle completed compaction is already done.
	if currentSegmentMeta.Metadata.State == proto.SegmentState_Sealed {
		return nil
	}
	if currentSegmentMeta.Metadata.State != proto.SegmentState_Completed {
		logger.Ctx(ctx).Info("segment is not in completed state, compaction skip", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId))
		return werr.ErrSegmentHandleSegmentStateInvalid.WithCauseErrMsg(fmt.Sprintf("segment state is not in completed. logId:%s, segId:%d", s.logName, s.segmentId))
	}
	if !s.doingCompact.CompareAndSwap(false, true) {
		logger.Ctx(ctx).Info("Recovery or compact operation already in progress, skipping compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId))
		return nil
	}
	defer func() {
		s.doingCompact.Store(false)
		logger.Ctx(ctx).Info("Compaction operation completed, cleared compacting flag",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId))
	}()

	logger.Ctx(ctx).Info("request compact segment from completed to sealed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId))
	quorumInfo, err := s.GetQuorumInfo(ctx)
	if err != nil {
		logger.Ctx(ctx).Warn("Failed to get quorum info during compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(err))
		return err
	}
	logger.Ctx(ctx).Info("Starting quorum compaction operation",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("quorumId", quorumInfo.Id),
		zap.Int("nodeCount", len(quorumInfo.Nodes)),
		zap.Int64("lastEntryId", currentSegmentMeta.Metadata.LastEntryId))

	// Try compaction on each node sequentially until one succeeds. Pass the confirmed
	// LastEntryId so a lagging node refuses instead of sealing a short segment.
	compactSegMetaInfo, compactErr := s.compactSegmentQuorum(ctx, quorumInfo, currentSegmentMeta.Metadata.LastEntryId)
	if compactErr != nil {
		logger.Ctx(ctx).Warn("All nodes failed compaction operation",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Duration("duration", time.Since(start)),
			zap.Error(compactErr))
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "error").Observe(float64(time.Since(start).Milliseconds()))
		return compactErr
	}

	logger.Ctx(ctx).Info("Segment compaction completed, updating metadata",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Int64("compactedSize", compactSegMetaInfo.Size),
		zap.Int64("completionTime", compactSegMetaInfo.SealedTime))

	// update segment state and meta
	newSegmentMetadata := currentSegmentMeta.Metadata.CloneVT()
	newSegmentMetadata.State = proto.SegmentState_Sealed
	newSegmentMetadata.SealedTime = compactSegMetaInfo.SealedTime
	newSegmentMetadata.Size = compactSegMetaInfo.Size
	newSegMeta := &meta.SegmentMeta{
		Metadata: newSegmentMetadata,
		Revision: currentSegmentMeta.Revision,
	}
	updateMetaErr := s.metadata.UpdateSegmentMetadata(ctx, s.logName, s.logId, newSegMeta, currentSegmentMeta.Metadata.State)
	if updateMetaErr != nil {
		logger.Ctx(ctx).Warn("Failed to update segment metadata after compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(updateMetaErr))
	} else {
		metrics.SetCompactionFrontier(s.logNs, logIdStr, s.segmentId, compactSegMetaInfo.LastEntryId)
		logger.Ctx(ctx).Info("Successfully updated segment metadata after compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId))
	}

	logger.Ctx(ctx).Info("finish compact segment to sealed", zap.String("logName", s.logName), zap.Int64("logId", s.logId), zap.Int64("segId", s.segmentId), zap.Int64("lastEntryId", compactSegMetaInfo.LastEntryId))
	// update segmentHandle meta cache
	refreshErr := s.RefreshAndGetMetadata(ctx)
	if refreshErr != nil {
		logger.Ctx(ctx).Warn("Failed to refresh segment metadata cache after compaction",
			zap.String("logName", s.logName),
			zap.Int64("logId", s.logId),
			zap.Int64("segmentId", s.segmentId),
			zap.Error(refreshErr))
	}

	// Concurrent handles can both publish the same deterministic result. A lost
	// metadata CAS is success only if the winner sealed the same confirmed range.
	// Truncation/deletion, different LACs and unrelated failures must stay visible.
	if werr.ErrMetadataRevisionInvalid.Is(updateMetaErr) && refreshErr == nil {
		latest := s.GetMetadata(ctx)
		if latest.Metadata.State == proto.SegmentState_Sealed &&
			latest.Metadata.LastEntryId == currentSegmentMeta.Metadata.LastEntryId {
			updateMetaErr = nil
		}
	}
	if updateMetaErr != nil {
		metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "error").Inc()
		metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "error").Observe(float64(time.Since(start).Milliseconds()))
		return updateMetaErr
	}

	compactionDuration := time.Since(start)
	logger.Ctx(ctx).Info("Segment compaction operation completed successfully",
		zap.String("logName", s.logName),
		zap.Int64("logId", s.logId),
		zap.Int64("segmentId", s.segmentId),
		zap.Duration("totalDuration", compactionDuration),
		zap.Int64("finalLastEntryId", compactSegMetaInfo.LastEntryId),
		zap.Int64("finalSize", compactSegMetaInfo.Size),
		zap.String("finalState", "Sealed"))

	metrics.WpSegmentHandleOperationsTotal.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "success").Inc()
	metrics.WpSegmentHandleOperationLatency.WithLabelValues(s.logNs, logIdStr, "compact_to_sealed", "success").Observe(float64(compactionDuration.Milliseconds()))

	// Note: compacted-mark distribution (NotifySegmentCompacted fanout) is deliberately NOT
	// done here. The writer's auditor drives it asynchronously for Sealed segments via
	// SegmentCompactedNotifyManager, with durable per-node progress (root/marking/...), so
	// compaction is never gated by mark distribution; the server-side pull reconcile remains
	// the backstop for nodes the push never reaches.

	return updateMetaErr
}

// SetRollingReady set the segment as ready for rolling
func (s *segmentHandleImpl) SetRollingReady(ctx context.Context) error {
	s.Lock()
	defer s.Unlock()
	logger.Ctx(ctx).Info("setting segment to rolling_ready state", zap.Int64("logId", s.logId), zap.Int64("segmentId", s.segmentId))
	s.rollingState.Store(true)
	if s.appender != nil {
		s.appender.stopAdmission()
	}
	s.triggerCompletionIfDrainedUnsafe()
	return nil
}

// IsForceRollingReady check if the segment is ready for rolling
func (s *segmentHandleImpl) IsForceRollingReady(ctx context.Context) bool {
	s.RLock()
	defer s.RUnlock()
	return s.rollingState.Load()
}

func (s *segmentHandleImpl) updateAccessTime() {
	s.lastAccessTime.Store(time.Now().UnixMilli())
}

func (s *segmentHandleImpl) GetLastAccessTime() int64 {
	return s.lastAccessTime.Load()
}

func (s *segmentHandleImpl) SetWriterInvalidationNotifier(ctx context.Context, f func(ctx context.Context, reason string)) {
	s.expiredTrigger = f
}

func (s *segmentHandleImpl) NotifyWriterInvalidation(ctx context.Context, reason string) {
	if s.expiredTrigger != nil {
		s.expiredTrigger(ctx, reason)
	}
}
