package quorum

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/woodpecker/common/config"
	"github.com/zilliztech/woodpecker/common/logger"
	"github.com/zilliztech/woodpecker/common/retry"
	"github.com/zilliztech/woodpecker/common/werr"
	"github.com/zilliztech/woodpecker/proto"
	"github.com/zilliztech/woodpecker/woodpecker/client"
)

// QuorumDiscovery is the interface for quorum nodes discovery.
type QuorumDiscovery interface {
	SelectQuorum(ctx context.Context) (*proto.QuorumInfo, error)
	Close(ctx context.Context) error
}

// Ensure quorumDiscoveryImpl implements QuorumDiscovery interface
var _ QuorumDiscovery = (*quorumDiscovery)(nil)

type quorumDiscovery struct {
	cfg        *config.QuorumConfig
	clientPool client.LogStoreClientPool
}

func NewQuorumDiscovery(ctx context.Context, cfg *config.QuorumConfig, clientPool client.LogStoreClientPool) (QuorumDiscovery, error) {
	logger.Ctx(ctx).Info("Initializing active quorum discovery")

	d := &quorumDiscovery{cfg: cfg, clientPool: clientPool}

	// Fail-fast validation of the STATIC config (preserves current behavior and
	// the construction-error tests). The per-call read path (SelectQuorum) is
	// tolerant so a bad dynamic override cannot wedge writes.
	if _, err := parseAffinity(cfg.SelectStrategy.AffinityMode.Get()); err != nil {
		logger.Ctx(ctx).Warn("Invalid affinity mode", zap.Error(err))
		return nil, err
	}
	ensembleSize := cfg.GetEnsembleSize()
	if _, err := buildFilters(ctx, cfg.SelectStrategy.Strategy.Get(), int32(ensembleSize), cfg.SelectStrategy.CustomPlacement.Get(), cfg.BufferPools.Get()); err != nil {
		logger.Ctx(ctx).Warn("Failed to build filters", zap.Error(err))
		return nil, err
	}

	logger.Ctx(ctx).Info("Successfully initialized quorum discovery",
		zap.Int("ensembleSize", ensembleSize),
		zap.String("strategy", cfg.SelectStrategy.Strategy.Get()),
		zap.String("affinityMode", cfg.SelectStrategy.AffinityMode.Get()))
	return d, nil
}

func (d *quorumDiscovery) strategyType() proto.StrategyType {
	return parseStrategy(d.cfg.SelectStrategy.Strategy.Get())
}

// affinityMode is tolerant at runtime: an unknown value degrades to SOFT with a
// warning instead of erroring (the static value is validated at construction).
func (d *quorumDiscovery) affinityMode() proto.AffinityMode {
	mode, err := parseAffinity(d.cfg.SelectStrategy.AffinityMode.Get())
	if err != nil {
		logger.Ctx(context.Background()).Warn("Unknown affinity mode at runtime, defaulting to SOFT", zap.Error(err))
		return proto.AffinityMode_SOFT
	}
	return mode
}

// parseAffinity converts a string affinity mode to the proto enum. Empty or
// "soft" => SOFT, "hard" => HARD, anything else => error.
func parseAffinity(mode string) (proto.AffinityMode, error) {
	switch mode {
	case "hard":
		return proto.AffinityMode_HARD, nil
	case "soft", "":
		return proto.AffinityMode_SOFT, nil
	default:
		return proto.AffinityMode_SOFT, fmt.Errorf("invalid affinity mode: %s, must be 'hard' or 'soft'", mode)
	}
}

// parseStrategy converts a string strategy to the proto enum. Unknown/empty
// values default to RANDOM for backward compatibility.
func parseStrategy(strategy string) proto.StrategyType {
	switch strategy {
	case "single-az-single-rg":
		return proto.StrategyType_SINGLE_AZ_SINGLE_RG
	case "single-az-multi-rg":
		return proto.StrategyType_SINGLE_AZ_MULTI_RG
	case "multi-az-single-rg":
		return proto.StrategyType_MULTI_AZ_SINGLE_RG
	case "multi-az-multi-rg":
		return proto.StrategyType_MULTI_AZ_MULTI_RG
	case "cross-region":
		return proto.StrategyType_CROSS_REGION
	case "custom":
		return proto.StrategyType_CUSTOM
	case "random-group":
		return proto.StrategyType_RANDOM_GROUP
	default: // "random", "", and any unknown value
		return proto.StrategyType_RANDOM
	}
}

// buildFilters creates node selection filters for the given strategy.
func buildFilters(ctx context.Context, strategy string, es int32, custom []config.CustomPlacement, pools []config.QuorumBufferPool) ([]*proto.NodeFilter, error) {
	switch strategy {
	case "custom":
		return buildCustomFilters(ctx, es, custom)
	case "cross-region":
		return buildCrossRegionFilters(ctx, es, pools)
	default:
		return buildSingleFilter(es), nil
	}
}

func buildCustomFilters(ctx context.Context, es int32, custom []config.CustomPlacement) ([]*proto.NodeFilter, error) {
	requiredNodes := int(es)
	if len(custom) == 0 {
		return nil, fmt.Errorf("custom strategy requires CustomPlacement configuration")
	}
	if len(custom) != requiredNodes {
		return nil, fmt.Errorf("custom placement rules count (%d) must equal required nodes count (%d)", len(custom), requiredNodes)
	}
	filters := make([]*proto.NodeFilter, len(custom))
	for i, placement := range custom {
		filters[i] = &proto.NodeFilter{
			Limit:         1,
			Az:            placement.Az,
			ResourceGroup: placement.ResourceGroup,
		}
		logger.Ctx(ctx).Debug("Built custom filter",
			zap.Int("index", i),
			zap.String("region", placement.Region),
			zap.String("az", placement.Az),
			zap.String("resourceGroup", placement.ResourceGroup))
	}
	return filters, nil
}

func buildCrossRegionFilters(ctx context.Context, es int32, pools []config.QuorumBufferPool) ([]*proto.NodeFilter, error) {
	if len(pools) < 2 {
		return nil, fmt.Errorf("cross-region strategy requires at least two buffer pools")
	}
	logger.Ctx(ctx).Debug("Built cross-region filter", zap.Int("poolsCount", len(pools)))
	return []*proto.NodeFilter{{Limit: es}}, nil
}

func buildSingleFilter(es int32) []*proto.NodeFilter {
	return []*proto.NodeFilter{{Limit: es}}
}

type bufferPoolsKey struct{}

// WithBufferPools pins one selection to the writer's snapshot. Reading the
// dynamic source again could associate a quorum from A with the seeds of B.
func WithBufferPools(ctx context.Context, pools []config.QuorumBufferPool) context.Context {
	return context.WithValue(ctx, bufferPoolsKey{}, pools)
}

type auditSeedBudgetKey struct{}

// WithAuditSeedBudget limits seed attempts only for background discovery.
// A soft cross-region selection can still make progress in another pool.
func WithAuditSeedBudget(ctx context.Context, pools []config.QuorumBufferPool) context.Context {
	if _, ok := ctx.Deadline(); !ok {
		return ctx
	}
	return context.WithValue(ctx, auditSeedBudgetKey{}, len(pools))
}

const minAuditSeedTimeout = 500 * time.Millisecond

func (d *quorumDiscovery) SelectQuorum(ctx context.Context) (*proto.QuorumInfo, error) {
	logger.Ctx(ctx).Info("Active discovery: Starting quorum node selection",
		zap.String("strategy", d.cfg.SelectStrategy.Strategy.Get()),
		zap.String("affinityMode", d.cfg.SelectStrategy.AffinityMode.Get()))

	pools, pinned := ctx.Value(bufferPoolsKey{}).([]config.QuorumBufferPool)
	if !pinned {
		pools = d.cfg.BufferPools.Get()
	}
	if len(pools) == 0 {
		return nil, werr.ErrWoodpeckerClientConnectionFailed.WithCauseErrMsg("no buffer pools configured")
	}

	excluded := excludedEndpointsFrom(ctx)
	if len(excluded) > 0 {
		logger.Ctx(ctx).Info("Active discovery: selecting without replicas the previous segment could not reach",
			zap.Strings("excluded", excluded))
	}

	var result *proto.QuorumInfo
	err := retry.Do(ctx, func() error {
		var selErr error
		result, selErr = d.selectQuorumAttempt(ctx, pools, excluded)
		if len(excluded) > 0 && errors.Is(selErr, werr.ErrServiceInsufficientQuorum) {
			// Too few nodes without the excluded ones: select from all of them
			// rather than hold the log up.
			logger.Ctx(ctx).Warn("Active discovery: not enough nodes without the excluded replicas, selecting with them",
				zap.Strings("excluded", excluded), zap.Error(selErr))
			excluded = nil
		}
		return selErr
	}, retry.AttemptAlways(), retry.Sleep(200*time.Millisecond), retry.MaxSleepTime(2*time.Second))
	if err != nil {
		return nil, werr.ErrServiceSelectQuorumFailed.WithCauseErr(err)
	}
	return result, nil
}

func (d *quorumDiscovery) selectQuorumAttempt(ctx context.Context, pools []config.QuorumBufferPool, excluded []string) (*proto.QuorumInfo, error) {
	// Placement and metadata use the same sizes. A retry picks up any replica count change.
	ensembleSize, writeQuorumSize, ackQuorumSize := d.cfg.GetQuorumSizes()
	strategy := d.cfg.SelectStrategy.Strategy.Get()
	custom := d.cfg.SelectStrategy.CustomPlacement.Get()
	filters, err := buildFilters(ctx, strategy, int32(ensembleSize), custom, pools)
	if err != nil {
		return nil, retry.Unrecoverable(err)
	}
	setExclusion(filters, excluded)

	var result *proto.QuorumInfo
	switch strategy {
	case "cross-region":
		result, err = d.selectCrossRegionQuorum(ctx, pools, filters, ensembleSize)
	case "custom":
		result, err = d.selectCustomPlacementQuorum(ctx, pools, custom, filters, ensembleSize)
	default:
		result, err = d.selectSingleRegionQuorum(ctx, pools, filters)
	}
	if err != nil {
		return nil, err
	}
	if err := validateSelectedNodes(result.GetNodes(), ensembleSize); err != nil {
		return nil, err
	}
	result.Id = 1
	result.Es = int32(ensembleSize)
	result.Wq = int32(writeQuorumSize)
	result.Aq = int32(ackQuorumSize)
	return result, nil
}

// A per-region response can be partial. Only the assembled selection must contain
// exactly replicaCount distinct endpoints before it becomes a segment quorum.
func validateSelectedNodes(nodes []string, replicaCount int) error {
	endpoints := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if node != "" {
			endpoints[node] = struct{}{}
		}
	}
	if len(endpoints) < replicaCount {
		return werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf(
			"selected %d distinct endpoints, expected %d", len(endpoints), replicaCount))
	}
	if len(nodes) != replicaCount {
		return fmt.Errorf("selected too many nodes: got %d, expected %d", len(nodes), replicaCount)
	}
	return nil
}

func (d *quorumDiscovery) selectSingleRegionQuorum(ctx context.Context, pools []config.QuorumBufferPool, filters []*proto.NodeFilter) (*proto.QuorumInfo, error) {
	// Randomly select a buffer pool for load distribution
	pool := pools[rand.Intn(len(pools))]
	if len(pool.Seeds) == 0 {
		return nil, werr.ErrWoodpeckerClientConnectionFailed.WithCauseErrMsg(fmt.Sprintf("no seeds configured for pool %s", pool.Name))
	}

	// Use pre-built filter (should have exactly one filter for single-region strategies)
	if len(filters) != 1 {
		return nil, fmt.Errorf("expected 1 filter for single-region strategy, got %d", len(filters))
	}

	return d.requestNodesFromPool(ctx, pool, filters[0], int(filters[0].Limit))
}

func quorumNodeFromMeta(node *proto.NodeMeta) *proto.QuorumNode {
	if node == nil {
		return nil
	}
	tags := make(map[string]string, len(node.Tags))
	for k, v := range node.Tags {
		tags[k] = v
	}
	return &proto.QuorumNode{
		Endpoint:      node.Endpoint,
		NodeId:        node.NodeId,
		ClusterName:   node.ClusterName,
		Region:        node.Region,
		Az:            node.Az,
		ResourceGroup: node.ResourceGroup,
		Tags:          tags,
	}
}

func replicaForEndpoint(info *proto.QuorumInfo, endpoint string) *proto.QuorumNode {
	if info == nil {
		return nil
	}
	for _, replica := range info.Replicas {
		if replica != nil && replica.Endpoint == endpoint {
			return replica
		}
	}
	return nil
}

func (d *quorumDiscovery) selectCrossRegionQuorum(ctx context.Context, pools []config.QuorumBufferPool, filters []*proto.NodeFilter, requiredNodes int) (*proto.QuorumInfo, error) {
	// Calculate nodes per region (try to distribute evenly)
	nodesPerRegion := requiredNodes / len(pools)
	remainingNodes := requiredNodes % len(pools)

	var allSelectedNodes []string
	var allSelectedReplicas []*proto.QuorumNode
	selectedSet := make(map[string]bool) // Track selected endpoints to avoid duplicates

	// Use pre-built filter as template, but adjust limit per region
	if len(filters) != 1 {
		return nil, fmt.Errorf("expected 1 filter for cross-region strategy, got %d", len(filters))
	}

	baseFilter := filters[0]

	for i, pool := range pools {
		if len(pool.Seeds) == 0 {
			logger.Ctx(ctx).Warn("Pool has no seeds, skipping", zap.String("poolName", pool.Name))
			continue
		}

		// Distribute remaining nodes to first regions
		regionNodes := nodesPerRegion
		if i < remainingNodes {
			regionNodes++
		}

		if regionNodes == 0 {
			continue
		}

		// Create region-specific filter by adjusting the limit
		regionFilter := &proto.NodeFilter{
			Limit:            int32(regionNodes),
			Az:               baseFilter.Az,
			ResourceGroup:    baseFilter.ResourceGroup,
			ExcludeEndpoints: baseFilter.ExcludeEndpoints,
		}

		// Request nodes from this region (tries all seeds in the pool)
		regionResult, err := d.requestNodesFromPool(ctx, pool, regionFilter, 0)
		if err != nil {
			if d.affinityMode() == proto.AffinityMode_HARD {
				return nil, err
			}
			logger.Ctx(ctx).Warn("Failed to get nodes from region, continuing with soft affinity",
				zap.String("poolName", pool.Name),
				zap.Error(err))
			continue
		}

		if regionResult != nil {
			for _, node := range regionResult.Nodes {
				if !selectedSet[node] {
					selectedSet[node] = true
					allSelectedNodes = append(allSelectedNodes, node)
					allSelectedReplicas = append(allSelectedReplicas, replicaForEndpoint(regionResult, node))
				}
			}
		}
	}

	if len(allSelectedNodes) < requiredNodes {
		if d.affinityMode() == proto.AffinityMode_HARD {
			return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf("insufficient nodes across regions: got %d, required %d", len(allSelectedNodes), requiredNodes))
		}
		// In soft mode, try to fill remaining nodes from any available region
		return d.fillRemainingNodes(ctx, pools, allSelectedNodes, allSelectedReplicas, selectedSet, baseFilter.ExcludeEndpoints, requiredNodes)
	}

	// Trim to exact required number if we got more (random to avoid bias toward first pools)
	if len(allSelectedNodes) > requiredNodes {
		rand.Shuffle(len(allSelectedNodes), func(i, j int) {
			allSelectedNodes[i], allSelectedNodes[j] = allSelectedNodes[j], allSelectedNodes[i]
			allSelectedReplicas[i], allSelectedReplicas[j] = allSelectedReplicas[j], allSelectedReplicas[i]
		})
		allSelectedNodes = allSelectedNodes[:requiredNodes]
		allSelectedReplicas = allSelectedReplicas[:requiredNodes]
	}

	return &proto.QuorumInfo{Nodes: allSelectedNodes, Replicas: allSelectedReplicas}, nil
}

func (d *quorumDiscovery) selectCustomPlacementQuorum(ctx context.Context, pools []config.QuorumBufferPool, custom []config.CustomPlacement, filters []*proto.NodeFilter, requiredNodes int) (*proto.QuorumInfo, error) {
	logger.Ctx(ctx).Info("Active custom placement node selection started",
		zap.Int("placementRulesCount", len(custom)),
		zap.Int("requiredNodes", requiredNodes),
		zap.Int("filtersCount", len(filters)))

	// Validate we have the expected number of filters
	if len(filters) != len(custom) {
		return nil, fmt.Errorf("filters count (%d) does not match custom placement rules count (%d)",
			len(filters), len(custom))
	}

	var allSelectedNodes []string
	var allSelectedReplicas []*proto.QuorumNode
	selectedSet := make(map[string]bool) // Track selected endpoints to avoid duplicates

	for i, placement := range custom {
		logger.Ctx(ctx).Debug("Processing active custom placement rule",
			zap.Int("ruleIndex", i),
			zap.String("region", placement.Region),
			zap.String("az", placement.Az),
			zap.String("resourceGroup", placement.ResourceGroup))

		// Find the buffer pool for this placement
		var targetPool *config.QuorumBufferPool
		for _, pool := range pools {
			if pool.Name == placement.Region {
				targetPool = &pool
				break
			}
		}

		if targetPool == nil {
			return nil, werr.ErrWoodpeckerClientConnectionFailed.WithCauseErrMsg(fmt.Sprintf("buffer pool not found for custom placement rule %d (region: %s)", i, placement.Region))
		}

		if len(targetPool.Seeds) == 0 {
			return nil, werr.ErrWoodpeckerClientConnectionFailed.WithCauseErrMsg(fmt.Sprintf("no seeds configured for custom placement rule %d (region: %s)", i, placement.Region))
		}

		// Request extra candidates to allow deduplication across placement rules
		placementFilter := &proto.NodeFilter{
			Limit:            int32(requiredNodes), // Request more than 1 to have alternatives if first is a duplicate
			Az:               filters[i].Az,
			ResourceGroup:    filters[i].ResourceGroup,
			ExcludeEndpoints: filters[i].ExcludeEndpoints,
		}

		// Use pre-built filter for this placement (tries all seeds in the pool)
		regionResult, err := d.requestNodesFromPool(ctx, *targetPool, placementFilter, 1)
		if err != nil {
			return nil, fmt.Errorf("failed to select node for custom placement rule %d (region: %s, az: %s, rg: %s): %w",
				i, placement.Region, placement.Az, placement.ResourceGroup, err)
		}

		if regionResult == nil || len(regionResult.Nodes) == 0 {
			return nil, werr.ErrWoodpeckerClientConnectionFailed.WithCauseErrMsg(fmt.Sprintf("no node found for custom placement rule %d (region: %s, az: %s, rg: %s)",
				i, placement.Region, placement.Az, placement.ResourceGroup))
		}

		// Pick the first non-duplicate node from candidates
		var selectedNode string
		for _, node := range regionResult.Nodes {
			if !selectedSet[node] {
				selectedNode = node
				break
			}
		}
		if selectedNode == "" {
			return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf(
				"no unique node available for custom placement rule %d (region: %s, az: %s, rg: %s): all %d candidates already selected by prior rules",
				i, placement.Region, placement.Az, placement.ResourceGroup, len(regionResult.Nodes),
			))
		}

		selectedSet[selectedNode] = true
		allSelectedNodes = append(allSelectedNodes, selectedNode)
		allSelectedReplicas = append(allSelectedReplicas, replicaForEndpoint(regionResult, selectedNode))

		logger.Ctx(ctx).Debug("Successfully selected node for active custom placement rule",
			zap.Int("ruleIndex", i),
			zap.String("region", placement.Region),
			zap.String("az", placement.Az),
			zap.String("resourceGroup", placement.ResourceGroup),
			zap.String("selectedNode", selectedNode))
	}

	// At this point, we must have exactly requiredNodes nodes
	if len(allSelectedNodes) != requiredNodes {
		return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf("active custom placement validation failed: expected %d nodes, got %d nodes", requiredNodes, len(allSelectedNodes)))
	}

	logger.Ctx(ctx).Info("Active custom placement node selection completed successfully",
		zap.Int("selectedNodesCount", len(allSelectedNodes)),
		zap.Strings("selectedNodes", allSelectedNodes))

	return &proto.QuorumInfo{Nodes: allSelectedNodes, Replicas: allSelectedReplicas}, nil
}

// fillRemainingNodes tops the selection up from any pool, still
// without the excluded endpoints.
func (d *quorumDiscovery) fillRemainingNodes(ctx context.Context, pools []config.QuorumBufferPool, currentNodes []string, currentReplicas []*proto.QuorumNode, selectedSet map[string]bool, excluded []string, requiredNodes int) (*proto.QuorumInfo, error) {
	remainingNeeded := requiredNodes - len(currentNodes)
	if remainingNeeded <= 0 {
		return &proto.QuorumInfo{Nodes: currentNodes, Replicas: currentReplicas}, nil
	}

	// Initialize selectedSet if nil (defensive)
	if selectedSet == nil {
		selectedSet = make(map[string]bool)
		for _, node := range currentNodes {
			selectedSet[node] = true
		}
	}

	// A region can rank the same low-load nodes first on every call.
	// Ask only for new endpoints so duplicates cannot consume the fill limit.
	fillFilter := &proto.NodeFilter{}

	// Try to get remaining nodes from any available pool
	for _, pool := range pools {
		if len(pool.Seeds) == 0 {
			continue
		}

		fillFilter.Limit = int32(requiredNodes - len(currentNodes))
		fillFilter.ExcludeEndpoints = slices.Concat(excluded, currentNodes)
		fillResult, err := d.requestNodesFromPool(ctx, pool, fillFilter, 0)
		if err != nil {
			logger.Ctx(ctx).Warn("Failed to get remaining nodes from pool, continuing with soft affinity",
				zap.String("poolName", pool.Name),
				zap.Error(err))
			continue
		}
		if fillResult != nil {
			for _, node := range fillResult.Nodes {
				if !selectedSet[node] {
					selectedSet[node] = true
					currentNodes = append(currentNodes, node)
					currentReplicas = append(currentReplicas, replicaForEndpoint(fillResult, node))
				}
			}
			if len(currentNodes) >= requiredNodes {
				break
			}
		}
	}

	// Still not enough nodes, return error
	if len(currentNodes) < requiredNodes {
		return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf("insufficient quorum: expected %d nodes, got %d nodes", requiredNodes, len(currentNodes)))
	}

	return &proto.QuorumInfo{Nodes: currentNodes, Replicas: currentReplicas}, nil
}

// requestNodesFromPool tries all seeds in a pool in shuffled order, returning on the first success.
// This ensures that a single dead seed doesn't block the request when other seeds are healthy.
func (d *quorumDiscovery) requestNodesFromPool(ctx context.Context, pool config.QuorumBufferPool, filter *proto.NodeFilter, expectedAtLeast int) (*proto.QuorumInfo, error) {
	// Shuffle seeds to avoid always hitting the same one
	seeds := slices.Clone(pool.Seeds)
	poolCount, audit := ctx.Value(auditSeedBudgetKey{}).(int)
	if audit {
		slices.Sort(seeds)
		seeds = slices.Compact(seeds)
		// Reserve time for another region or a top-up only when the
		// strategy supports it. A dead pool must not exhaust the audit.
		if poolCount > 1 && d.cfg.SelectStrategy.Strategy.Get() == "cross-region" &&
			d.affinityMode() == proto.AffinityMode_SOFT {
			deadline, _ := ctx.Deadline()
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, max(minAuditSeedTimeout, time.Until(deadline)/2))
			defer cancel()
		}
	}
	rand.Shuffle(len(seeds), func(i, j int) { seeds[i], seeds[j] = seeds[j], seeds[i] })
	seeds = seedsExcludedLast(seeds, filter.GetExcludeEndpoints())

	var lastErr, insufficientErr error
	for i, seed := range seeds {
		callCtx := ctx
		var cancel context.CancelFunc
		if audit {
			if ctx.Err() != nil {
				lastErr = ctx.Err()
				break
			}
			// Reuse time saved by fast failures. The parent deadline always wins.
			deadline, _ := ctx.Deadline()
			share := time.Until(deadline) / time.Duration(len(seeds)-i)
			callCtx, cancel = context.WithTimeout(ctx, max(minAuditSeedTimeout, share))
		}
		result, err := d.requestNodesFromSeed(callCtx, seed, filter, expectedAtLeast)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return result, nil
		}
		lastErr = err
		if errors.Is(err, werr.ErrServiceInsufficientQuorum) {
			insufficientErr = err
		}
		logger.Ctx(ctx).Debug("Seed failed, trying next",
			zap.String("failedSeed", seed),
			zap.String("poolName", pool.Name),
			zap.Error(err))
	}
	if insufficientErr != nil {
		// A seed that answered "too few nodes" speaks for the pool; an
		// unreachable seed tried after it must not hide that answer, or the
		// caller cannot tell that dropping the exclusion would help.
		return nil, fmt.Errorf("all seeds in pool %s failed, a seed found too few nodes: %w", pool.Name, insufficientErr)
	}
	return nil, fmt.Errorf("all seeds in pool %s failed, last error: %w", pool.Name, lastErr)
}

func (d *quorumDiscovery) requestNodesFromSeed(ctx context.Context, seed string, filter *proto.NodeFilter, expectedAtLeast int) (*proto.QuorumInfo, error) {
	logger.Ctx(ctx).Debug("Requesting nodes from seed via gRPC",
		zap.String("seed", seed),
		zap.Int32("nodeCount", filter.Limit),
		zap.String("az", filter.Az),
		zap.String("resourceGroup", filter.ResourceGroup),
		zap.String("affinityMode", d.affinityMode().String()),
		zap.String("strategyType", d.strategyType().String()))

	// Get gRPC client from client pool
	grpcClient, err := d.clientPool.GetLogStoreClient(ctx, seed)
	if err != nil {
		return nil, fmt.Errorf("failed to get gRPC client for seed %s: %w", seed, err)
	}

	// Make gRPC call to SelectNodes using per-call computed values
	selectedNodes, err := grpcClient.SelectNodes(ctx, d.strategyType(), d.affinityMode(), []*proto.NodeFilter{filter})
	if err != nil {
		return nil, fmt.Errorf("gRPC SelectNodes call failed for seed %s: %w", seed, err)
	}

	// A seed that predates ExcludeEndpoints may return excluded nodes. Drop
	// them, and if that leaves too few, ask once more for enough extra nodes
	// to make up for the ones dropped.
	var dropped int
	selectedNodes, dropped = withoutExcluded(selectedNodes, filter.GetExcludeEndpoints())
	eligible := distinctSeedNodes(selectedNodes)
	if dropped > 0 && len(eligible) < expectedAtLeast {
		widened := filter.CloneVT()
		widened.Limit = filter.Limit + int32(len(filter.GetExcludeEndpoints()))
		more, err := grpcClient.SelectNodes(ctx, d.strategyType(), d.affinityMode(), []*proto.NodeFilter{widened})
		if err != nil {
			return nil, fmt.Errorf("gRPC SelectNodes call failed for seed %s: %w", seed, err)
		}
		more, _ = withoutExcluded(more, filter.GetExcludeEndpoints())
		eligible = distinctSeedNodes(more)
		if filter.Limit > 0 && len(eligible) > int(filter.Limit) {
			eligible = eligible[:filter.Limit]
		}
		selectedNodes = eligible
	}

	if len(eligible) < expectedAtLeast {
		return nil, werr.ErrServiceInsufficientQuorum.WithCauseErrMsg(fmt.Sprintf("insufficient nodes (%d/%d) satisfy the current selection strategy, returned by seed: %s", len(eligible), expectedAtLeast, seed))
	}

	// Convert to endpoint addresses and keep topology metadata for read locality.
	nodeEndpoints := make([]string, len(selectedNodes))
	replicas := make([]*proto.QuorumNode, len(selectedNodes))
	for i, node := range selectedNodes {
		nodeEndpoints[i] = node.GetEndpoint()
		replicas[i] = quorumNodeFromMeta(node)
	}

	result := &proto.QuorumInfo{Nodes: nodeEndpoints, Replicas: replicas}

	logger.Ctx(ctx).Debug("Active discovery: Successfully selected nodes from seed via gRPC",
		zap.String("seed", seed),
		zap.String("strategy", d.cfg.SelectStrategy.Strategy.Get()),
		zap.String("strategyType", d.strategyType().String()),
		zap.Int32("requestedNodes", filter.Limit),
		zap.Int("returnedNodes", len(selectedNodes)),
		zap.Strings("endpoints", nodeEndpoints))

	return result, nil
}

func distinctSeedNodes(nodes []*proto.NodeMeta) []*proto.NodeMeta {
	seen := make(map[string]bool, len(nodes))
	distinct := make([]*proto.NodeMeta, 0, len(nodes))
	for _, node := range nodes {
		endpoint := node.GetEndpoint()
		if endpoint != "" && !seen[endpoint] {
			seen[endpoint] = true
			distinct = append(distinct, node)
		}
	}
	return distinct
}

func (d *quorumDiscovery) Close(ctx context.Context) error {
	// No resources to close for active discovery
	logger.Ctx(ctx).Info("Closing active quorum discovery")
	return nil
}
