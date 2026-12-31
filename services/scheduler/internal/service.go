package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The Service sees leadership state only through the narrow leadershipView
// seam (defined in leadership.go); LeadershipManager is the only production
// implementation, and the internal snapshot object is never handed out.

type Service struct {
	schedulerv1.UnimplementedSchedulerServer
	logger                  *zap.Logger
	nodes                   NodeRegistry
	strategy                Strategy
	store                   BindingStore
	artifacts               ArtifactStore
	artifactLookupNodeLimit int
	resourceLimit           *config.NodeResourceLimit
	affinity                *labelAffinity
	affinityStrict          bool
	leadership              leadershipView
	// for test cases, inject for time-related function checking on `inRecoveryWindow`
	now func() time.Time
}

func NewService(logger *zap.Logger, nodes NodeRegistry, strategy Strategy, store BindingStore, opts ...ServiceOption) *Service {
	if logger == nil {
		logger = zap.NewNop()
	}
	if nodes == nil {
		nodes = NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	}
	s := &Service{
		logger:    logger,
		nodes:     nodes,
		strategy:  strategy,
		store:     store,
		artifacts: NewInMemoryArtifactStore(defaultArtifactStoreCapacity),
		now:       time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// ServiceOption configures optional Service behaviour.
type ServiceOption func(*Service)

// WithNodeResourceLimit sets per-node resource thresholds for scheduling.
func WithNodeResourceLimit(limit *config.NodeResourceLimit) ServiceOption {
	return func(s *Service) {
		s.resourceLimit = limit
	}
}

func WithArtifactStore(store ArtifactStore) ServiceOption {
	return func(s *Service) {
		s.artifacts = store
	}
}

// WithArtifactLookupNodeLimit caps the peers returned by LookupP2PArtifact
// after eligibility filtering (scheduler.artifact_lookup_node_limit).
func WithArtifactLookupNodeLimit(limit int) ServiceOption {
	return func(s *Service) {
		s.artifactLookupNodeLimit = limit
	}
}

// WithLeadership attaches the read-only leadership view so scheduling and
// lookup can apply recovery-window rules right after a leadership
// transition (#259).
func WithLeadership(leadership leadershipView) ServiceOption {
	return func(s *Service) {
		s.leadership = leadership
	}
}

// WithClock overrides the time source (tests only).
func WithClock(now func() time.Time) ServiceOption {
	return func(s *Service) {
		s.now = now
	}
}

type QueryOnlyService struct {
	schedulerv1.UnimplementedSchedulerServer
	logger *zap.Logger
	store  BindingStore
}

func NewQueryOnlyService(logger *zap.Logger, store BindingStore) *QueryOnlyService {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &QueryOnlyService{logger: logger, store: store}
}

func (s *QueryOnlyService) LookupNode(_ context.Context, req *schedulerv1.LookupNodeRequest) (*schedulerv1.LookupNodeResponse, error) {
	return lookupNode(s.logger, s.store, req)
}

func (s *Service) Schedule(_ context.Context, req *schedulerv1.ScheduleRequest) (resp *schedulerv1.ScheduleResponse, err error) {
	start := time.Now()
	defer func() {
		recordSchedulerSchedule(s.strategy.Name(), start, err)
	}()

	// Sandbox-agnostic requests (e.g. /snapshots/... operations against the
	// shared snapshot repository) carry no placement signal: pick a random
	// active node directly, skipping placement filters.
	if req.GetSandboxAgnostic() {
		node, ok := s.nodes.RandomHealthyNode(s.now(), false, s.eligibleNode)
		if !ok {
			return nil, status.Error(codes.Unavailable, "no nodes available")
		}
		s.logger.Debug("scheduler selected node for sandbox-agnostic request",
			zap.String("node_id", node.ID),
			zap.String("endpoint", node.Endpoint),
		)
		return &schedulerv1.ScheduleResponse{Node: node.ToProto()}, nil
	}

	hint := req.GetHint()
	var preferredLabels map[string]string
	if s.affinity != nil {
		preferredLabels = s.affinity.preferredLabels(hint)
	}

	rich, eligible := s.eligibleSchedulingNodes(preferredLabels)
	strategy := s.strategy
	if len(preferredLabels) != 0 {
		if len(eligible) != 0 {
			strategy = s.affinity.strategyForLabels(strategy, preferredLabels)
		} else {
			if s.affinityStrict {
				return nil, status.Error(codes.Unavailable, "no eligible nodes match label affinity")
			}
			// Try all nodes with the same eligibility checks when the preferred group is unavailable.
			rich, eligible = s.eligibleSchedulingNodes(nil)
		}
	}
	node, selectErr := strategy.Select(eligible, hint)
	if selectErr != nil {
		s.logger.Debug("scheduler selection failed",
			zap.String("strategy", s.strategy.Name()),
			zap.String("hint", summarizeScheduleHint(req.GetHint())),
			zap.Int("candidate_nodes", len(rich)),
			zap.Int("eligible_nodes", len(eligible)),
			zap.Error(selectErr),
		)
		if errors.Is(selectErr, ErrNoNodes) {
			err = status.Error(codes.Unavailable, "no nodes available")
			return nil, err
		}
		err = status.Error(codes.Internal, selectErr.Error())
		return nil, err
	}
	s.logger.Debug("scheduler selected node",
		zap.String("strategy", s.strategy.Name()),
		zap.String("hint", summarizeScheduleHint(req.GetHint())),
		zap.String("node_id", node.ID),
		zap.String("endpoint", node.Endpoint),
		zap.Int("candidate_nodes", len(rich)),
		zap.Int("eligible_nodes", len(eligible)),
	)
	return &schedulerv1.ScheduleResponse{Node: node.Node.ToProto()}, nil
}

func (s *Service) eligibleSchedulingNodes(labels map[string]string) (candidates, eligible []RichNode) {
	discovered := s.nodes.SchedulingCandidates(labels)
	candidates = make([]RichNode, 0, len(discovered))
	for _, node := range discovered {
		candidates = append(candidates, RichNode{
			Node:     node,
			Snapshot: s.nodes.SchedulingSnapshot(node.ID),
		})
	}
	candidates = s.filterFreshObservations(candidates)
	return candidates, FilterByResourceLimit(candidates, s.resourceLimit)
}

// eligibleNode applies the fresh-observations-only rule (#259):
// a node that was known at leadership acquisition is a scheduling candidate
// only once it has reported — a timer alone must not readmit a node whose
// reporter is still backing off (#341 review). A process acquires leadership
// at most once and standbys ingest nothing, so every observation on the
// leader is post-acquisition by construction and "observed" already implies
// "fresh" (#341 review, yingdi-shan). Nodes that joined after the
// acquisition are not in the recovery-pending set and keep the
// steady-state fail-open behaviour. With leader election disabled, everything passes.
func (s *Service) eligibleNode(nodeID string, observed bool) bool {
	return observed || s.leadership == nil || !s.leadership.RecoveryPending(nodeID)
}

func (s *Service) filterFreshObservations(rich []RichNode) []RichNode {
	if s.leadership == nil {
		return rich
	}
	fresh := make([]RichNode, 0, len(rich))
	for _, n := range rich {
		if s.eligibleNode(n.Node.ID, n.Snapshot != nil) {
			fresh = append(fresh, n)
		}
	}
	return fresh
}

// inRecoveryWindow reports whether the recovery window following leadership
// acquisition is open right now. Without leader election it is always closed.
func (s *Service) inRecoveryWindow() bool {
	return s.leadership != nil && s.leadership.InRecoveryWindow(s.now())
}

func (s *Service) GetAuthNode(_ context.Context, _ *schedulerv1.GetAuthNodeRequest) (*schedulerv1.GetAuthNodeResponse, error) {
	node, ok := s.nodes.RandomHealthyNode(s.now(), true, s.eligibleNode)
	if !ok {
		return nil, status.Error(codes.Unavailable, "no nodes available for authentication")
	}
	return &schedulerv1.GetAuthNodeResponse{Node: node.ToProto()}, nil
}

// summarizeScheduleHint renders a compact, log-friendly description of a
// scheduling hint.
func summarizeScheduleHint(hint *schedulerv1.ScheduleRequestHint) string {
	switch k := hint.GetKind().(type) {
	case *schedulerv1.ScheduleRequestHint_NewColdSandbox:
		c := k.NewColdSandbox
		return fmt.Sprintf("new_cold_sandbox cpu=%d memory_mb=%d images=%v", c.GetCpuCount(), c.GetMemoryMb(), c.GetImages())
	case *schedulerv1.ScheduleRequestHint_NewSandbox:
		return "new_sandbox"
	default:
		return "none"
	}
}

func (s *Service) ListNodes(_ context.Context, _ *schedulerv1.ListNodesRequest) (*schedulerv1.ListNodesResponse, error) {
	snapshot := s.nodes.Snapshot( /* allowLingering */ true)
	nodes := make([]*schedulerv1.Node, 0, len(snapshot))
	for _, node := range snapshot {
		nodes = append(nodes, node.ToProto())
	}

	s.logger.Debug("scheduler listed nodes", zap.Int("node_count", len(nodes)))

	return &schedulerv1.ListNodesResponse{Nodes: nodes}, nil
}

func (s *Service) LookupNode(_ context.Context, req *schedulerv1.LookupNodeRequest) (*schedulerv1.LookupNodeResponse, error) {
	resp, err := lookupNode(s.logger, s.store, req)
	if err != nil && status.Code(err) == codes.NotFound && s.inRecoveryWindow() {
		// Recovery window open: a missing binding means "not yet rebuilt",
		// not "does not exist" (#259).
		return nil, status.Error(codes.Unavailable, "sandbox assignment not rebuilt yet")
	}
	return resp, err
}

func lookupNode(logger *zap.Logger, store BindingStore, req *schedulerv1.LookupNodeRequest) (*schedulerv1.LookupNodeResponse, error) {
	if strings.TrimSpace(req.GetSandboxId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "sandbox_id is required")
	}
	node, ok, getErr := store.Get(req.GetSandboxId(), time.Now())
	if getErr != nil {
		logger.Warn("scheduler lookup binding store failed", zap.String("sandbox_id", req.GetSandboxId()), zap.Error(getErr))
		return nil, status.Error(codes.Unavailable, "binding store unavailable")
	}
	if !ok {
		logger.Debug("scheduler lookup missed sandbox assignment", zap.String("sandbox_id", req.GetSandboxId()))
		return nil, status.Error(codes.NotFound, "sandbox assignment not found")
	}
	logger.Debug("scheduler lookup resolved sandbox assignment",
		zap.String("sandbox_id", req.GetSandboxId()),
		zap.String("node_id", node.ID),
		zap.String("endpoint", node.Endpoint),
	)
	return &schedulerv1.LookupNodeResponse{Node: node.ToProto()}, nil
}

func (s *Service) nextFenceToken(term string) (FenceToken, error) {
	if s.store == nil {
		return FenceToken{}, fmt.Errorf("binding store is required")
	}
	return s.store.NextEpoch(term)
}

func (s *Service) bindingToken() FenceToken {
	if s.leadership == nil {
		return FenceToken{}
	}
	return s.leadership.FenceToken()
}

// withBindingFence runs a binding write with the current fence token. When
// the store reports that the fence key disappeared, single-writer mode
// recovers a replacement token in place and retries once; concurrent
// recoveries share one replacement, and recovery requires durable state to
// identify the failed token or its recorded predecessor while the fence is
// absent or holds this failed token's replacement. Missing durable state fails
// closed. A stale-epoch write uses the same recovery path, which makes a
// recovery whose reply was lost idempotent: the retry returns the
// already-installed replacement when the fence records the matching failed
// token or durable state records it as the predecessor, and is rejected
// otherwise. Election leaders step down so a new lease acquisition can
// allocate a newer term.
func (s *Service) withBindingFence(write func(FenceToken) error) error {
	failed := s.bindingToken()
	err := write(failed)
	if s.leadership == nil || failed.Token == "" {
		return err
	}
	if !errors.Is(err, ErrBindingFenceMissing) && !errors.Is(err, ErrStaleBindingEpoch) {
		return err
	}
	recovered, recoverErr := s.leadership.RecoverBindingFence(failed, func(failed FenceToken) (FenceToken, error) {
		if s.store == nil {
			return FenceToken{}, fmt.Errorf("binding store is required")
		}
		return s.store.RecoverEpoch(failed)
	})
	if recoverErr != nil {
		if errors.Is(recoverErr, ErrBindingFenceMissing) || errors.Is(recoverErr, ErrStaleBindingEpoch) ||
			errors.Is(recoverErr, ErrStaleElectionTerm) || errors.Is(recoverErr, ErrBindingModeChanged) {
			return recoverErr
		}
		if errors.Is(err, ErrStaleBindingEpoch) {
			return fmt.Errorf("%w: %w", ErrStaleBindingEpoch, recoverErr)
		}
		return fmt.Errorf("%w: %w", ErrBindingFenceMissing, recoverErr)
	}
	return write(recovered)
}

func (s *Service) RecordAssignment(_ context.Context, req *schedulerv1.RecordAssignmentRequest) (*schedulerv1.RecordAssignmentResponse, error) {
	if strings.TrimSpace(req.GetSandboxId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "sandbox_id is required")
	}
	node := NodeFromProto(req.GetNode())
	if strings.TrimSpace(node.ID) == "" || strings.TrimSpace(node.Endpoint) == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and endpoint are required")
	}
	if !s.isKnownNode(node) {
		s.logger.Warn("scheduler rejected assignment for unknown node",
			zap.String("sandbox_id", req.GetSandboxId()),
			zap.String("node_id", node.ID),
			zap.String("endpoint", node.Endpoint),
		)
		return nil, status.Error(codes.InvalidArgument, "node is not in scheduler node list")
	}
	if err := s.withBindingFence(func(token FenceToken) error {
		return s.store.Record(req.GetSandboxId(), node, time.Now(), token)
	}); err != nil {
		if errors.Is(err, ErrBindingFenceMissing) {
			s.logger.Warn("scheduler assignment write found missing binding fence",
				zap.String("sandbox_id", req.GetSandboxId()),
				zap.String("node_id", node.ID),
				zap.Error(err),
			)
			return nil, status.Error(codes.Unavailable, "binding fence lost")
		}
		if errors.Is(err, ErrStaleBindingEpoch) {
			s.logger.Info("scheduler fenced stale assignment write",
				zap.String("sandbox_id", req.GetSandboxId()),
				zap.String("node_id", node.ID),
			)
			return nil, status.Error(codes.Unavailable, "binding write fenced by newer leader")
		}
		s.logger.Warn("scheduler record assignment binding store failed",
			zap.String("sandbox_id", req.GetSandboxId()),
			zap.String("node_id", node.ID),
			zap.Error(err),
		)
		return nil, status.Error(codes.Unavailable, "binding store unavailable")
	}
	s.logger.Debug("scheduler recorded sandbox assignment",
		zap.String("sandbox_id", req.GetSandboxId()),
		zap.String("node_id", node.ID),
		zap.String("endpoint", node.Endpoint),
	)
	return &schedulerv1.RecordAssignmentResponse{}, nil
}

func (s *Service) Heartbeat(_ context.Context, req *schedulerv1.HeartbeatRequest) (*schedulerv1.HeartbeatResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	serviceInstanceID := strings.TrimSpace(req.GetServiceInstanceId())
	if nodeID == "" || serviceInstanceID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and service_instance_id are required")
	}
	// A heartbeat roster is always authoritative, including when empty, so
	// heartbeats always reconcile bindings (ingestNodeReport keys on the
	// zero fetchedAt).
	return s.ingestNodeReport(req, time.Time{}, s.now())
}

// ingestNodeError maps registry ingest failures to gRPC statuses.
func ingestNodeError(logger *zap.Logger, nodeID string, err error) error {
	if errors.Is(err, ErrNodeNotInRegistry) {
		logger.Warn("scheduler rejected observed registration for unknown node",
			zap.String("node_id", nodeID),
		)
		return status.Error(codes.InvalidArgument, "node is not in scheduler node list")
	}
	return status.Error(codes.Internal, "node registry heartbeat failed")
}

// ingestNodeReport is the shared ingest path for heartbeat RPCs and pulled
// node snapshots (sync-node-snapshots on leadership acquisition, #259).
// A zero fetchedAt marks a heartbeat (the request is the capture, so it is
// always fresh); a pulled report carries its capture time. Only heartbeats
// reconcile bindings: pulls refresh observations only — a pull cannot see
// paused sandboxes or in-flight template builds, so reconciling from it
// would delete live bindings on failover; Redis holds bindings under the
// floored TTL until the node's next heartbeat reconciles (#341 review,
// yingdi-shan).
func (s *Service) ingestNodeReport(req *schedulerv1.HeartbeatRequest, fetchedAt time.Time, now time.Time) (*schedulerv1.HeartbeatResponse, error) {
	capturedAt := fetchedAt
	if capturedAt.IsZero() {
		// Heartbeat: the request is the capture, so it is always fresh.
		capturedAt = now
	}
	// The registry applies the report only when it is not older than the
	// node's latest report — check and update are one locked step, so a
	// heartbeat landing mid-ingest always wins (#341 review, guozy18).
	// A heartbeat's response reaches the node, so it may deliver the
	// one-shot CPU intersection; a pull's response is discarded, so it must
	// not (#341 review, yingdi-shan). Only a real heartbeat may ask the
	// node for its host CPU configuration.
	isHeartbeat := fetchedAt.IsZero()
	node, cpuConfigJSON, requestCPUConfig, applied, err := s.nodes.Ingest(req, capturedAt, now, isHeartbeat, isHeartbeat)
	if err != nil {
		return nil, ingestNodeError(s.logger, req.GetNodeId(), err)
	}
	if !applied {
		return &schedulerv1.HeartbeatResponse{}, nil
	}
	if fetchedAt.IsZero() {
		if err := s.withBindingFence(func(token FenceToken) error {
			return s.store.ReconcileNode(node, req.GetSandboxIds(), now, token)
		}); err != nil {
			if errors.Is(err, ErrBindingFenceMissing) {
				s.logger.Warn("scheduler heartbeat reconcile found missing binding fence",
					zap.String("node_id", req.GetNodeId()),
					zap.Error(err),
				)
				return nil, status.Error(codes.Unavailable, "binding fence lost")
			}
			if errors.Is(err, ErrStaleBindingEpoch) {
				s.logger.Info("scheduler fenced stale heartbeat reconcile",
					zap.String("node_id", req.GetNodeId()),
				)
				return nil, status.Error(codes.Unavailable, "binding write fenced by newer leader")
			}
			s.logger.Warn("scheduler heartbeat binding reconcile failed",
				zap.String("node_id", req.GetNodeId()),
				zap.Error(err),
			)
			return nil, status.Error(codes.Unavailable, "binding store unavailable")
		}
	}
	if requestCPUConfig {
		s.logger.Debug("scheduler requested host CPU config from node",
			zap.String("node_id", req.GetNodeId()),
		)
	}
	return &schedulerv1.HeartbeatResponse{
		CpuConfigJson:    cpuConfigJSON,
		StatusSyncToken:  s.nodes.statusSync(req.GetNodeId()).tokenFor(req.GetServiceInstanceId()),
		RequestCpuConfig: requestCPUConfig,
	}, nil
}

func (s *Service) ReportSandboxEvent(_ context.Context, req *schedulerv1.ReportSandboxEventRequest) (*schedulerv1.ReportSandboxEventResponse, error) {
	s.logger.Debug("scheduler ignored sandbox event batch",
		zap.String("node_id", req.GetNodeId()),
		zap.String("service_instance_id", req.GetServiceInstanceId()),
		zap.Int("event_count", len(req.GetEvents())),
	)
	return &schedulerv1.ReportSandboxEventResponse{}, nil
}

func (s *Service) RunObservedNodesMetrics(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	s.refreshObservedNodesMetrics(time.Now())

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.refreshObservedNodesMetrics(now)
		}
	}
}

func (s *Service) refreshObservedNodesMetrics(now time.Time) {
	recordObservedNodes(s.nodes.ListObserved("", now))
}

func (s *Service) ListObservedNodes(_ context.Context, req *schedulerv1.ListObservedNodesRequest) (*schedulerv1.ListObservedNodesResponse, error) {
	nodes := s.nodes.ListObserved(req.GetClusterId(), s.now())
	// ListObserved returns deep copies. Keep the host configs in the registry
	// for CPU intersections and GetNode, but omit them from the bulk response.
	for _, node := range nodes {
		if info := node.GetMachineInfo(); info != nil {
			info.CpuConfigJson = ""
		}
	}
	return &schedulerv1.ListObservedNodesResponse{
		Nodes: nodes,
	}, nil
}

func (s *Service) ListP2PPeers(_ context.Context, req *schedulerv1.ListP2PPeersRequest) (*schedulerv1.ListP2PPeersResponse, error) {
	peers := s.nodes.ListP2pPeers(
		req.GetClusterId(),
		req.GetBackend(),
		req.GetExcludeNodeId(),
		time.Now(),
	)
	return &schedulerv1.ListP2PPeersResponse{Peers: peers}, nil
}

func (s *Service) RecordP2PArtifact(_ context.Context, req *schedulerv1.RecordP2PArtifactRequest) (*schedulerv1.RecordP2PArtifactResponse, error) {
	if strings.TrimSpace(req.GetClusterId()) == "" || strings.TrimSpace(req.GetBackend()) == "" || strings.TrimSpace(req.GetKey()) == "" || strings.TrimSpace(req.GetNodeId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "cluster_id, backend, key, and node_id are required")
	}
	if _, ok := s.nodes.Resolve(req.GetNodeId()); !ok {
		return nil, status.Error(codes.InvalidArgument, "node is not in scheduler node list")
	}

	s.artifacts.Record(req.GetClusterId(), req.GetBackend(), req.GetKey(), req.GetNodeId())
	s.logger.Debug("scheduler recorded P2P artifact",
		zap.String("cluster_id", req.GetClusterId()),
		zap.String("backend", req.GetBackend()),
		zap.String("key", req.GetKey()),
		zap.String("node_id", req.GetNodeId()),
	)
	return &schedulerv1.RecordP2PArtifactResponse{}, nil
}

func (s *Service) ForgetP2PArtifact(_ context.Context, req *schedulerv1.ForgetP2PArtifactRequest) (*schedulerv1.ForgetP2PArtifactResponse, error) {
	if strings.TrimSpace(req.GetClusterId()) == "" || strings.TrimSpace(req.GetBackend()) == "" || strings.TrimSpace(req.GetKey()) == "" || strings.TrimSpace(req.GetNodeId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "cluster_id, backend, key, and node_id are required")
	}

	s.artifacts.Forget(req.GetClusterId(), req.GetBackend(), req.GetKey(), req.GetNodeId())
	s.logger.Debug("scheduler forgot P2P artifact",
		zap.String("cluster_id", req.GetClusterId()),
		zap.String("backend", req.GetBackend()),
		zap.String("key", req.GetKey()),
		zap.String("node_id", req.GetNodeId()),
	)
	return &schedulerv1.ForgetP2PArtifactResponse{}, nil
}

func (s *Service) LookupP2PArtifact(_ context.Context, req *schedulerv1.LookupP2PArtifactRequest) (*schedulerv1.LookupP2PArtifactResponse, error) {
	if strings.TrimSpace(req.GetClusterId()) == "" || strings.TrimSpace(req.GetBackend()) == "" || strings.TrimSpace(req.GetKey()) == "" {
		return nil, status.Error(codes.InvalidArgument, "cluster_id, backend, and key are required")
	}

	nodeIDs := s.artifacts.Lookup(req.GetClusterId(), req.GetBackend(), req.GetKey())
	peers := s.nodes.FilterP2pPeers(
		req.GetClusterId(),
		req.GetBackend(),
		nodeIDs,
		s.artifactLookupNodeLimit,
		req.GetExcludeNodeId(),
		time.Now(),
	)
	return &schedulerv1.LookupP2PArtifactResponse{Peers: peers}, nil
}

func (s *Service) GetNode(_ context.Context, req *schedulerv1.GetNodeRequest) (*schedulerv1.GetNodeResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}

	node, ok := s.nodes.GetObserved(nodeID, req.GetClusterId(), s.now())
	if !ok {
		if s.inRecoveryWindow() {
			// Same recovery-window rule as LookupNode (#259).
			return nil, status.Error(codes.Unavailable, "observed node not rebuilt yet")
		}
		return nil, status.Error(codes.NotFound, "observed node not found")
	}

	return &schedulerv1.GetNodeResponse{Node: node}, nil
}

func (s *Service) UnregisterNode(_ context.Context, req *schedulerv1.UnregisterNodeRequest) (*schedulerv1.UnregisterNodeResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	serviceInstanceID := strings.TrimSpace(req.GetServiceInstanceId())
	if nodeID == "" || serviceInstanceID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id and service_instance_id are required")
	}

	unregisterErr := s.nodes.UnregisterObserved(nodeID, serviceInstanceID)
	if unregisterErr != nil {
		if errors.Is(unregisterErr, ErrServiceInstanceMismatch) {
			return nil, status.Error(codes.FailedPrecondition, "service instance mismatch")
		}
		return nil, status.Error(codes.Internal, unregisterErr.Error())
	}

	now := time.Now()
	if err := s.withBindingFence(func(token FenceToken) error {
		return s.store.ReconcileNode(Node{ID: nodeID}, nil, now, token)
	}); err != nil {
		if errors.Is(err, ErrBindingFenceMissing) {
			s.logger.Warn("scheduler unregister reconcile found missing binding fence",
				zap.String("node_id", nodeID),
				zap.Error(err),
			)
			return nil, status.Error(codes.Unavailable, "binding fence lost")
		}
		if errors.Is(err, ErrStaleBindingEpoch) {
			s.logger.Info("scheduler fenced stale unregister reconcile", zap.String("node_id", nodeID))
			return nil, status.Error(codes.Unavailable, "binding write fenced by newer leader")
		}
		s.logger.Warn("scheduler unregister binding reconcile failed",
			zap.String("node_id", nodeID),
			zap.Error(err),
		)
		return nil, status.Error(codes.Unavailable, "binding store unavailable")
	}
	s.artifacts.ForgetNode(nodeID)

	return &schedulerv1.UnregisterNodeResponse{}, nil
}

func (s *Service) isKnownNode(node Node) bool {
	return s.nodes.Contains(node)
}
