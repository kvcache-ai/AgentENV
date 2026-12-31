package scheduler

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// leadershipView is the narrow read-only seam the Service uses for
// recovery-window semantics (#259). It is intentionally unexported: outside
// this package, everything goes through the Leadership facade.
type leadershipView interface {
	InRecoveryWindow(now time.Time) bool
	// RecoveryPending reports whether nodeID was known at acquisition; a
	// known node stays excluded from scheduling until its first observation.
	RecoveryPending(nodeID string) bool
	// FenceToken is the binding-store fencing token of the current
	// leadership term, or the zero value while this replica is not serving
	// as leader.
	FenceToken() FenceToken
	// RecoverBindingFence is called when a binding write using failed reports
	// that the fence key disappeared or was replaced by a recovery whose reply
	// was lost. Single-writer mode serializes recoveries, reuses a token
	// another handler already installed, or installs a replacement from
	// recover and keeps serving; election leaders step down so a fresh
	// acquisition allocates a newer term.
	RecoverBindingFence(failed FenceToken, recover func(FenceToken) (FenceToken, error)) (FenceToken, error)
}

// Leadership is the single external contract for the scheduler's
// leader-election behavior (#259). Callers (main, the Service) depend only
// on this interface and never on a concrete implementation. Two
// implementations exist: LeadershipManager (election enabled) and
// nonLeadership (single-writer mode), chosen by NewLeadership.
type Leadership interface {
	leadershipView

	// ServiceOption attaches the recovery-window view to a Service under
	// construction.
	ServiceOption() ServiceOption
	// GateInterceptor returns the read/write gate for the gRPC chain;
	// a pass-through when election is disabled.
	GateInterceptor() grpc.UnaryServerInterceptor
	// RegisterHealth registers the leader readiness service; no-op when
	// election is disabled.
	RegisterHealth(hs *health.Server)
	// Run calls onServe once on acquisition, or immediately without election.
	// An unexpected lease loss calls onStop after leader readiness is cleared.
	// Both callbacks are optional.
	Run(ctx context.Context, svc *Service, registry NodeRegistry, onServe, onStop func()) error
	// MarkNotServing flips leader readiness off; no-op when disabled.
	MarkNotServing()
	// ReleaseAfterDrain shortens this replica's lease after gRPC has drained.
	// Implementations without a lease are no-ops.
	ReleaseAfterDrain(ctx context.Context) error
}

// NewLeadership builds the Leadership implementation for the given config:
// LeadershipManager when leader election is enabled, single-writer
// nonLeadership otherwise. Callers never branch on the config themselves.
func NewLeadership(logger *zap.Logger, cfg config.SchedulerConfig) Leadership {
	if !cfg.LeaderElection.Enabled {
		return &nonLeadership{}
	}
	return newLeadershipManager(logger, cfg)
}

// nonLeadership is the single-writer mode: election disabled. Recovery and
// readiness methods take conservative defaults; Run allocates a fresh binding
// epoch before opening gRPC so stale writes from previous leaders stay fenced.
type nonLeadership struct {
	fence     atomic.Pointer[FenceToken]
	recoverMu sync.Mutex
}

func (*nonLeadership) InRecoveryWindow(time.Time) bool { return false }
func (*nonLeadership) RecoveryPending(string) bool     { return false }
func (n *nonLeadership) FenceToken() FenceToken {
	if token := n.fence.Load(); token != nil {
		return *token
	}
	return FenceToken{}
}
func (n *nonLeadership) RecoverBindingFence(failed FenceToken, recover func(FenceToken) (FenceToken, error)) (FenceToken, error) {
	if recover == nil {
		return FenceToken{}, fmt.Errorf("binding fence allocator is required")
	}
	n.recoverMu.Lock()
	defer n.recoverMu.Unlock()
	if current := n.FenceToken(); current != failed {
		if current.Token == "" {
			return FenceToken{}, fmt.Errorf("binding fence recovery requires a failed fence token")
		}
		return current, nil
	}
	token, err := recover(failed)
	if err != nil {
		return FenceToken{}, err
	}
	n.fence.Store(&token)
	return token, nil
}
func (n *nonLeadership) ServiceOption() ServiceOption          { return WithLeadership(n) }
func (*nonLeadership) RegisterHealth(*health.Server)           {}
func (*nonLeadership) MarkNotServing()                         {}
func (*nonLeadership) ReleaseAfterDrain(context.Context) error { return nil }
func (*nonLeadership) GateInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(ctx, req)
	}
}
func (n *nonLeadership) Run(ctx context.Context, svc *Service, _ NodeRegistry, onServe, _ func()) error {
	if svc != nil {
		token, err := svc.nextFenceToken("")
		if err != nil {
			return fmt.Errorf("allocate single-writer binding epoch: %w", err)
		}
		n.fence.Store(&token)
	}
	if onServe != nil {
		onServe()
	}
	<-ctx.Done()
	return nil
}

// ============================================================

// leadershipSnapshot is an immutable snapshot of this replica's leadership state:
// whether it currently holds the leader lease and, if so, when it acquired
// it. The acquisition time drives the recovery window: right after winning,
// observations and bindings are still rebuilding, so scheduling must only
// consider nodes that have reported since (#259).
//
// The value object carries no lock and no mutators. Transitions are owned by
// LeadershipManager, which atomically swaps the current instance; readers
// load the current snapshot and compute against it.
type leadershipSnapshot struct {
	leader      bool
	since       time.Time
	fence       FenceToken
	recoveryTTL time.Duration
	// knownNodes is the node set known at acquisition. A known node with no
	// post-acquisition report stays excluded from scheduling until it
	// reports — a timer alone must not readmit it while its reporter is
	// still backing off (#341 review). Nodes that join later are not in the
	// set and keep the steady-state fail-open behavior.
	knownNodes map[string]bool
}

// newLeadership is the not-leading state. recoveryTTL bounds the recovery
// window after each acquisition; it is the scheduler report TTL: after it,
// every live node has either reported or been pulled, so a missing binding
// means "does not exist", not "not yet rebuilt".
func newLeadershipSnapshot(recoveryTTL time.Duration) *leadershipSnapshot {
	return &leadershipSnapshot{recoveryTTL: recoveryTTL}
}

// acquiredLeadershipSnapshot is the leading state, acquired at now, with the
// node set known at that moment (the recovery-pending set) and the store-issued
// fencing token for binding writes.
func acquiredLeadershipSnapshot(recoveryTTL time.Duration, now time.Time, fence FenceToken, knownNodes ...string) *leadershipSnapshot {
	known := make(map[string]bool, len(knownNodes))
	for _, id := range knownNodes {
		known[id] = true
	}
	return &leadershipSnapshot{leader: true, since: now, fence: fence, recoveryTTL: recoveryTTL, knownNodes: known}
}

// RecoveryPending reports whether nodeID was known at acquisition. A
// process acquires leadership at most once (it exits on loss) and standbys
// ingest nothing, so every observation on the leader is post-acquisition by
// construction — a known node is pending exactly while it has no
// observation yet (#341 review, yingdi-shan).
func (l *leadershipSnapshot) RecoveryPending(nodeID string) bool {
	return l.leader && l.knownNodes[nodeID]
}

// InRecoveryWindow reports whether the recovery window following leadership
// acquisition is still open at now. While open, LookupNode/GetNode must
// return Unavailable for missing entries instead of NotFound ("not yet
// rebuilt" is not "does not exist"). A replica that is not the leader is
// never in the window.
func (l *leadershipSnapshot) InRecoveryWindow(now time.Time) bool {
	if !l.leader {
		return false
	}
	return now.Before(l.since.Add(l.recoveryTTL))
}

func (l *leadershipSnapshot) IsLeader() bool {
	return l.leader
}

func (l *leadershipSnapshot) FenceToken() FenceToken {
	return l.fence
}

func (l *leadershipSnapshot) RecoverBindingFence(FenceToken, func(FenceToken) (FenceToken, error)) (FenceToken, error) {
	return FenceToken{}, fmt.Errorf("binding fence recovery requires a leadership manager")
}

// ============================================================

// LeaderHealthService is the readiness health service name for leader
// election (#259): SERVING only while this replica holds the lease, so the
// K8S Service's endpoints contain only the leader. The deployment's
// readiness probe points here. Liveness uses the metrics HTTP listener.
// Single definition point: deploy manifests reference the same
// string, and it is derived from the generated service descriptor so a proto
// package rename cannot drift.
var LeaderHealthService = schedulerv1.Scheduler_ServiceDesc.ServiceName + "/leader"

// leadershipManager owns every leader-election policy the scheduler process
// applies at runtime: the shared Leadership state (the single source for
// "who leads and since when"), the leader-aware gate, the leader readiness
// health service, and the elector callbacks (readiness flip +
// sync-node-snapshots on acquire; readiness flip + stop hook on loss).
//
// The Service needs the leadership state early (ServiceOption), while the
// post-acquisition retrieval needs the Service and registry late, so Run
// takes them as arguments. Call order:
//
//	NewLeadershipManager → ServiceOption / GateInterceptor → (build Service)
//	→ RegisterHealth → Run(svc, registry, …)
type leadershipManager struct {
	logger *zap.Logger
	cfg    config.SchedulerConfig
	state  atomic.Pointer[leadershipSnapshot]
	health *health.Server
	// Populated with the immutable elector before Run starts its event loop.
	elector  atomic.Value
	runDone  chan struct{}
	onStop   func()
	stopOnce sync.Once
}

// NewLeadershipManager builds the manager and its Leadership state. It must
// be created before the Service so the recovery window can be attached via
// ServiceOption.
func newLeadershipManager(logger *zap.Logger, cfg config.SchedulerConfig) *leadershipManager {
	if logger == nil {
		logger = zap.NewNop()
	}
	l := &leadershipManager{
		logger:  logger,
		cfg:     cfg,
		runDone: make(chan struct{}),
	}
	l.state.Store(newLeadershipSnapshot(cfg.ReportTTL))
	logger.Info("scheduler leader election enabled",
		zap.String("lease", cfg.LeaderElection.LeaseNamespace+"/"+cfg.LeaderElection.LeaseName),
	)
	if strings.TrimSpace(cfg.NodeAdminAPIKey) == "" {
		logger.Warn("sync-node-snapshots pulls will fail auth without scheduler.node_admin_api_key; nodes stay unobserved until heartbeats")
	}
	return l
}

// ServiceOption attaches the recovery-window view to the Service under
// construction. The Service receives the manager itself as a narrow
// leadershipView — the internal leadership object is never handed out.
func (l *leadershipManager) ServiceOption() ServiceOption {
	return WithLeadership(l)
}

// InRecoveryWindow delegates to the internal leadership state: the only
// recovery-window read the Service needs (#259).
func (l *leadershipManager) InRecoveryWindow(now time.Time) bool {
	return l.state.Load().InRecoveryWindow(now)
}

// RecoveryPending delegates to the internal leadership state.
func (l *leadershipManager) RecoveryPending(nodeID string) bool {
	return l.state.Load().RecoveryPending(nodeID)
}

func (l *leadershipManager) FenceToken() FenceToken {
	return l.state.Load().FenceToken()
}

func (l *leadershipManager) RecoverBindingFence(FenceToken, func(FenceToken) (FenceToken, error)) (FenceToken, error) {
	l.stopServing()
	return FenceToken{}, fmt.Errorf("binding fence lost; leadership is stepping down")
}

// stopServing performs the unexpected-leadership-loss transition once:
// clear the local snapshot, flip readiness off, and invoke the stop hook.
func (l *leadershipManager) stopServing() {
	l.stopOnce.Do(func() {
		l.state.Store(newLeadershipSnapshot(l.cfg.ReportTTL))
		l.MarkNotServing()
		if l.onStop != nil {
			l.onStop()
		}
	})
}

// GateInterceptor returns the leader gate to chain into the gRPC server
// after the metrics interceptor. gRPC registration must happen before
// Serve, so gating is an interceptor, not late registration. Behaviour:
//
//   - health-check RPCs are never gated (readiness probes must reach the health service);
//   - the leader serves everything;
//   - a standby rejects everything else with Unavailable("not the leader").
//
// The shipped topology is leader-only: the readiness probe keeps standbys
// out of the Service endpoints, and existing-sandbox lookups during a
// failover ride the query-only replicas / the floored binding TTL (#341
// review, R4). Serving reads on standbys is deferred to a dedicated issue
// (#341 wrap-up simplification).
//
// When leader election is disabled the factory returns nonLeadership, whose
// interceptor is a pass-through; this manager only runs with election on.
func (l *leadershipManager) GateInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.") {
			return handler(ctx, req)
		}
		if l.isServingLeader() {
			return handler(ctx, req)
		}
		return nil, status.Error(codes.Unavailable, "not the leader")
	}
}

// RegisterHealth registers the leader readiness service (NOT_SERVING until
// the lease is won) and keeps a handle for the acquire/loss/shutdown
// transitions.
func (l *leadershipManager) RegisterHealth(hs *health.Server) {
	l.health = hs
	hs.SetServingStatus(LeaderHealthService, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
}

// TODO(#341 follow-up — feat/scheduler-elect-loop): the gate trusts only
// the local acquisition flag, which lags the real Lease holder by up to
// retry_period + renew_deadline. The configured inequality
// lease_duration (whole seconds) > renew_deadline + retry_period
// (enforced in config validation) makes client-go stop the old leader
// before any standby can acquire, so no two replicas serve concurrently
// (#341 maintainer review, yingdi-shan). A self-invalidating gate
// (serving deadline = last renew + lease_duration/2, driven by a
// single-goroutine elect loop) replaces the local flag on the follow-up
// branch.
//
// isServingLeader reports whether this replica may serve leader-gated RPCs.
func (l *leadershipManager) isServingLeader() bool {
	return l.state.Load().IsLeader()
}

// MarkNotServing flips the leader readiness service off; called on
// leadership loss (before process shutdown) and during graceful shutdown.
func (l *leadershipManager) MarkNotServing() {
	if l.health != nil {
		l.health.SetServingStatus(LeaderHealthService, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	}
}

// releaseLeaderLease follows client-go's release shape: an empty holder and a
// one-second lease. The resourceVersion returned by Get prevents overwriting
// a holder that changes before Update.
func releaseLeaderLease(ctx context.Context, clientset kubernetes.Interface, cfg config.SchedulerLeaderElectionConfig, identity string) error {
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      cfg.LeaseName,
			Namespace: cfg.LeaseNamespace,
		},
		Client: clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}
	record, _, err := lock.Get(ctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get leader lease after drain: %w", err)
	}
	if record.HolderIdentity != identity {
		return nil
	}

	now := metav1.NewTime(time.Now())
	record.HolderIdentity = ""
	record.LeaseDurationSeconds = 1
	record.AcquireTime = now
	record.RenewTime = now
	if err := lock.Update(ctx, *record); err != nil {
		return fmt.Errorf("release leader lease after drain: %w", err)
	}
	return nil
}

func (l *leadershipManager) ReleaseAfterDrain(ctx context.Context) error {
	elector, ok := l.elector.Load().(*leaderElector)
	if !ok || elector == nil {
		return nil
	}
	select {
	case <-l.runDone:
		return releaseLeaderLease(ctx, elector.clientset, elector.cfg, elector.identity)
	case <-ctx.Done():
		return fmt.Errorf("wait for leader election shutdown: %w", ctx.Err())
	}
}

// Run drives leader election until ctx is done or the lease is lost; it
// blocks. svc and registry feed the post-acquisition sync-node-snapshots
// rebuild; the registry is the NodeRegistry interface: the manager only
// lists nodes through it, never the concrete type. onServe runs once after
// acquisition has flipped leader readiness to SERVING. onStop is the
// composition root's shutdown hook (e.g. canceling the process root
// context); it runs after the readiness flip so a partitioned ex-leader
// stops serving before exiting (fencing, #259).
func (l *leadershipManager) Run(ctx context.Context, svc *Service, registry NodeRegistry, onServe, onStop func()) error {
	defer close(l.runDone)
	restCfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("leader election requires in-cluster kubernetes access: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("leader election kubernetes client failed: %w", err)
	}
	hostname, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("leader election identity failed: %w", err)
	}
	l.onStop = onStop

	elector := newLeaderElector(l.logger, l.cfg.LeaderElection,
		clientset, hostname,
		func(ctx context.Context) error {
			term, err := readElectionTerm(ctx, clientset, l.cfg.LeaderElection, hostname)
			if err != nil {
				return fmt.Errorf("read election term: %w", err)
			}
			return l.onStartedLeading(ctx, svc, registry, term, onServe)
		},
		func() {
			l.stopServing()
		},
	)
	l.elector.Store(elector)
	return elector.Run(ctx)
}

// readElectionTerm reads the acquired Lease and returns its resourceVersion as
// the ordered election term. The API server assigns resourceVersion, so it
// strictly increases across acquisitions, renewals, and even Lease deletion and
// recreation; a delayed allocator from an older acquisition can therefore not
// advance a fence allocated by a newer one. The holder check rejects a stale
// callback that races a takeover before it reaches the binding store.
func readElectionTerm(ctx context.Context, clientset kubernetes.Interface, cfg config.SchedulerLeaderElectionConfig, identity string) (string, error) {
	lease, err := clientset.CoordinationV1().Leases(cfg.LeaseNamespace).Get(ctx, cfg.LeaseName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read leader lease: %w", err)
	}
	holder := ""
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	if holder != identity {
		return "", fmt.Errorf("leader lease is held by %q, not %q", holder, identity)
	}
	version, err := strconv.ParseUint(lease.ResourceVersion, 10, 64)
	if err != nil {
		return "", fmt.Errorf("leader lease resourceVersion %q is not a numeric election term: %w", lease.ResourceVersion, err)
	}
	return formatElectionTerm(version), nil
}

// onStartedLeading is the elector's OnStartedLeading hook: readiness
// SERVING, then kick off sync-node-snapshots — refresh observations by
// pulling every node's admin snapshot instead of waiting for the next
// reporter backoff (#259).
func (l *leadershipManager) onStartedLeading(ctx context.Context, svc *Service, registry NodeRegistry, term string, onServe func()) error {
	if svc == nil {
		return fmt.Errorf("scheduler service is required before serving leadership")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("leadership context ended before allocating binding epoch: %w", err)
	}
	token, err := svc.nextFenceToken(term)
	if err != nil {
		return fmt.Errorf("allocate binding epoch: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("leadership context ended before publishing epoch %d: %w", token.Epoch, err)
	}
	// Capture the acquisition-time node set for recovery-pending semantics.
	known := make([]string, 0)
	for _, n := range registry.Snapshot(false) {
		known = append(known, n.ID)
	}
	snap := acquiredLeadershipSnapshot(l.cfg.ReportTTL, time.Now(), token, known...)
	l.state.Store(snap)
	if l.health != nil {
		l.health.SetServingStatus(LeaderHealthService, grpc_health_v1.HealthCheckResponse_SERVING)
	}
	ingestor := func(req *schedulerv1.HeartbeatRequest, fetchedAt, now time.Time) error {
		// Freshness is enforced atomically inside the registry by
		// HeartbeatUnlessStale (#341 review): a slow pull cannot overwrite a
		// heartbeat that landed while the request was in flight.
		_, err := svc.ingestNodeReport(req, fetchedAt, now)
		return err
	}
	go pullNodeSnapshots(ctx, l.logger, registry.Snapshot(false),
		NewAdminSnapshotFetcher(l.cfg.NodeAdminAPIKey, registry), ingestor,
		l.cfg.LeaderElection.SnapshotPullConcurrency)
	if onServe != nil {
		onServe()
	}
	return nil
}

// ============================================================

// LeaderElector runs client-go leader election over a
// coordination.k8s.io/Lease (#259). Exactly one replica holds the lease at a
// time; the others wait. Election itself never touches Redis.
//
// The elector holds no leadership state; it forwards client-go callbacks to
// the caller (LeadershipManager), which owns the state transitions.
type leaderElector struct {
	logger    *zap.Logger
	cfg       config.SchedulerLeaderElectionConfig
	clientset kubernetes.Interface
	identity  string
	onStarted func(ctx context.Context) error
	onStopped func()
	stopOnce  sync.Once
}

func (r *leaderElector) notifyStopped() {
	r.stopOnce.Do(func() {
		if r.onStopped != nil {
			r.onStopped()
		}
	})
}

// NewLeaderElector builds a runner. The clientset and identity are
// injected: production passes the in-cluster client and the pod hostname;
// tests pass a fake clientset and a stable identity.
func newLeaderElector(
	logger *zap.Logger,
	cfg config.SchedulerLeaderElectionConfig,
	clientset kubernetes.Interface,
	identity string,
	onStarted func(ctx context.Context) error,
	onStopped func(),
) *leaderElector {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &leaderElector{
		logger:    logger,
		cfg:       cfg,
		clientset: clientset,
		identity:  identity,
		onStarted: onStarted,
		onStopped: onStopped,
	}
}

func (r *leaderElector) Run(ctx context.Context) error {
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      r.cfg.LeaseName,
			Namespace: r.cfg.LeaseNamespace,
		},
		Client: r.clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: r.identity,
		},
	}

	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          lock,
		LeaseDuration: r.cfg.LeaseDuration,
		RenewDeadline: r.cfg.RenewDeadline,
		RetryPeriod:   r.cfg.RetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leaderCtx context.Context) {
				r.logger.Info("scheduler acquired leadership",
					zap.String("lease", r.cfg.LeaseNamespace+"/"+r.cfg.LeaseName),
				)
				if r.onStarted != nil {
					if err := r.onStarted(leaderCtx); err != nil {
						r.logger.Error("scheduler leadership start failed", zap.Error(err))
						r.notifyStopped()
					}
				}
			},
			OnStoppedLeading: func() {
				r.logger.Warn("scheduler lost leadership; shutting down for fencing")
				r.notifyStopped()
			},
			OnNewLeader: func(identity string) {
				r.logger.Info("scheduler leader changed", zap.String("leader", identity))
			},
		},
		// Cancellation alone does not release the lease. main releases it
		// after gRPC drain, so no handler can still act as primary.
		ReleaseOnCancel: false,
	})
	if err != nil {
		return fmt.Errorf("leader election config: %w", err)
	}

	elector.Run(ctx)
	return nil
}
