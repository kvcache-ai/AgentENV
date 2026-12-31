package scheduler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentenv/services/shared/config"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// ============================================================

// Leadership contract (#259): the immutable state values and the
// recovery-window boundaries that lookup/schedule semantics read.
// Transitions are owned by LeadershipManager and covered in its tests.

func TestLeadershipStates(t *testing.T) {
	standby := newLeadershipSnapshot(30 * time.Second)
	if standby.IsLeader() {
		t.Fatal("a fresh replica must not be the leader")
	}

	t0 := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	leader := acquiredLeadershipSnapshot(30*time.Second, t0, FenceToken{Epoch: 1, Token: "token-1"})
	if !leader.IsLeader() {
		t.Fatal("acquiredLeadership must be the leader")
	}
	if got := leader.FenceToken(); got.Epoch != 1 || got.Token != "token-1" {
		t.Fatalf("acquired leadership fence = %+v; want epoch 1 token-1", got)
	}
}

func TestLeadershipRecoveryWindowBoundaries(t *testing.T) {
	const ttl = 30 * time.Second

	if newLeadershipSnapshot(ttl).InRecoveryWindow(time.Now()) {
		t.Fatal("a replica that never acquired leadership is never in the recovery window")
	}

	t0 := time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC)
	l := acquiredLeadershipSnapshot(ttl, t0, FenceToken{Epoch: 2, Token: "token-2"})

	if !l.InRecoveryWindow(t0.Add(time.Second)) {
		t.Fatal("the window must be open right after acquisition")
	}
	if !l.InRecoveryWindow(t0.Add(ttl - time.Nanosecond)) {
		t.Fatal("the window must stay open for the whole TTL")
	}
	if l.InRecoveryWindow(t0.Add(ttl)) {
		t.Fatal("the window must close exactly at the TTL boundary")
	}
	if l.InRecoveryWindow(t0.Add(ttl + time.Minute)) {
		t.Fatal("the window must stay closed after the TTL")
	}

	if newLeadershipSnapshot(ttl).InRecoveryWindow(t0.Add(time.Second)) {
		t.Fatal("a released replica is never in the recovery window")
	}
}

// ============================================================

func TestNonLeadershipRunWithoutCallbacks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (&nonLeadership{}).Run(ctx, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
}

type blockingFenceBindingStore struct {
	*InMemoryBindingStore
	entered chan struct{}
	release chan struct{}
}

func (s *blockingFenceBindingStore) NextEpoch(term string) (FenceToken, error) {
	close(s.entered)
	<-s.release
	return s.InMemoryBindingStore.NextEpoch(term)
}

func TestLeadershipDoesNotServeAfterFenceContextCanceled(t *testing.T) {
	lifecycle := newTestManager()
	hs := health.NewServer()
	lifecycle.RegisterHealth(hs)
	store := &blockingFenceBindingStore{
		InMemoryBindingStore: NewInMemoryBindingStore(30 * time.Second),
		entered:              make(chan struct{}),
		release:              make(chan struct{}),
	}
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)
	svc := NewService(nil, registry, NewRandomStrategy(), store)
	ctx, cancel := context.WithCancel(context.Background())
	var onServeCalled atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- lifecycle.onStartedLeading(ctx, svc, registry, formatElectionTerm(1), func() {
			onServeCalled.Store(true)
		})
	}()

	select {
	case <-store.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("leadership start did not enter the binding store fence")
	}
	cancel()
	close(store.release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leadership start error = %v; want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leadership start did not return after cancellation")
	}
	if onServeCalled.Load() {
		t.Fatal("onServe must not run after leadership context cancellation")
	}
	if lifecycle.isServingLeader() || lifecycle.FenceToken() != (FenceToken{}) {
		t.Fatalf("canceled leadership was published: serving=%v fence=%+v", lifecycle.isServingLeader(), lifecycle.FenceToken())
	}
	resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: LeaderHealthService})
	if err != nil {
		t.Fatalf("leader health check failed: %v", err)
	}
	if got := resp.GetStatus(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("leader health after canceled fence = %v; want NOT_SERVING", got)
	}
}

func TestLeaderElectorReportsStopOnceAfterStartFailure(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started, stopped atomic.Int32
	done := make(chan error, 1)
	runner := newLeaderElector(nil, electionTiming, clientset, "replica-a",
		func(context.Context) error {
			started.Add(1)
			return errors.New("binding store fence failed")
		},
		func() {
			stopped.Add(1)
			cancel()
		},
	)
	go func() { done <- runner.Run(ctx) }()
	eventually(t, 5*time.Second, "leadership start failure", func() bool {
		return started.Load() == 1 && stopped.Load() >= 1
	})
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("leader elector returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("leader elector did not stop after start failure")
	}
	time.Sleep(100 * time.Millisecond)
	if got := stopped.Load(); got != 1 {
		t.Fatalf("stopped callback count = %d; want 1", got)
	}
}

func TestReadElectionTermUsesLeaseResourceVersion(t *testing.T) {
	newLease := func(resourceVersion string, holder string) *coordinationv1.Lease {
		return &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:            electionTiming.LeaseName,
				Namespace:       electionTiming.LeaseNamespace,
				ResourceVersion: resourceVersion,
			},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(holder)},
		}
	}

	clientset := fake.NewSimpleClientset(newLease("42", "replica-a"))
	term, err := readElectionTerm(context.Background(), clientset, electionTiming, "replica-a")
	if err != nil || term != formatElectionTerm(42) {
		t.Fatalf("election term = (%q, %v); want %q", term, err, formatElectionTerm(42))
	}
	if _, err := readElectionTerm(context.Background(), clientset, electionTiming, "replica-b"); err == nil {
		t.Fatal("another holder identity must not read an election term")
	}

	nonNumeric := fake.NewSimpleClientset(newLease("not-a-number", "replica-a"))
	if _, err := readElectionTerm(context.Background(), nonNumeric, electionTiming, "replica-a"); err == nil {
		t.Fatal("non-numeric lease resourceVersion must be rejected")
	}
	missing := fake.NewSimpleClientset()
	if _, err := readElectionTerm(context.Background(), missing, electionTiming, "replica-a"); err == nil {
		t.Fatal("missing lease must not produce an election term")
	}
}

func TestLeadershipStartRejectsOlderElectionTerm(t *testing.T) {
	lifecycle := newTestManager()
	svc, registry, store := newTestService(t, nil)
	if err := lifecycle.onStartedLeading(context.Background(), svc, registry, formatElectionTerm(5), nil); err != nil {
		t.Fatalf("current term start failed: %v", err)
	}
	token := lifecycle.FenceToken()
	if token.Epoch != 1 || token.Token == "" {
		t.Fatalf("current term fence = %+v; want epoch 1 with a token", token)
	}

	stale := newTestManager()
	if err := stale.onStartedLeading(context.Background(), svc, registry, formatElectionTerm(4), nil); !errors.Is(err, ErrStaleElectionTerm) {
		t.Fatalf("older term start error = %v; want ErrStaleElectionTerm", err)
	}
	if stale.isServingLeader() || stale.FenceToken() != (FenceToken{}) {
		t.Fatalf("stale leadership was published: serving=%v fence=%+v", stale.isServingLeader(), stale.FenceToken())
	}
	if err := store.Record("sbx-live", Node{ID: "node-a", Endpoint: "http://node-a"}, time.Now(), token); err != nil {
		t.Fatalf("current leader record after stale start failed: %v", err)
	}
}

func TestNonLeadershipRunAllocatesFreshEpoch(t *testing.T) {
	store := NewInMemoryBindingStore(0)
	prior, err := store.NextEpoch("")
	if err != nil || prior.Epoch != 1 || prior.Token == "" {
		t.Fatalf("prior token = (%+v, %v); want epoch 1 with a token", prior, err)
	}
	leader := &nonLeadership{}
	svc := NewService(nil, nil, NewRandomStrategy(), store, leader.ServiceOption())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- leader.Run(ctx, svc, nil, func() {
			if got := svc.bindingToken(); got.Epoch != 2 || got.Token == "" || got.Token == prior.Token {
				t.Errorf("single-writer fence = %+v; want epoch 2 with a fresh token", got)
			}
			close(served)
		}, nil)
	}()
	select {
	case <-served:
	case <-time.After(time.Second):
		t.Fatal("nonLeadership.Run did not allocate and serve a fresh epoch")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("nonLeadership.Run returned error: %v", err)
	}
	if got := leader.FenceToken(); got.Epoch != 2 || got.Token == "" {
		t.Fatalf("nonLeadership fence = %+v; want epoch 2 with a token", got)
	}
}

func TestNonLeadershipRunCallsOnServeImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	served := make(chan struct{})
	done := make(chan error, 1)
	svc := NewService(nil, nil, NewRandomStrategy(), NewInMemoryBindingStore(0))
	go func() {
		done <- (&nonLeadership{}).Run(ctx, svc, nil, func() { close(served) }, nil)
	}()

	select {
	case <-served:
	case <-time.After(time.Second):
		t.Fatal("nonLeadership.Run did not invoke onServe before ctx cancel")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("nonLeadership.Run returned error: %v", err)
	}
}

func newTestManager() *leadershipManager {
	return newLeadershipManager(nil, config.SchedulerConfig{
		ReportTTL:      30 * time.Second,
		RedisAddr:      "localhost:6379",
		LeaderElection: config.SchedulerLeaderElectionConfig{Enabled: true},
	})
}

// The leader readiness service is NOT_SERVING from registration, flips
// SERVING on acquisition, and flips back on loss/shutdown (#259).
func TestLeadershipManagerHealthTransitions(t *testing.T) {
	lifecycle := newTestManager()
	hs := health.NewServer()
	lifecycle.RegisterHealth(hs)

	check := func() grpc_health_v1.HealthCheckResponse_ServingStatus {
		resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: LeaderHealthService})
		if err != nil {
			t.Fatalf("leader health check failed: %v", err)
		}
		return resp.GetStatus()
	}

	if got := check(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("initial leader health = %v; want NOT_SERVING until the lease is won", got)
	}

	svc, registry, _ := newTestService(t, nil)
	onServeCalled := false
	if err := lifecycle.onStartedLeading(context.Background(), svc, registry, formatElectionTerm(1), func() {
		onServeCalled = true
		if got := check(); got != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("leader health inside onServe = %v; want SERVING", got)
		}
		if !lifecycle.isServingLeader() {
			t.Fatal("isServingLeader must be true before onServe opens gRPC")
		}
	}); err != nil {
		t.Fatalf("onStartedLeading failed: %v", err)
	}
	if !onServeCalled {
		t.Fatal("onStartedLeading did not invoke onServe")
	}
	if got := check(); got != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("leader health after acquisition = %v; want SERVING", got)
	}
	if got := lifecycle.FenceToken(); got.Epoch != 1 || got.Token == "" {
		t.Fatalf("leadership fence = %+v; want epoch 1 with a token", got)
	}
	firstToken := lifecycle.FenceToken()

	if err := lifecycle.onStartedLeading(context.Background(), svc, registry, formatElectionTerm(2), nil); err != nil {
		t.Fatalf("second onStartedLeading failed: %v", err)
	}
	if got := lifecycle.FenceToken(); got.Epoch != 2 || got.Token == "" || got.Token == firstToken.Token {
		t.Fatalf("second leadership fence = %+v; want epoch 2 with a fresh token", got)
	}

	lifecycle.MarkNotServing()
	if got := check(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("leader health after MarkNotServing = %v; want NOT_SERVING", got)
	}
}

func TestLeadershipManagerFenceLossStepsDownOnce(t *testing.T) {
	lifecycle := newTestManager()
	hs := health.NewServer()
	lifecycle.RegisterHealth(hs)
	lifecycle.state.Store(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{Epoch: 3, Token: "token-3"}))
	stopped := 0
	lifecycle.onStop = func() { stopped++ }
	allocateCalled := false
	failed := FenceToken{Epoch: 3, Token: "token-3"}
	if _, err := lifecycle.RecoverBindingFence(failed, func(FenceToken) (FenceToken, error) {
		allocateCalled = true
		return FenceToken{Epoch: 4, Token: "token-4"}, nil
	}); err == nil {
		t.Fatal("election leader must step down when the binding fence is lost")
	}
	if allocateCalled {
		t.Fatal("election fence recovery must not allocate with the same term")
	}
	if lifecycle.isServingLeader() || lifecycle.FenceToken() != (FenceToken{}) {
		t.Fatalf("leadership still published after fence loss: serving=%v fence=%+v", lifecycle.isServingLeader(), lifecycle.FenceToken())
	}
	resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: LeaderHealthService})
	if err != nil {
		t.Fatalf("leader health check failed: %v", err)
	}
	if got := resp.GetStatus(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("leader health after fence loss = %v; want NOT_SERVING", got)
	}
	if _, err := lifecycle.RecoverBindingFence(FenceToken{}, nil); err == nil {
		t.Fatal("repeated fence loss recovery must still report failure")
	}
	if stopped != 1 {
		t.Fatalf("stop hook count = %d; want 1", stopped)
	}
}

func TestNonLeadershipConcurrentFenceRecoverySharesReplacement(t *testing.T) {
	leader := &nonLeadership{}
	failed := FenceToken{Epoch: 1, Token: "failed-token"}
	leader.fence.Store(&failed)

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	recover := func(got FenceToken) (FenceToken, error) {
		if got != failed {
			t.Errorf("recover failed token = %+v; want %+v", got, failed)
		}
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return FenceToken{Epoch: 2, Token: "replacement-token"}, nil
	}

	type outcome struct {
		token FenceToken
		err   error
	}
	outcomes := make(chan outcome, 2)
	recoverOne := func() {
		go func() {
			token, err := leader.RecoverBindingFence(failed, recover)
			outcomes <- outcome{token: token, err: err}
		}()
	}
	recoverOne()
	<-started
	recoverOne()
	close(release)
	for i := 0; i < 2; i++ {
		got := <-outcomes
		if got.err != nil {
			t.Fatalf("concurrent fence recovery failed: %v", got.err)
		}
		if want := (FenceToken{Epoch: 2, Token: "replacement-token"}); got.token != want {
			t.Fatalf("concurrent fence recovery token = %+v; want %+v", got.token, want)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("recover calls = %d; want 1 shared replacement", got)
	}
	if got := leader.FenceToken(); got != (FenceToken{Epoch: 2, Token: "replacement-token"}) {
		t.Fatalf("published fence = %+v; want replacement", got)
	}
}

func TestLeadershipEpochAllocationFailureDoesNotServe(t *testing.T) {
	lifecycle := newTestManager()
	hs := health.NewServer()
	lifecycle.RegisterHealth(hs)
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)
	svc := NewService(nil, registry, NewRandomStrategy(), failingBindingStore{})

	onServeCalled := false
	err := lifecycle.onStartedLeading(context.Background(), svc, registry, formatElectionTerm(1), func() {
		onServeCalled = true
	})
	if err == nil {
		t.Fatal("expected leadership start to fail when binding epoch allocation fails")
	}
	if onServeCalled {
		t.Fatal("onServe must not run before the binding store is fenced")
	}
	if lifecycle.isServingLeader() {
		t.Fatal("scheduler must remain not serving after a fencing failure")
	}
	if got := lifecycle.FenceToken(); got != (FenceToken{}) {
		t.Fatalf("leadership fence after rejected start = %+v; want zero", got)
	}
	resp, checkErr := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: LeaderHealthService})
	if checkErr != nil {
		t.Fatalf("leader health check failed: %v", checkErr)
	}
	if got := resp.GetStatus(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("leader health after fencing failure = %v; want NOT_SERVING", got)
	}
}

// ServiceOption attaches the lifecycle's Leadership to the Service, enabling
// the recovery-window rules only when election is on.
func TestLeadershipManagerServiceOptionAttachesLeadership(t *testing.T) {
	lifecycle := newTestManager()
	svc := NewService(nil, nil, NewRandomStrategy(), NewInMemoryBindingStore(0),
		lifecycle.ServiceOption(),
	)
	if svc.leadership == nil {
		t.Fatal("ServiceOption must attach the lifecycle's Leadership to the Service")
	}
}

// Leader gate tests (#259, test list group B, unit cases B1-B4).

func invokeGate(t *testing.T, isLeader bool, method string) (bool, error) {
	t.Helper()
	l := &leadershipManager{}
	l.state.Store(newLeadershipSnapshot(30 * time.Second))
	if isLeader {
		l.state.Store(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{Epoch: 1, Token: "token-1"}))
	}
	interceptor := l.GateInterceptor()
	handlerCalled := false
	handler := func(ctx context.Context, req any) (any, error) {
		handlerCalled = true
		return "served", nil
	}
	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, handler)
	return handlerCalled, err
}

// Case B1: a standby rejects everything but health checks — the leader-only
// gate (#341 wrap-up simplification): the shipped topology routes only to
// the leader, and standby read serving is deferred to a dedicated issue.
func TestGateStandbyRejectsEverything(t *testing.T) {
	for _, method := range []string{
		"/scheduler.v1.Scheduler/Schedule",
		"/scheduler.v1.Scheduler/GetAuthNode",
		"/scheduler.v1.Scheduler/LookupNode",
		"/scheduler.v1.Scheduler/GetNode",
		"/scheduler.v1.Scheduler/RecordAssignment",
		"/scheduler.v1.Scheduler/Heartbeat",
	} {
		called, err := invokeGate(t, false, method)
		if called {
			t.Fatalf("handler for %s must not run on a standby", method)
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("%s: expected Unavailable, got %v", method, err)
		}
		if status.Convert(err).Message() != "not the leader" {
			t.Fatalf("%s: unexpected message: %v", method, err)
		}
	}
}

// Case B2: health-check RPCs bypass the gate (else probes deadlock).
func TestGateHealthChecksBypass(t *testing.T) {
	for _, method := range []string{
		"/grpc.health.v1.Health/Check",
		"/grpc.health.v1.Health/Watch",
	} {
		called, err := invokeGate(t, false, method)
		if !called || err != nil {
			t.Fatalf("health check %s must bypass the gate: called=%v err=%v", method, called, err)
		}
	}
}

// The leader serves everything.
func TestGateLeaderServesEverything(t *testing.T) {
	for _, method := range []string{
		"/scheduler.v1.Scheduler/Schedule",
		"/scheduler.v1.Scheduler/GetAuthNode",
		"/scheduler.v1.Scheduler/LookupNode",
		"/scheduler.v1.Scheduler/Heartbeat",
	} {
		called, err := invokeGate(t, true, method)
		if !called || err != nil {
			t.Fatalf("leader must serve %s: called=%v err=%v", method, called, err)
		}
	}
}

// ============================================================

// Leader-election behavior tests against a fake clientset (#259, group C).
// The fake API server handles Lease CRUD and renewal failures, so these run
// offline in seconds without envtest/Kind. A real-apiserver partition test
// stays in Kind/CI.

var electionTiming = config.SchedulerLeaderElectionConfig{
	Enabled:        true,
	LeaseName:      "agentenv-scheduler",
	LeaseNamespace: "agentenv-system",
	LeaseDuration:  2 * time.Second,
	RenewDeadline:  1500 * time.Millisecond,
	RetryPeriod:    300 * time.Millisecond,
}

type runnerHandle struct {
	state   atomic.Pointer[leadershipSnapshot]
	started atomic.Int32
	stopped atomic.Int32
	cancel  context.CancelFunc
}

func startRunner(t *testing.T, clientset *fake.Clientset, identity string) *runnerHandle {
	t.Helper()
	h := &runnerHandle{}
	h.state.Store(newLeadershipSnapshot(30 * time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	runner := newLeaderElector(nil, electionTiming, clientset, identity,
		func(context.Context) error {
			h.state.Store(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{Epoch: 1, Token: "token-1"}))
			h.started.Add(1)
			return nil
		},
		func() {
			h.state.Store(newLeadershipSnapshot(30 * time.Second))
			h.stopped.Add(1)
		},
	)
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("runner %s failed: %v", identity, err)
		}
	}()
	t.Cleanup(cancel)
	return h
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestGracefulShutdownReleasesLeaseOnlyAfterDrain(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	a := startRunner(t, clientset, "replica-a")
	b := startRunner(t, clientset, "replica-b")

	eventually(t, 5*time.Second, "one leader", func() bool {
		return a.state.Load().IsLeader() != b.state.Load().IsLeader()
	})
	leader, standby := a, b
	identity := "replica-a"
	if b.state.Load().IsLeader() {
		leader, standby = b, a
		identity = "replica-b"
	}
	before, err := clientset.CoordinationV1().Leases(electionTiming.LeaseNamespace).Get(context.Background(), electionTiming.LeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read lease before drain: %v", err)
	}
	transitions := ptr.Deref(before.Spec.LeaseTransitions, 0)
	leader.cancel()
	defer leader.cancel()

	drained := make(chan struct{})
	releaseErrCh := make(chan error, 1)
	go func() {
		<-drained
		releaseErrCh <- releaseLeaderLease(context.Background(), clientset, electionTiming, identity)
	}()
	select {
	case err := <-releaseErrCh:
		t.Fatalf("lease released before RPC drain: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if standby.state.Load().IsLeader() {
		t.Fatal("standby acquired before the old leader drained")
	}
	close(drained)

	select {
	case err := <-releaseErrCh:
		if err != nil {
			t.Fatalf("release after drain: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lease release did not complete")
	}
	lease, err := clientset.CoordinationV1().Leases(electionTiming.LeaseNamespace).Get(context.Background(), electionTiming.LeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read released lease: %v", err)
	}
	if got := ptr.Deref(lease.Spec.HolderIdentity, ""); got != "" {
		t.Fatalf("release retained holder identity %q", got)
	}
	if got := ptr.Deref(lease.Spec.LeaseDurationSeconds, 0); got != 1 {
		t.Fatalf("release did not shorten the lease: %v", got)
	}
	if got := ptr.Deref(lease.Spec.LeaseTransitions, 0); got != transitions {
		t.Fatalf("release changed transitions: got %d want %d", got, transitions)
	}
	eventually(t, 5*time.Second, "standby takeover after released lease", func() bool {
		return standby.state.Load().IsLeader() && standby.started.Load() >= 1
	})
}

func TestReleaseAfterDrainWaitsForElectorShutdown(t *testing.T) {
	clientset := fake.NewSimpleClientset(
		&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      electionTiming.LeaseName,
				Namespace: electionTiming.LeaseNamespace,
			},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       ptr.To("replica-a"),
				LeaseDurationSeconds: ptr.To[int32](15),
				RenewTime:            func() *metav1.MicroTime { t := metav1.NewMicroTime(time.Now()); return &t }(),
			},
		},
	)
	manager := newLeadershipManager(nil, config.SchedulerConfig{LeaderElection: electionTiming})
	manager.elector.Store(&leaderElector{clientset: clientset, cfg: electionTiming, identity: "replica-a"})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := manager.ReleaseAfterDrain(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("released before the elector stopped: %v", err)
	}
	close(manager.runDone)
	if err := manager.ReleaseAfterDrain(context.Background()); err != nil {
		t.Fatalf("release after elector shutdown: %v", err)
	}
	lease, err := clientset.CoordinationV1().Leases(electionTiming.LeaseNamespace).Get(context.Background(), electionTiming.LeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read released lease: %v", err)
	}
	if got := ptr.Deref(lease.Spec.HolderIdentity, ""); got != "" {
		t.Fatalf("release retained holder identity %q", got)
	}
	if got := ptr.Deref(lease.Spec.LeaseDurationSeconds, 0); got != 1 {
		t.Fatalf("release did not shorten the lease: %v", got)
	}
}

func TestGracefulShutdownDoesNotReleaseAnotherHolder(t *testing.T) {
	clientset := fake.NewSimpleClientset(
		&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:      electionTiming.LeaseName,
				Namespace: electionTiming.LeaseNamespace,
			},
			Spec: coordinationv1.LeaseSpec{
				HolderIdentity:       ptr.To("another-leader"),
				LeaseDurationSeconds: ptr.To[int32](15),
				RenewTime:            func() *metav1.MicroTime { t := metav1.NewMicroTime(time.Now()); return &t }(),
			},
		},
	)
	if err := releaseLeaderLease(context.Background(), clientset, electionTiming, "replica-a"); err != nil {
		t.Fatalf("release with another holder: %v", err)
	}
	lease, err := clientset.CoordinationV1().Leases(electionTiming.LeaseNamespace).Get(context.Background(), electionTiming.LeaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read lease after skipped release: %v", err)
	}
	if got := ptr.Deref(lease.Spec.HolderIdentity, ""); got != "another-leader" {
		t.Fatalf("another leader's lease was changed: holder=%q", got)
	}
	if got := ptr.Deref(lease.Spec.LeaseDurationSeconds, 0); got != 15 {
		t.Fatalf("another leader's lease duration was shortened: %v", got)
	}
}

func TestGracefulShutdownDoesNotReleaseMissingLease(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	if err := releaseLeaderLease(context.Background(), clientset, electionTiming, "replica-a"); err != nil {
		t.Fatalf("release with no existing lease: %v", err)
	}
}

// Case C1: exactly one leader among two replicas competing for one Lease.
func TestElectionExactlyOneLeader(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	a := startRunner(t, clientset, "replica-a")
	b := startRunner(t, clientset, "replica-b")

	eventually(t, 5*time.Second, "one leader", func() bool {
		return a.state.Load().IsLeader() != b.state.Load().IsLeader()
	})
	eventually(t, 2*time.Second, "leader remains unique", func() bool {
		return a.state.Load().IsLeader() != b.state.Load().IsLeader()
	})
}

// Case C2: graceful leader loss (context cancel) — the standby takes over
// within the lease + retry budget, and the ex-leader's fencing callback runs.
func TestElectionFailoverAfterCancel(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	a := startRunner(t, clientset, "replica-a")
	b := startRunner(t, clientset, "replica-b")

	eventually(t, 5*time.Second, "one leader", func() bool {
		return a.state.Load().IsLeader() != b.state.Load().IsLeader()
	})

	leader, standby := a, b
	if b.state.Load().IsLeader() {
		leader, standby = b, a
	}

	leader.cancel()

	eventually(t, 5*time.Second, "ex-leader fencing callback", func() bool {
		return leader.stopped.Load() >= 1 && !leader.state.Load().IsLeader()
	})
	eventually(t, 5*time.Second, "standby takeover", func() bool {
		return standby.state.Load().IsLeader() && standby.started.Load() >= 1
	})
}

// leasePartitionReactor fails Lease updates from the armed holder,
// simulating an API partition. Register it BEFORE the elector starts —
// PrependReactor mutates the fake's reactor chain while the elector
// goroutine reads it (go test -race); arming later is race-free via the
// atomics.
func leasePartitionReactor(leaderID *atomic.Value, armed *atomic.Bool) func(ktesting.Action) (bool, runtime.Object, error) {
	return func(action ktesting.Action) (bool, runtime.Object, error) {
		if !armed.Load() {
			return false, nil, nil
		}
		lease, ok := action.(ktesting.UpdateAction).GetObject().(*coordinationv1.Lease)
		if !ok || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != leaderID.Load().(string) {
			return false, nil, nil
		}
		return true, nil, errors.New("apiserver unreachable (simulated partition)")
	}
}

// Case C3: fencing under renewal failure — when the leader can no longer
// renew the Lease (partition equivalent), it must call OnStoppedLeading
// within renew_deadline and the standby must take over. No dual-primary
// window: the standby only starts after the Lease actually expires.
func TestElectionFencingOnRenewFailure(t *testing.T) {
	clientset := fake.NewSimpleClientset()
	var leaderID atomic.Value
	var partitionArmed atomic.Bool
	clientset.PrependReactor("update", "leases", leasePartitionReactor(&leaderID, &partitionArmed))
	a := startRunner(t, clientset, "replica-a")
	b := startRunner(t, clientset, "replica-b")

	eventually(t, 5*time.Second, "one leader", func() bool {
		return a.state.Load().IsLeader() != b.state.Load().IsLeader()
	})

	leader, standby := a, b
	id := "replica-a"
	if b.state.Load().IsLeader() {
		leader, standby = b, a
		id = "replica-b"
	}

	// Simulate a partition: Lease updates by the current holder now fail.
	leaderID.Store(id)
	partitionArmed.Store(true)

	eventually(t, 5*time.Second, "ex-leader stops serving within renew_deadline", func() bool {
		return leader.stopped.Load() >= 1 && !leader.state.Load().IsLeader()
	})
	eventually(t, 5*time.Second, "standby takes over after expiry", func() bool {
		return standby.state.Load().IsLeader()
	})
}

// Case C3-bis: callback ordering — the ex-leader's OnStoppedLeading must fire
// before the standby's OnStartedLeading. This is the callback-level proof of
// the no-dual-primary window.
func TestElectionCallbackOrderNoDualPrimary(t *testing.T) {
	type event struct {
		kind string
		id   string
	}
	var mu sync.Mutex
	var seq []event
	record := func(kind, id string) {
		mu.Lock()
		seq = append(seq, event{kind: kind, id: id})
		mu.Unlock()
	}

	clientset := fake.NewSimpleClientset()
	var leaderID atomic.Value
	var partitionArmed atomic.Bool
	clientset.PrependReactor("update", "leases", leasePartitionReactor(&leaderID, &partitionArmed))
	start := func(id string) *atomic.Pointer[leadershipSnapshot] {
		state := &atomic.Pointer[leadershipSnapshot]{}
		state.Store(newLeadershipSnapshot(30 * time.Second))
		ctx, cancel := context.WithCancel(context.Background())
		runner := newLeaderElector(nil, electionTiming, clientset, id,
			func(context.Context) error {
				state.Store(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{Epoch: 1, Token: "token-1"}))
				record("start", id)
				return nil
			},
			func() {
				state.Store(newLeadershipSnapshot(30 * time.Second))
				record("stop", id)
			},
		)
		go func() { _ = runner.Run(ctx) }()
		t.Cleanup(cancel)
		return state
	}

	a := start("replica-a")
	b := start("replica-b")

	eventually(t, 5*time.Second, "one leader", func() bool {
		return a.Load().IsLeader() != b.Load().IsLeader()
	})

	mu.Lock()
	var firstStart, lastStop, takeOver int = -1, -1, -1
	for i, e := range seq {
		switch {
		case e.kind == "start" && firstStart == -1:
			firstStart = i
		case e.kind == "stop":
			lastStop = i
		case e.kind == "start" && i > firstStart:
			takeOver = i
		}
	}
	mu.Unlock()

	// Force a loss with the same renew-failure partition as C3 (reactor
	// registered above, armed here — race-free).
	id := "replica-a"
	if b.Load().IsLeader() {
		id = "replica-b"
	}
	leaderID.Store(id)
	partitionArmed.Store(true)

	eventually(t, 5*time.Second, "stop then takeover ordering", func() bool {
		mu.Lock()
		defer mu.Unlock()
		lastStop, takeOver = -1, -1
		for i, e := range seq {
			if e.kind == "stop" {
				lastStop = i
			}
			if e.kind == "start" && i != firstStart {
				takeOver = i
			}
		}
		return lastStop != -1 && takeOver != -1
	})

	mu.Lock()
	defer mu.Unlock()
	if lastStop >= takeOver {
		t.Fatalf("dual-primary window: OnStoppedLeading (idx %d) must precede takeover OnStartedLeading (idx %d); seq=%v", lastStop, takeOver, seq)
	}
}
