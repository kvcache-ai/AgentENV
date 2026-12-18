package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type blockingReconcileStore struct {
	inner    *InMemoryBindingStore
	mu       sync.Mutex
	blocking bool
	entered  chan struct{}
	release  chan struct{}
}

func (s *blockingReconcileStore) Get(sandboxID string, now time.Time) (Node, bool, error) {
	return s.inner.Get(sandboxID, now)
}

func (s *blockingReconcileStore) Record(sandboxID string, node Node, now time.Time) error {
	return s.inner.Record(sandboxID, node, now)
}

func (s *blockingReconcileStore) ReconcileNode(node Node, sandboxIDs []string, now time.Time) error {
	s.mu.Lock()
	if !s.blocking {
		s.blocking = true
		s.mu.Unlock()
		close(s.entered)
		<-s.release
	} else {
		s.mu.Unlock()
	}
	return s.inner.ReconcileNode(node, sandboxIDs, now)
}

func heartbeatRequest(sandboxIDs ...string) *schedulerv1.HeartbeatRequest {
	return &schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-a",
		SandboxIds:        sandboxIDs,
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}
}

func newBlockingReconcileService() (*Service, *AtomicNodeRegistry, *blockingReconcileStore) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, defaultObservedReportTTL)
	store := &blockingReconcileStore{
		inner:   NewInMemoryBindingStore(defaultObservedReportTTL),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	return NewService(zap.NewNop(), registry, NewStrategy("round_robin"), store), registry, store
}

func TestHeartbeatReconcileDoesNotRemoveNewerBindings(t *testing.T) {
	service, _, store := newBlockingReconcileService()

	olderDone := make(chan error, 1)
	go func() {
		_, err := service.Heartbeat(context.Background(), heartbeatRequest("sbx-old"))
		olderDone <- err
	}()
	<-store.entered

	newerDone := make(chan error, 1)
	go func() {
		_, err := service.Heartbeat(context.Background(), heartbeatRequest("sbx-old", "sbx-new"))
		newerDone <- err
	}()
	var newerErr error
	newerFinished := false
	select {
	case newerErr = <-newerDone:
		newerFinished = true
	case <-time.After(100 * time.Millisecond):
	}
	close(store.release)

	if err := <-olderDone; err != nil {
		t.Fatalf("older heartbeat failed: %v", err)
	}
	if !newerFinished {
		newerErr = <-newerDone
	}
	if newerErr != nil {
		t.Fatalf("newer heartbeat failed: %v", newerErr)
	}
	if _, ok, err := store.inner.Get("sbx-new", time.Now()); err != nil || !ok {
		t.Fatalf("newer heartbeat binding missing after older reconcile: ok=%v err=%v", ok, err)
	}
}

func TestUnregisterDoesNotRaceWithHeartbeatReconcile(t *testing.T) {
	service, _, store := newBlockingReconcileService()

	heartbeatDone := make(chan error, 1)
	go func() {
		_, err := service.Heartbeat(context.Background(), heartbeatRequest("sbx-1"))
		heartbeatDone <- err
	}()
	<-store.entered

	unregisterDone := make(chan error, 1)
	go func() {
		_, err := service.UnregisterNode(context.Background(), &schedulerv1.UnregisterNodeRequest{
			NodeId:            "node-a",
			ServiceInstanceId: "svc-a",
		})
		unregisterDone <- err
	}()
	var unregisterErr error
	unregisterFinished := false
	select {
	case unregisterErr = <-unregisterDone:
		unregisterFinished = true
	case <-time.After(100 * time.Millisecond):
	}
	close(store.release)

	if err := <-heartbeatDone; err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}
	if !unregisterFinished {
		unregisterErr = <-unregisterDone
	}
	if unregisterErr != nil {
		t.Fatalf("unregister failed: %v", unregisterErr)
	}
	if _, ok, err := store.inner.Get("sbx-1", time.Now()); err != nil || ok {
		t.Fatalf("binding resurrected after unregister: ok=%v err=%v", ok, err)
	}
	if _, err := service.GetNode(context.Background(), &schedulerv1.GetNodeRequest{NodeId: "node-a"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected node-a to remain unregistered, got %v", err)
	}
}
