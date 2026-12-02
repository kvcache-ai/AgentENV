package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentenv/services/shared/config"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
	"k8s.io/client-go/kubernetes/fake"
)

// A node sends heartbeats from its start, before its pod passes the readiness
// probe. Its endpoint is in the EndpointSlice by then, with serving false.
// Discovery must hand that to the registry, so the scheduler can tell this
// heartbeat (the node only has to wait) from the heartbeat of a node that no
// EndpointSlice names (the node ID is wrong).
func TestDiscoveryTellsNotServingNodeFromUnknownNode(t *testing.T) {
	slice := discoveryReadyFixture()
	slice.Endpoints[0].Conditions.Serving = boolPtr(false)
	clientset := fake.NewSimpleClientset(slice)
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)
	ready := make(chan struct{})

	d, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		config.SchedulerDiscoveryKubernetesConfig{
			Namespace:   "default",
			ServiceName: "agentenv-nodes",
			Port:        8000,
		},
		registry,
		clientset,
		ready,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = d.Run(ctx) }()

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("discovery never became ready")
	}

	if got := len(registry.Snapshot(true)); got != 0 {
		t.Fatalf("a node that does not serve must stay out of the node list, got %d nodes", got)
	}
	_, _, err = registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ServiceInstanceId: "svc-a",
	}, time.Unix(100, 0))
	if !errors.Is(err, ErrNodeNotServing) {
		t.Fatalf("expected ErrNodeNotServing for the pod in the EndpointSlice, got %v", err)
	}
	_, _, err = registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-b",
		ServiceInstanceId: "svc-b",
	}, time.Unix(100, 0))
	if !errors.Is(err, ErrNodeNotInRegistry) {
		t.Fatalf("expected ErrNodeNotInRegistry for a pod that no EndpointSlice names, got %v", err)
	}
}
