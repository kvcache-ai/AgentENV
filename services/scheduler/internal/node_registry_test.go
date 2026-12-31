package scheduler

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
)

func TestRandomHealthyNodeFiltersBeforeSampling(t *testing.T) {
	now := time.Unix(1000, 0)
	registry := NewAtomicNodeRegistry(nil, time.Minute)
	registry.Set([]Node{{ID: "a"}, {ID: "b"}, {ID: "d"}}, []Node{{ID: "c"}})
	eligible := func(nodeID string, observed bool) bool {
		return observed && nodeID != "d"
	}
	report := func(id string, status schedulerv1.NodeStatus, at time.Time) {
		t.Helper()
		req := heartbeatFor(id, "instance")
		req.Snapshot = &schedulerv1.NodeSnapshot{Status: status}
		if _, _, err := registry.Heartbeat(req, at); err != nil {
			t.Fatal(err)
		}
	}

	// b has no report and the filter excludes d even though it reported.
	// Only c has an eligible fresh report, but discovery marks it as draining.
	report("a", statusDraining, now.Add(-2*time.Minute))
	report("c", statusReady, now)
	report("d", statusReady, now)
	if node, ok := registry.RandomHealthyNode(now, false, eligible); ok {
		t.Fatalf("selected %q without an eligible active node", node.ID)
	}
	if node, ok := registry.RandomHealthyNode(now, true, eligible); !ok || node.ID != "c" {
		t.Fatalf("expected draining fallback c, got %q, ok=%v", node.ID, ok)
	}
	if node, ok := registry.RandomHealthyNode(now, true, func(string, bool) bool { return false }); ok {
		t.Fatalf("selected %q despite rejecting all nodes", node.ID)
	}

	// The active node must win over drains both before and after it in ID order.
	report("a", statusDraining, now)
	report("b", statusReady, now)
	allocs := testing.AllocsPerRun(100, func() {
		node, ok := registry.RandomHealthyNode(now, true, eligible)
		if !ok || node.ID != "b" {
			t.Fatalf("expected active node b, got %q, ok=%v", node.ID, ok)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected allocation-free node selection, got %v allocations", allocs)
	}
}

func TestListObservedFiltersByCluster(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}, {ID: "node-b", Endpoint: "http://node-b"}}, 30*time.Second)
	now := time.Unix(100, 0)

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, now)
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-b",
		ClusterId:         "cluster-b",
		ServiceInstanceId: "svc-b",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, now)

	nodes := registry.ListObserved("cluster-a", now)
	if len(nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(nodes))
	}
	if got := nodes[0].GetNodeId(); got != "node-a" {
		t.Fatalf("expected node-a, got %s", got)
	}
}

func TestNodeRegistryHeartbeatRejectsUnknownNode(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)

	_, _, err := registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
	}, time.Unix(100, 0))
	if !errors.Is(err, ErrNodeNotInRegistry) {
		t.Fatalf("expected ErrNodeNotInRegistry, got %v", err)
	}
}

func TestObservedStatusChangedAt(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, time.Second)
	start := time.Unix(100, 0)
	req := &schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: statusReady},
	}
	report := func(offset int) {
		t.Helper()
		if _, _, err := registry.Heartbeat(req, start.Add(time.Duration(offset)*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}
	check := func(offset int, want schedulerv1.NodeStatus, since int) {
		t.Helper()
		node, ok := registry.GetObserved("node-a", "cluster-a", start.Add(time.Duration(offset)*time.Millisecond))
		snap := node.GetSnapshot()
		if !ok || snap.GetStatus() != want || snap.GetStatusChangedAtUnixMs() != start.UnixMilli()+int64(since) {
			t.Fatalf("at +%dms got %v, want %v since +%dms", offset, snap, want, since)
		}
	}
	// An older runtime omits the timestamp. Use its first observation.
	report(0)
	report(100)
	check(100, statusReady, 0)
	req.Snapshot.Status = statusDraining
	req.Snapshot.StatusChangedAtUnixMs = start.UnixMilli() + 150
	report(200)
	check(200, statusDraining, 150)
	check(1200, statusDraining, 150)
	check(1201, schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY, 1200)
	check(2000, schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY, 1200)
	report(2100)
	report(2200)
	check(2200, statusDraining, 2100)
	// A gap also counts when there was no intervening read.
	report(3500)
	check(3500, statusDraining, 3500)
	req.ServiceInstanceId = "svc-b"
	req.Snapshot.StatusChangedAtUnixMs = start.UnixMilli() + 3550
	report(3600)
	check(3600, statusDraining, 3550)
	// Expiring a report that was already unhealthy is not a transition.
	req.Snapshot.Status = schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY
	req.Snapshot.StatusChangedAtUnixMs = start.UnixMilli() + 3650
	report(3700)
	check(4800, schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY, 3650)
}

func TestDiscoveryStatusChangedAt(t *testing.T) {
	nodes := []Node{{ID: "node-a"}}
	registry := NewAtomicNodeRegistry(nodes, time.Minute)
	req := &schedulerv1.HeartbeatRequest{
		NodeId:   "node-a",
		Snapshot: &schedulerv1.NodeSnapshot{Status: statusReady, StatusChangedAtUnixMs: 1234},
	}
	registry.Heartbeat(req, time.Now())
	before := time.Now().UnixMilli()
	registry.Set(nil, nodes)
	drainedAt := registry.ListObserved("", time.Now())[0].GetSnapshot().GetStatusChangedAtUnixMs()
	if drainedAt < before || drainedAt > time.Now().UnixMilli() {
		t.Fatalf("unexpected discovery drain timestamp %d", drainedAt)
	}
	registry.Set(nil, nodes)
	for _, state := range []schedulerv1.NodeStatus{statusDraining, statusReady} {
		req.Snapshot.Status = state
		registry.Heartbeat(req, time.Now())
		snap := registry.ListObserved("", time.Now())[0].GetSnapshot()
		if snap.GetStatus() != statusDraining || snap.GetStatusChangedAtUnixMs() != drainedAt {
			t.Fatalf("discovery drain was overwritten by %v: %v", state, snap)
		}
	}
	before = time.Now().UnixMilli()
	registry.Set(nodes, nil)
	snap := registry.ListObserved("", time.Now())[0].GetSnapshot()
	if snap.GetStatus() != statusReady || snap.GetStatusChangedAtUnixMs() < before || snap.GetStatusChangedAtUnixMs() > time.Now().UnixMilli() {
		t.Fatalf("unexpected status after discovery recovery: %v", snap)
	}
}

func TestObservedNodeUsesLatestKnownEndpoint(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	now := time.Unix(100, 0)

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, now)

	registry.Set([]Node{{ID: "node-a", Endpoint: "http://node-a-new"}}, nil)

	node, ok := registry.GetObserved("node-a", "cluster-a", now)
	if !ok {
		t.Fatal("expected observed node")
	}
	if got := node.GetEndpoint(); got != "http://node-a-new" {
		t.Fatalf("expected updated endpoint %q, got %q", "http://node-a-new", got)
	}
}

func TestHeartbeatStoresP2PEndpointForPeerListing(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	now := time.Unix(100, 0)
	endpoint := &schedulerv1.P2PEndpoint{
		Backend: "iroh",
		Address: `{"id":"node-id"}`,
	}

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       endpoint,
	}, now)

	peers := registry.ListP2pPeers("cluster-a", "iroh", "", now)
	if len(peers) != 1 {
		t.Fatalf("expected one P2P peer, got %d", len(peers))
	}
	got := peers[0].GetEndpoint()
	if got.GetBackend() != endpoint.GetBackend() || got.GetAddress() != endpoint.GetAddress() {
		t.Fatalf("unexpected P2P endpoint: %+v", got)
	}

	node, ok := registry.GetObserved("node-a", "cluster-a", now)
	if !ok {
		t.Fatal("expected observed node")
	}
	if node.ProtoReflect().Descriptor().Fields().ByName("p2p_endpoint") != nil {
		t.Fatal("ObservedNode must not expose p2p_endpoint")
	}
}

func TestUnregisterRemovesP2PEndpointPeer(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	now := time.Unix(100, 0)

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "iroh", Address: `{"id":"node-id"}`},
	}, now)
	if err := registry.UnregisterObserved("node-a", "svc-a"); err != nil {
		t.Fatalf("unregister: %v", err)
	}

	if nodes := registry.ListP2pPeers("cluster-a", "iroh", "", now); len(nodes) != 0 {
		t.Fatalf("expected no observed P2P peers after unregister, got %d", len(nodes))
	}
}

func TestListP2pPeersReturnsOnlyReadyMatchingPeers(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
		{ID: "node-c", Endpoint: "http://node-c"},
	}, defaultObservedReportTTL)
	now := time.Unix(100, 0)

	for _, nodeID := range []string{"node-a", "node-b"} {
		registry.Heartbeat(&schedulerv1.HeartbeatRequest{
			NodeId:            nodeID,
			ClusterId:         "cluster-1",
			ServiceInstanceId: "svc-" + nodeID,
			Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
			P2PEndpoint: &schedulerv1.P2PEndpoint{
				Backend: "iroh",
				Address: nodeID + "-iroh-endpoint",
			},
		}, now)
	}
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-c",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-node-c",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "other", Address: "node-c-other-endpoint"},
	}, now)

	peers := registry.ListP2pPeers("cluster-1", "iroh", "node-a", now)
	if len(peers) != 1 {
		t.Fatalf("expected 1 peer, got %d", len(peers))
	}
	if got := peers[0].GetNodeId(); got != "node-b" {
		t.Fatalf("expected node-b, got %s", got)
	}
	if got := peers[0].GetEndpoint().GetAddress(); got != "node-b-iroh-endpoint" {
		t.Fatalf("unexpected endpoint: %s", got)
	}
}

func TestFilterP2pPeersStopsAfterEnoughMatches(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-b", Endpoint: "http://node-b"}}, defaultObservedReportTTL)
	now := time.Unix(100, 0)
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-b",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-node-b",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "iroh", Address: "node-b-iroh-endpoint"},
	}, now)

	visited := 0
	nodeIDs := func(yield func(string) bool) {
		for _, id := range []string{"stale", "node-b", "later"} {
			visited++
			if !yield(id) {
				return
			}
		}
	}
	peers := registry.FilterP2pPeers("cluster-1", "iroh", nodeIDs, 1, "", now)
	if len(peers) != 1 || peers[0].GetNodeId() != "node-b" || visited != 2 {
		t.Fatalf("got %v after visiting %d candidates, want node-b after 2", peers, visited)
	}
	if peers := registry.FilterP2pPeers("cluster-1", "iroh", nil, 1, "", now); len(peers) != 0 {
		t.Fatalf("empty candidates returned unindexed peers: %v", peers)
	}
}

func TestP2pEligibilitySharesObservedStatusDerivation(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-ready", Endpoint: "http://node-ready"},
		{ID: "node-expired", Endpoint: "http://node-expired"},
		{ID: "node-unspecified", Endpoint: "http://node-unspecified"},
	}, defaultObservedReportTTL)
	registry.Set(
		[]Node{
			{ID: "node-ready", Endpoint: "http://node-ready"},
			{ID: "node-expired", Endpoint: "http://node-expired"},
			{ID: "node-unspecified", Endpoint: "http://node-unspecified"},
		},
		[]Node{{ID: "node-lingering", Endpoint: "http://node-lingering"}},
	)
	start := time.Unix(100, 0)
	for _, item := range []struct {
		id     string
		status schedulerv1.NodeStatus
	}{
		{id: "node-ready", status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		{id: "node-expired", status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		{id: "node-unspecified", status: schedulerv1.NodeStatus_NODE_STATUS_UNSPECIFIED},
		{id: "node-lingering", status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	} {
		registry.Heartbeat(&schedulerv1.HeartbeatRequest{
			NodeId:            item.id,
			ClusterId:         "cluster-1",
			ServiceInstanceId: "svc-" + item.id,
			Snapshot:          &schedulerv1.NodeSnapshot{Status: item.status},
			P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "iroh", Address: item.id + "-iroh-endpoint"},
		}, start)
	}
	registry.mu.Lock()
	expired := registry.observed["node-expired"]
	expired.reportTTL = time.Second
	registry.observed["node-expired"] = expired
	registry.mu.Unlock()

	now := start.Add(2 * time.Second)
	peers := registry.ListP2pPeers("cluster-1", "iroh", "", now)
	if len(peers) != 1 || peers[0].GetNodeId() != "node-ready" {
		t.Fatalf("expected only node-ready peer, got %v", peers)
	}

	visited := 0
	nodeIDs := func(yield func(string) bool) {
		for _, id := range []string{"node-expired", "node-lingering", "node-unspecified", "node-ready", "later"} {
			visited++
			if !yield(id) {
				return
			}
		}
	}
	filtered := registry.FilterP2pPeers("cluster-1", "iroh", nodeIDs, 1, "", now)
	if len(filtered) != 1 || filtered[0].GetNodeId() != "node-ready" || visited != 4 {
		t.Fatalf("got %v after visiting %d candidates, want node-ready after 4", filtered, visited)
	}

	statuses := map[string]schedulerv1.NodeStatus{}
	for _, node := range registry.ListObserved("cluster-1", now) {
		statuses[node.GetNodeId()] = node.GetSnapshot().GetStatus()
	}
	if statuses["node-ready"] != schedulerv1.NodeStatus_NODE_STATUS_READY ||
		statuses["node-lingering"] != schedulerv1.NodeStatus_NODE_STATUS_LINGERING ||
		statuses["node-expired"] != schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY ||
		statuses["node-unspecified"] != schedulerv1.NodeStatus_NODE_STATUS_CONNECTING {
		t.Fatalf("unexpected derived statuses: %v", statuses)
	}
}

func TestListP2pPeersDropsExpiredAndUnregisteredNodes(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, time.Second)
	start := time.Unix(100, 0)
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "iroh", Address: "node-a-iroh-endpoint"},
	}, start)
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-b",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-b",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "iroh", Address: "node-b-iroh-endpoint"},
	}, start)
	if err := registry.UnregisterObserved("node-b", "svc-b"); err != nil {
		t.Fatalf("unregister node-b: %v", err)
	}

	peers := registry.ListP2pPeers("cluster-1", "iroh", "", start.Add(2*time.Second))
	if len(peers) != 0 {
		t.Fatalf("expected no peers after ttl/unregister filtering, got %d", len(peers))
	}
}

func TestListObservedReturnsEmptySliceWhenNoNodes(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)
	nodes := registry.ListObserved("", time.Now())
	if len(nodes) != 0 {
		t.Fatalf("expected empty slice, got %d nodes", len(nodes))
	}
}

func TestListObservedReturnsEmptySliceWhenClusterFilterMatchesNothing(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	now := time.Unix(100, 0)

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, now)

	nodes := registry.ListObserved("cluster-z", now)
	if len(nodes) != 0 {
		t.Fatalf("expected 0 nodes for unknown cluster, got %d", len(nodes))
	}
}

func TestListObservedBecomesUnhealthyAfterTTL(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, time.Second)
	start := time.Unix(100, 0)

	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, start)

	nodes := registry.ListObserved("", start.Add(2*time.Second))
	if len(nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(nodes))
	}
	if got := nodes[0].GetSnapshot().GetStatus(); got != schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY {
		t.Fatalf("expected UNHEALTHY via ListObserved, got %v", got)
	}
}

func TestLingeringNodeBecomesUnhealthyAfterTTL(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, time.Second)
	start := time.Unix(100, 0)

	registry.Set(nil, []Node{{ID: "node-a", Endpoint: "http://node-a"}})
	registry.Heartbeat(&schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-a",
		ServiceInstanceId: "svc-a",
		Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
	}, start)

	// Within TTL: no_schedule
	node, ok := registry.GetObserved("node-a", "", start)
	if !ok {
		t.Fatal("expected observed node")
	}
	if got := node.GetSnapshot().GetStatus(); got != schedulerv1.NodeStatus_NODE_STATUS_LINGERING {
		t.Fatalf("expected NO_SCHEDULE within TTL, got %v", got)
	}

	// After TTL: unhealthy overrides no_schedule
	node, ok = registry.GetObserved("node-a", "", start.Add(2*time.Second))
	if !ok {
		t.Fatal("expected observed node")
	}
	if got := node.GetSnapshot().GetStatus(); got != schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY {
		t.Fatalf("expected UNHEALTHY after TTL, got %v", got)
	}
}

func heartbeatWithConfig(t *testing.T, registry *AtomicNodeRegistry, nodeID, clusterID, svcID, cpuJSON string) string {
	t.Helper()
	_, cpuConfigJSON, err := registry.Heartbeat(
		&schedulerv1.HeartbeatRequest{
			NodeId:            nodeID,
			ClusterId:         clusterID,
			ServiceInstanceId: svcID,
			MachineInfo:       &schedulerv1.MachineInfo{CpuConfigJson: cpuJSON},
		},
		time.Unix(100, 0),
	)
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	return cpuConfigJSON
}

func heartbeatWithConfigAndRequest(t *testing.T, registry *AtomicNodeRegistry, nodeID, clusterID, svcID, cpuJSON string) (string, bool) {
	t.Helper()
	req := &schedulerv1.HeartbeatRequest{
		NodeId:            nodeID,
		ClusterId:         clusterID,
		ServiceInstanceId: svcID,
		MachineInfo:       &schedulerv1.MachineInfo{CpuConfigJson: cpuJSON},
	}
	now := time.Unix(100, 0)
	_, cpuConfigJSON, requestCPUConfig, applied, err := registry.Ingest(req, now, now, true, true)
	if err != nil || !applied {
		t.Fatalf("heartbeat ingest: applied=%v err=%v", applied, err)
	}
	return cpuConfigJSON, requestCPUConfig
}

func TestHeartbeatReturnsCpuIntersectionForSingleNode(t *testing.T) {
	cfg := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xFF)}},
	}}, nil)

	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)

	result := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", cfg)
	if result == "" {
		t.Fatal("single-node cluster: expected intersection in response, got empty")
	}
	// Intersection of one config is the config itself.
	var got cpuConfig
	if err := json.Unmarshal([]byte(result), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.CpuidModifiers[0].Modifiers[0].Bitmap != bm32(0xFF) {
		t.Errorf("want %s, got %s", bm32(0xFF), got.CpuidModifiers[0].Modifiers[0].Bitmap)
	}
}

func TestHeartbeatWithholdsCpuIntersectionUntilAllNodesReady(t *testing.T) {
	cfg := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xFF)}},
	}}, nil)

	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, 30*time.Second)

	// Both nodes observed without CPU config so the cluster size is known.
	heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", "")
	heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", "")

	// node-a reports config but node-b has none yet: intersection not computable.
	result := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", cfg)
	if result != "" {
		t.Errorf("heartbeat before all observed nodes have configs: expected empty, got non-empty")
	}
}

func TestHeartbeatDeliversIntersectionExactlyOncePerNode(t *testing.T) {
	cfgA := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xFF)}},
	}}, nil)
	cfgB := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0x0F)}},
	}}, nil)

	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, 30*time.Second)

	// Seed both nodes without CPU config so the cluster size is known.
	heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", "")
	heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", "")

	// node-a reports config: node-b still has none, intersection not computable.
	if r := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", cfgA); r != "" {
		t.Errorf("node-a 1st heartbeat: expected empty, got non-empty")
	}

	// node-b reports: triggers intersection, node-b gets it immediately.
	resultB := heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", cfgB)
	if resultB == "" {
		t.Fatal("node-b heartbeat: expected intersection, got empty")
	}

	// node-a second heartbeat (no config): should now receive the intersection.
	resultA2 := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", "")
	if resultA2 == "" {
		t.Fatal("node-a 2nd heartbeat: expected intersection, got empty")
	}

	// node-a third heartbeat: already delivered, must be empty.
	if r := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", ""); r != "" {
		t.Errorf("node-a 3rd heartbeat: intersection already sent, expected empty, got non-empty")
	}
	// node-b second heartbeat: already delivered, must be empty.
	if r := heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", ""); r != "" {
		t.Errorf("node-b 2nd heartbeat: intersection already sent, expected empty, got non-empty")
	}

	// Verify the intersection value is the bitwise AND of both configs.
	var result cpuConfig
	if err := json.Unmarshal([]byte(resultA2), &result); err != nil {
		t.Fatalf("unmarshal intersection: %v", err)
	}
	want := bm32(0xFF & 0x0F)
	got := result.CpuidModifiers[0].Modifiers[0].Bitmap
	if got != want {
		t.Errorf("intersection eax: want %s, got %s", want, got)
	}
}

// intersectionOfAll returns the intersection over one configuration per node.
// The registry must deliver the same text, although it parses each distinct
// configuration once.
func intersectionOfAll(t *testing.T, jsons ...string) string {
	t.Helper()
	want, err := IntersectCpuConfigs(jsons)
	if err != nil {
		t.Fatalf("IntersectCpuConfigs: %v", err)
	}
	return want
}

// leftAndRightCpuConfigs returns two configurations whose bitmaps do not
// contain each other, so each one alone and their intersection give three
// different results.
func leftAndRightCpuConfigs() (string, string) {
	leaf := func(bitmap uint32) string {
		return buildConfig(nil, []cpuidModifier{{
			Leaf: "0x1", Subleaf: "0x0",
			Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(bitmap)}},
		}}, nil)
	}
	return leaf(0b0011), leaf(0b0110)
}

func TestCpuIntersectionCountsEachNodeOfASharedConfig(t *testing.T) {
	left, right := leftAndRightCpuConfigs()
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
		{ID: "node-c", Endpoint: "http://node-c"},
	}, defaultObservedReportTTL)

	heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left)
	heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", left)
	if got, want := heartbeatWithConfig(t, registry, "node-c", "cluster-1", "svc-c", right), intersectionOfAll(t, left, left, right); got != want {
		t.Fatalf("two nodes share a config: want %q, got %q", want, got)
	}

	if err := registry.UnregisterObserved("node-b", "svc-b"); err != nil {
		t.Fatalf("unregister node-b: %v", err)
	}
	if got, want := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left), intersectionOfAll(t, left, right); got != want {
		t.Fatalf("one of two nodes with a shared config unregistered: want %q, got %q", want, got)
	}

	if err := registry.UnregisterObserved("node-c", "svc-c"); err != nil {
		t.Fatalf("unregister node-c: %v", err)
	}
	if got, want := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left), intersectionOfAll(t, left); got != want {
		t.Fatalf("the only node with a config unregistered: want %q, got %q", want, got)
	}

	heartbeatWithConfig(t, registry, "node-c", "cluster-1", "svc-c", right)
	if got, want := heartbeatWithConfig(t, registry, "node-c", "cluster-1", "svc-c", left), intersectionOfAll(t, left, left); got != want {
		t.Fatalf("the only node with a config changed it: want %q, got %q", want, got)
	}
}

func TestCpuIntersectionDropsConfigOfNodeThatLeavesCluster(t *testing.T) {
	left, right := leftAndRightCpuConfigs()
	nodes := []Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
		{ID: "node-c", Endpoint: "http://node-c"},
	}
	registry := NewAtomicNodeRegistry(nodes, defaultObservedReportTTL)
	wantLeft := intersectionOfAll(t, left)
	wantShared := intersectionOfAll(t, left, right)
	heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left)
	if got := heartbeatWithConfig(t, registry, "node-c", "cluster-1", "svc-c", right); got != wantShared {
		t.Fatalf("node-c before restart: want %q, got %q", wantShared, got)
	}
	if got := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left); got != wantShared {
		t.Fatalf("source before restart: want %q, got %q", wantShared, got)
	}
	if got := heartbeatWithConfig(t, registry, "node-b", "cluster-2", "svc-b", left); got != wantLeft {
		t.Fatalf("destination before restart: want %q, got %q", wantLeft, got)
	}

	// The old observation is still present when node-c restarts in cluster-2.
	if got := heartbeatWithConfig(t, registry, "node-c", "cluster-2", "svc-c-restarted", right); got != wantShared {
		t.Errorf("restarted node: want %q, got %q", wantShared, got)
	}
	if got := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left); got != wantLeft {
		t.Errorf("source after restart: want %q, got %q", wantLeft, got)
	}
	if got := heartbeatWithConfig(t, registry, "node-b", "cluster-2", "svc-b", left); got != wantShared {
		t.Errorf("destination after restart: want %q, got %q", wantShared, got)
	}
	if got := heartbeatWithConfig(t, registry, "node-c", "cluster-2", "svc-c-restarted", right); got != "" {
		t.Errorf("restarted node received the intersection twice: %q", got)
	}

	heartbeatWithConfig(t, registry, "node-c", "cluster-1", "svc-c-restarted-again", right)
	registry.Set(nodes[:2], nil)
	if got := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", left); got != wantLeft {
		t.Fatalf("discovery dropped the only node with a config: want %q, got %q", wantLeft, got)
	}
}

func TestCpuIntersectionAllocationsDoNotGrowWithNodesThatShareAConfig(t *testing.T) {
	cpuConfigJSON := hostCpuConfig(t, 0)
	measure := func(nodeCount int) float64 {
		registry := registryWithReportedNodes(t, nodeCount, func(int) string { return cpuConfigJSON })
		return testing.AllocsPerRun(10, func() {
			restartRuntime(t, registry, cpuConfigJSON)
		})
	}
	const few, many = 8, 264
	// Parsing one more configuration takes about a thousand allocations. The
	// JSON buffer pools add a few dozen to a whole run under the race detector.
	if perNode := (measure(many) - measure(few)) / (many - few); perNode >= 1 {
		t.Fatalf("each node that shares a CPU config added %.1f allocations to a runtime restart, want less than 1", perNode)
	}
}

func TestMultiClusterCpuIntersectionsAreIndependent(t *testing.T) {
	// cluster-x has nodes with bitmaps 0xFF and 0x0F → intersection 0x0F.
	// cluster-y has a single node with bitmap 0xF0 → intersection 0xF0.
	// Neither cluster's intersection should bleed into the other.
	cfgX1 := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xFF)}},
	}}, nil)
	cfgX2 := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0x0F)}},
	}}, nil)
	cfgY := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xF0)}},
	}}, nil)

	registry := NewAtomicNodeRegistry([]Node{
		{ID: "x1", Endpoint: "http://x1"},
		{ID: "x2", Endpoint: "http://x2"},
		{ID: "y1", Endpoint: "http://y1"},
	}, 30*time.Second)

	// Seed without configs so cluster sizes are known before any config arrives.
	heartbeatWithConfig(t, registry, "x1", "cluster-x", "svc-x1", "")
	heartbeatWithConfig(t, registry, "x2", "cluster-x", "svc-x2", "")
	heartbeatWithConfig(t, registry, "y1", "cluster-y", "svc-y1", "")

	// x1 and x2 report configs; x2's heartbeat triggers the cluster-x intersection.
	heartbeatWithConfig(t, registry, "x1", "cluster-x", "svc-x1", cfgX1)
	heartbeatWithConfig(t, registry, "x2", "cluster-x", "svc-x2", cfgX2)

	// y1 reports its config; single-node cluster, gets its own config back.
	resultY := heartbeatWithConfig(t, registry, "y1", "cluster-y", "svc-y1", cfgY)
	if resultY == "" {
		t.Fatal("cluster-y single node: expected intersection, got empty")
	}

	// Collect the cluster-x intersection (delivered on the next heartbeat for x1).
	resultX := heartbeatWithConfig(t, registry, "x1", "cluster-x", "svc-x1", "")
	if resultX == "" {
		t.Fatal("cluster-x x1: expected intersection, got empty")
	}

	// cluster-x intersection must be 0xFF & 0x0F = 0x0F.
	var ix cpuConfig
	if err := json.Unmarshal([]byte(resultX), &ix); err != nil {
		t.Fatalf("unmarshal cluster-x intersection: %v", err)
	}
	if got, want := ix.CpuidModifiers[0].Modifiers[0].Bitmap, bm32(0xFF&0x0F); got != want {
		t.Errorf("cluster-x eax: want %s, got %s", want, got)
	}

	// cluster-y intersection must be 0xF0 (unaffected by cluster-x nodes).
	var iy cpuConfig
	if err := json.Unmarshal([]byte(resultY), &iy); err != nil {
		t.Fatalf("unmarshal cluster-y intersection: %v", err)
	}
	if got, want := iy.CpuidModifiers[0].Modifiers[0].Bitmap, bm32(0xF0); got != want {
		t.Errorf("cluster-y eax: want %s, got %s", want, got)
	}

	// cluster-x nodes must not receive cluster-y's intersection and vice versa:
	// subsequent heartbeats with no pending intersection must return empty.
	if r := heartbeatWithConfig(t, registry, "x2", "cluster-x", "svc-x2", ""); r != "" {
		var c cpuConfig
		_ = json.Unmarshal([]byte(r), &c)
		t.Errorf("cluster-x x2: got unexpected intersection %v", c)
	}
	if r := heartbeatWithConfig(t, registry, "y1", "cluster-y", "svc-y1", ""); r != "" {
		var c cpuConfig
		_ = json.Unmarshal([]byte(r), &c)
		t.Errorf("cluster-y y1: got unexpected second delivery %v", c)
	}
}

// yingdi-shan's review (#341): a snapshot pull must not consume the
// one-shot CPU intersection. The pull's response is discarded by the
// caller, so a node marked as sent at pull time would never receive the
// intersection on its next real heartbeat.
func TestPullIngestDoesNotConsumeCpuIntersection(t *testing.T) {
	cfg := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0xFF)}},
	}}, nil)

	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, 30*time.Second)

	// Both nodes observed without configs (the cluster size is known via
	// observed records), then node-a reports its config: the intersection
	// stays withheld while node-b has none.
	heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", "")
	if got := heartbeatWithConfig(t, registry, "node-a", "cluster-1", "svc-a", cfg); got != "" {
		t.Fatal("before node-b has a config, expected empty intersection, got non-empty")
	}

	// A rebuild pull ingests node-b's data (including its CPU config). The
	// intersection becomes computable here — and the discarded pull
	// response must not count as delivered.
	pulled := &schedulerv1.HeartbeatRequest{
		NodeId:            "node-b",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-b",
		MachineInfo:       &schedulerv1.MachineInfo{CpuConfigJson: cfg},
	}
	now := time.Unix(200, 0)
	if _, _, _, applied, err := registry.Ingest(pulled, now.Add(-time.Second), now, false, false); err != nil || !applied {
		t.Fatalf("pull ingest: applied=%v err=%v", applied, err)
	}

	// node-b's next real heartbeat must still deliver the intersection.
	if got := heartbeatWithConfig(t, registry, "node-b", "cluster-1", "svc-b", cfg); got == "" {
		t.Fatal("pull consumed the one-shot CPU intersection; node-b never receives it")
	}
}

func TestHeartbeatRequestsCpuConfigAndRecoversAfterSchedulerRestart(t *testing.T) {
	cfgA, cfgB := leftAndRightCpuConfigs()
	want := intersectionOfAll(t, cfgA, cfgB)
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, 30*time.Second)

	// A cold scheduler has no observed records: existing runtimes heartbeat
	// without a host config until asked for it.
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != "" || !requested {
		t.Fatalf("node-a cold heartbeat: got intersection=%q requested=%v, want empty and requested", got, requested)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-b", "cluster-1", "svc-b", ""); got != "" || !requested {
		t.Fatalf("node-b cold heartbeat: got intersection=%q requested=%v, want empty and requested", got, requested)
	}
	if _, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); !requested {
		t.Fatal("missing host config must keep being requested until reported")
	}

	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", cfgA); got != "" || requested {
		t.Fatalf("node-a config heartbeat: got intersection=%q requested=%v, want empty and not requested", got, requested)
	}
	// Node-b has not reported yet, so the intersection is still withheld.
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-b", "cluster-1", "svc-b", cfgB); got != want || requested {
		t.Fatalf("node-b config heartbeat: got intersection=%q requested=%v, want %q and not requested", got, requested, want)
	}
	// Node-a receives the intersection on its next regular heartbeat without
	// re-sending its CPU config.
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != want || requested {
		t.Fatalf("node-a delivery heartbeat: got intersection=%q requested=%v, want %q and not requested", got, requested, want)
	}
	// Steady-state heartbeats neither re-request CPU config nor redeliver.
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != "" || requested {
		t.Fatalf("node-a steady heartbeat: got intersection=%q requested=%v, want empty and not requested", got, requested)
	}
}

func TestLateJoinerRequestsCpuConfigAndRefreshesIntersection(t *testing.T) {
	cfgA, cfgB := leftAndRightCpuConfigs()
	cfgC := buildConfig(nil, []cpuidModifier{{
		Leaf: "0x1", Subleaf: "0x0", Flags: 0,
		Modifiers: []registerMod{{Register: "eax", Bitmap: bm32(0b0101)}},
	}}, nil)
	initial := intersectionOfAll(t, cfgA, cfgB)
	refreshed := intersectionOfAll(t, cfgA, cfgB, cfgC)
	if refreshed == initial {
		t.Fatal("late-joiner fixture must change the cluster intersection")
	}
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
		{ID: "node-c", Endpoint: "http://node-c"},
	}, 30*time.Second)

	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", cfgA); got == "" || requested {
		t.Fatalf("node-a config heartbeat: got=%q requested=%v, want non-empty intersection", got, requested)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-b", "cluster-1", "svc-b", cfgB); got != initial || requested {
		t.Fatalf("node-b config heartbeat: got=%q requested=%v", got, requested)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != initial || requested {
		t.Fatalf("node-a initial delivery: got=%q requested=%v", got, requested)
	}

	// A late joiner with no host config invalidates the cached intersection
	// and is asked for its config.
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-c", "cluster-1", "svc-c", ""); got != "" || !requested {
		t.Fatalf("node-c cold heartbeat: got=%q requested=%v, want empty and requested", got, requested)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != "" || requested {
		t.Fatalf("node-a while node-c missing: got=%q requested=%v, want empty and not requested", got, requested)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-c", "cluster-1", "svc-c", cfgC); got != refreshed || requested {
		t.Fatalf("node-c config heartbeat: got=%q requested=%v, want %q", got, requested, refreshed)
	}
	if got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", ""); got != refreshed || requested {
		t.Fatalf("node-a refreshed delivery: got=%q requested=%v, want %q", got, requested, refreshed)
	}
}

func TestSnapshotPullDoesNotSatisfyHostCpuConfigReceipt(t *testing.T) {
	cfgA, cfgB := leftAndRightCpuConfigs()
	stale := intersectionOfAll(t, cfgA, cfgB)
	registry := NewAtomicNodeRegistry(
		[]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)

	// A pulled admin snapshot reports the last cluster intersection, not the
	// node's own host CPU configuration. It may bootstrap the intersection,
	// but the next real heartbeat must still ask for the host config.
	pulled := &schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-a",
		MachineInfo:       &schedulerv1.MachineInfo{CpuConfigJson: stale},
	}
	now := time.Unix(50, 0)
	pullCPU, requested, applied, err := ingestValues(registry, pulled, now.Add(-time.Second), now, false, false)
	if err != nil || !applied {
		t.Fatalf("pull ingest: applied=%v err=%v", applied, err)
	}
	if pullCPU != "" || requested {
		t.Fatalf("pull ingest: cpuConfig=%q requested=%v, want both false", pullCPU, requested)
	}

	got, requested := heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", "")
	if !requested {
		t.Fatal("heartbeat after snapshot pull must request the node's host CPU config")
	}
	if got != stale {
		t.Fatalf("snapshot bootstrap intersection delivery: got=%q want %q", got, stale)
	}

	// The next heartbeat carries the host config; the stale snapshot-derived
	// intersection is replaced with the real single-node host config.
	got, requested = heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", cfgA)
	if got != cfgA || requested {
		t.Fatalf("host config heartbeat: got=%q requested=%v, want %q and not requested", got, requested, cfgA)
	}

	// A later pull carries the cached intersection again; it must not erase
	// the host config already learned for this service instance.
	laterPull := &schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-a",
		MachineInfo:       &schedulerv1.MachineInfo{CpuConfigJson: stale},
	}
	pullAt := time.Unix(150, 0)
	if _, _, applied, err := ingestValues(registry, laterPull, pullAt.Add(-time.Second), pullAt, false, false); err != nil || !applied {
		t.Fatalf("later pull ingest: applied=%v err=%v", applied, err)
	}
	observed, ok := registry.GetObserved("node-a", "cluster-1", pullAt)
	observedConfig := ""
	if observed != nil {
		observedConfig = observed.GetMachineInfo().GetCpuConfigJson()
	}
	if !ok || observedConfig != cfgA {
		t.Fatalf("later pull replaced host CPU config: ok=%v config=%q, want %q", ok, observedConfig, cfgA)
	}
	if err := registry.UnregisterObserved("node-a", "svc-a"); err != nil {
		t.Fatalf("unregister node-a: %v", err)
	}
	// Sanity check: the unregister resets receipt tracking by asking again
	// when the same instance reports without a host config.
	got, requested = heartbeatWithConfigAndRequest(t, registry, "node-a", "cluster-1", "svc-a", "")
	if got != "" || !requested {
		t.Fatalf("after unregister heartbeat: got=%q requested=%v, want empty and requested", got, requested)
	}
}

func TestDeferredIntersectionDeliveryStillRequestsHostCpuConfig(t *testing.T) {
	registry := NewAtomicNodeRegistry(
		[]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	req := &schedulerv1.HeartbeatRequest{
		NodeId:            "node-a",
		ClusterId:         "cluster-1",
		ServiceInstanceId: "svc-a",
	}
	now := time.Unix(200, 0)
	cpuConfigJSON, requested, applied, err := ingestValues(registry, req, now, now, false, true)
	if err != nil || !applied {
		t.Fatalf("heartbeat ingest: applied=%v err=%v", applied, err)
	}
	if cpuConfigJSON != "" || !requested {
		t.Fatalf("deferred-delivery heartbeat: cpuConfig=%q requested=%v, want empty and requested", cpuConfigJSON, requested)
	}
}

func ingestValues(registry *AtomicNodeRegistry, req *schedulerv1.HeartbeatRequest, fetchedAt, now time.Time, deliverIntersection, isHeartbeat bool) (string, bool, bool, error) {
	_, cpuConfigJSON, requestCPUConfig, applied, err := registry.Ingest(req, fetchedAt, now, deliverIntersection, isHeartbeat)
	return cpuConfigJSON, requestCPUConfig, applied, err
}
