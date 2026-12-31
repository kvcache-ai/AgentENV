package scheduler

import (
	"context"
	"testing"

	schedulerv1 "agentenv/services/api/proto"
)

func TestP2pArtifactLookupAppliesLimitAfterFiltering(t *testing.T) {
	for _, tc := range []struct {
		name           string
		limit          int
		exclude        string
		changedBackend bool
		wantCount      int
		wantID         string
	}{
		{name: "excludes caller", limit: 1, exclude: "node-a", wantCount: 1, wantID: "node-b"},
		{name: "provider changed backend", limit: 1, changedBackend: true, wantCount: 1, wantID: "node-b"},
		{name: "no eligible indexed peers", limit: 1, exclude: "node-b", changedBackend: true},
		{name: "positive limit", limit: 1, wantCount: 1},
		{name: "zero limit", wantCount: 2},
		{name: "negative limit", limit: -1, wantCount: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			registry := NewAtomicNodeRegistry([]Node{
				{ID: "node-a", Endpoint: "http://node-a"},
				{ID: "node-b", Endpoint: "http://node-b"},
				{ID: "node-c", Endpoint: "http://node-c"},
			}, defaultObservedReportTTL)
			svc := NewService(nil, registry, NewStrategy("round_robin"),
				NewInMemoryBindingStore(defaultBindingTTL),
				WithArtifactStore(NewInMemoryArtifactStore(8)),
				WithArtifactLookupNodeLimit(tc.limit))
			heartbeat := func(nodeID, backend string) {
				t.Helper()
				_, err := svc.Heartbeat(ctx, &schedulerv1.HeartbeatRequest{
					NodeId:            nodeID,
					ClusterId:         "cluster-1",
					ServiceInstanceId: "svc-" + nodeID,
					Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
					P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: backend, Address: "addr-" + nodeID},
				})
				if err != nil {
					t.Fatalf("heartbeat %s: %v", nodeID, err)
				}
			}
			for _, id := range []string{"node-a", "node-b", "node-c"} {
				heartbeat(id, "backend")
			}
			for _, id := range []string{"node-a", "node-b"} {
				_, err := svc.RecordP2PArtifact(ctx, &schedulerv1.RecordP2PArtifactRequest{
					ClusterId: "cluster-1", Backend: "backend", Key: "artifact-key", NodeId: id,
				})
				if err != nil {
					t.Fatalf("record provider %s: %v", id, err)
				}
			}
			if tc.changedBackend {
				heartbeat("node-a", "other")
			}

			req := &schedulerv1.LookupP2PArtifactRequest{
				ClusterId: "cluster-1", Backend: "backend", Key: "artifact-key", ExcludeNodeId: tc.exclude,
			}
			// Provider map order may vary. Every result must satisfy the same contract.
			for i := range 32 {
				resp, err := svc.LookupP2PArtifact(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				peers := resp.GetPeers()
				if len(peers) != tc.wantCount {
					t.Fatalf("lookup %d: got %d peers, want %d", i+1, len(peers), tc.wantCount)
				}
				for _, peer := range peers {
					id := peer.GetNodeId()
					if (id != "node-a" && id != "node-b") || (tc.wantID != "" && id != tc.wantID) ||
						peer.GetEndpoint().GetBackend() != "backend" || peer.GetEndpoint().GetAddress() != "addr-"+id {
						t.Fatalf("unexpected peer: %v", peer)
					}
				}
			}
		})
	}
}

func TestP2pArtifactLookupDropsPeersRemovedByDiscovery(t *testing.T) {
	ctx := context.Background()
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, defaultObservedReportTTL)
	svc := NewService(nil, registry, NewStrategy("round_robin"),
		NewInMemoryBindingStore(defaultBindingTTL),
		WithArtifactStore(NewInMemoryArtifactStore(8)))
	heartbeat := func() {
		t.Helper()
		_, err := svc.Heartbeat(ctx, &schedulerv1.HeartbeatRequest{
			NodeId:            "node-a",
			ClusterId:         "cluster-1",
			ServiceInstanceId: "svc-node-a",
			Snapshot:          &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
			P2PEndpoint:       &schedulerv1.P2PEndpoint{Backend: "backend", Address: "addr-node-a"},
		})
		if err != nil {
			t.Fatalf("heartbeat: %v", err)
		}
	}
	record := func() {
		t.Helper()
		_, err := svc.RecordP2PArtifact(ctx, &schedulerv1.RecordP2PArtifactRequest{
			ClusterId: "cluster-1", Backend: "backend", Key: "artifact-key", NodeId: "node-a",
		})
		if err != nil {
			t.Fatalf("record provider: %v", err)
		}
	}
	lookup := func() int {
		t.Helper()
		resp, err := svc.LookupP2PArtifact(ctx, &schedulerv1.LookupP2PArtifactRequest{
			ClusterId: "cluster-1", Backend: "backend", Key: "artifact-key",
		})
		if err != nil {
			t.Fatal(err)
		}
		return len(resp.GetPeers())
	}

	heartbeat()
	record()
	if got := lookup(); got != 1 {
		t.Fatalf("initial lookup: got %d peers, want 1", got)
	}

	// Discovery removes the node (pod deleted or rescheduled elsewhere). Its
	// observation is dropped, but the artifact index must forget it too, just
	// like the explicit UnregisterNode path.
	registry.Set(nil, nil)
	if got := lookup(); got != 0 {
		t.Fatalf("lookup after discovery removal: got %d peers, want 0", got)
	}

	// The same node ID comes back as a fresh service instance that has not
	// reported the artifact. A stale index entry would send peers to a node
	// that no longer has the content.
	registry.Set([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, nil)
	heartbeat()
	if got := lookup(); got != 0 {
		t.Fatalf("lookup after re-registration without artifact: got %d peers, want 0", got)
	}

	record()
	if got := lookup(); got != 1 {
		t.Fatalf("lookup after fresh artifact record: got %d peers, want 1", got)
	}
}
