package scheduler

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestBindingStoreExpiresBindingsOnLookup(t *testing.T) {
	store := NewInMemoryBindingStore(time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	base := time.Unix(100, 0)

	store.Record("sbx-1", node, base, 0)

	if got, ok, err := store.Get("sbx-1", base.Add(500*time.Millisecond)); err != nil || !ok || got.ID != node.ID {
		t.Fatalf("expected binding before ttl expiry, got (%+v, %v, %v)", got, ok, err)
	}
	if _, ok, err := store.Get("sbx-1", base.Add(time.Second)); err != nil || ok {
		t.Fatalf("expected binding to expire at ttl boundary, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := store.Get("sbx-1", base.Add(2*time.Second)); err != nil || ok {
		t.Fatalf("expected expired binding to be removed, got ok=%v err=%v", ok, err)
	}
}

func TestBindingStoreReconcileNodeRefreshesAndRemovesBindings(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	base := time.Unix(200, 0)

	store.Record("sbx-1", node, base, 0)
	store.Record("sbx-2", node, base, 0)

	store.ReconcileNode(node, []string{"sbx-2", "sbx-3", "sbx-3", ""}, base.Add(time.Second), 0)

	if _, ok, err := store.Get("sbx-1", base.Add(2*time.Second)); err != nil || ok {
		t.Fatalf("expected reconcile to remove sandbox missing from heartbeat roster, got ok=%v err=%v", ok, err)
	}
	for _, sandboxID := range []string{"sbx-2", "sbx-3"} {
		got, ok, err := store.Get(sandboxID, base.Add(2*time.Second))
		if err != nil || !ok || got.ID != node.ID {
			t.Fatalf("expected %s to resolve to node-a, got (%+v, %v, %v)", sandboxID, got, ok, err)
		}
	}
	if _, ok, err := store.Get("sbx-2", base.Add(11*time.Second)); err != nil || ok {
		t.Fatalf("expected reconcile to refresh ttl from latest heartbeat time, got ok=%v err=%v", ok, err)
	}
}

func TestBindingStoreMovesBindingBetweenNodes(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	base := time.Unix(300, 0)

	store.Record("sbx-1", Node{ID: "node-a", Endpoint: "http://node-a"}, base, 0)
	store.Record("sbx-1", Node{ID: "node-b", Endpoint: "http://node-b"}, base.Add(time.Second), 0)
	store.ReconcileNode(Node{ID: "node-a", Endpoint: "http://node-a"}, nil, base.Add(2*time.Second), 0)

	got, ok, err := store.Get("sbx-1", base.Add(3*time.Second))
	if err != nil || !ok {
		t.Fatalf("expected moved binding to remain available, got ok=%v err=%v", ok, err)
	}
	if got.ID != "node-b" {
		t.Fatalf("expected binding to move to node-b, got %q", got.ID)
	}
}

func TestBindingStoreFencesStaleEpochWrites(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	base := time.Unix(400, 0)

	epoch1, err := store.NextEpoch()
	if err != nil || epoch1 != 1 {
		t.Fatalf("first epoch = (%d, %v); want (1, nil)", epoch1, err)
	}
	if err := store.Record("sbx-1", nodeA, base, epoch1); err != nil {
		t.Fatalf("record at epoch 1 failed: %v", err)
	}
	epoch2, err := store.NextEpoch()
	if err != nil || epoch2 != 2 {
		t.Fatalf("second epoch = (%d, %v); want (2, nil)", epoch2, err)
	}

	if err := store.Record("sbx-1", nodeB, base.Add(time.Second), epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale record error = %v; want ErrStaleBindingEpoch", err)
	}
	got, ok, err := store.Get("sbx-1", base.Add(2*time.Second))
	if err != nil || !ok || got.ID != nodeA.ID {
		t.Fatalf("stale record changed current binding: got (%+v, %v, %v)", got, ok, err)
	}
	if err := store.Record("sbx-stale", nodeB, base, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale insert error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, ok, err := store.Get("sbx-stale", base); err != nil || ok {
		t.Fatalf("stale record created a binding: ok=%v err=%v", ok, err)
	}
	if err := store.Record("sbx-ahead", nodeB, base, epoch2+1); err == nil {
		t.Fatal("record ahead of the current fence must fail")
	}

	if err := store.ReconcileNode(nodeA, nil, base.Add(3*time.Second), epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile error = %v; want ErrStaleBindingEpoch", err)
	}
	if got, ok, err := store.Get("sbx-1", base.Add(4*time.Second)); err != nil || !ok || got.ID != nodeA.ID {
		t.Fatalf("stale reconcile changed current binding: got (%+v, %v, %v)", got, ok, err)
	}
	if err := store.ReconcileNode(nodeB, []string{"sbx-stale-reconcile"}, base, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile insert error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, ok, err := store.Get("sbx-stale-reconcile", base); err != nil || ok {
		t.Fatalf("stale reconcile created a binding: ok=%v err=%v", ok, err)
	}

	if err := store.Record("sbx-current", nodeB, base, epoch2); err != nil {
		t.Fatalf("current epoch write failed: %v", err)
	}
	if got, ok, err := store.Get("sbx-current", base); err != nil || !ok || got.ID != nodeB.ID {
		t.Fatalf("current epoch binding missing: got (%+v, %v, %v)", got, ok, err)
	}
}

func TestArtifactStoreRecordsForgetsAndRemovesNode(t *testing.T) {
	store := NewInMemoryArtifactStore(10)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-a", "node-b")
	store.Record("cluster-1", "other", "artifact-a", "node-c")

	nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a")
	if len(nodes) != 2 {
		t.Fatalf("expected 2 iroh providers, got %v", nodes)
	}

	store.Forget("cluster-1", "backend", "artifact-a", "node-a")
	nodes = lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a")
	if len(nodes) != 1 || nodes[0] != "node-b" {
		t.Fatalf("expected only node-b after forget, got %v", nodes)
	}

	store.ForgetNode("node-b")
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a"); len(nodes) != 0 {
		t.Fatalf("expected node removal to clear artifact, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "other", "artifact-a"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected other backend provider to remain, got %v", nodes)
	}
}

func TestArtifactStoreCapacityCountsArtifactKeys(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-a", "node-b")
	store.Record("cluster-1", "backend", "artifact-b", "node-c")

	nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a")
	if len(nodes) != 2 {
		t.Fatalf("expected artifact-a providers to share one capacity entry, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected artifact-b to remain, got %v", nodes)
	}
}

func TestArtifactStoreEvictsLeastRecentlyUsedArtifactKey(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-a", "node-b")
	store.Record("cluster-1", "backend", "artifact-b", "node-c")
	store.Record("cluster-1", "backend", "artifact-c", "node-d")

	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a"); len(nodes) != 0 {
		t.Fatalf("expected artifact-a to be evicted with all providers, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected artifact-b to remain, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-c"); len(nodes) != 1 || nodes[0] != "node-d" {
		t.Fatalf("expected artifact-c to remain, got %v", nodes)
	}

	store.ForgetNode("node-a")
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected evicted node reverse index to be cleaned, got %v", nodes)
	}
}

func TestArtifactStoreLookupRefreshesLRU(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-b", "node-b")
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a"); len(nodes) != 1 || nodes[0] != "node-a" {
		t.Fatalf("expected artifact-a before eviction, got %v", nodes)
	}
	store.Record("cluster-1", "backend", "artifact-c", "node-c")

	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a"); len(nodes) != 1 || nodes[0] != "node-a" {
		t.Fatalf("expected lookup to refresh artifact-a, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 0 {
		t.Fatalf("expected artifact-b to be evicted, got %v", nodes)
	}
}

func TestArtifactStoreRecordRefreshesLRU(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-b", "node-b")
	store.Record("cluster-1", "backend", "artifact-a", "node-c")
	store.Record("cluster-1", "backend", "artifact-c", "node-d")

	nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a")
	if len(nodes) != 2 {
		t.Fatalf("expected record to refresh artifact-a, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 0 {
		t.Fatalf("expected artifact-b to be evicted, got %v", nodes)
	}
}

func TestArtifactStoreForgetRemovesKeysFromLRU(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-b", "node-b")
	store.Forget("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-c", "node-c")

	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 1 || nodes[0] != "node-b" {
		t.Fatalf("expected artifact-b to remain after forgetting artifact-a, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-c"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected artifact-c to remain, got %v", nodes)
	}
}

func TestArtifactStoreForgetNodeRemovesKeysFromLRU(t *testing.T) {
	store := NewInMemoryArtifactStore(2)

	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-b", "node-b")
	store.ForgetNode("node-a")
	store.Record("cluster-1", "backend", "artifact-c", "node-c")

	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-b"); len(nodes) != 1 || nodes[0] != "node-b" {
		t.Fatalf("expected artifact-b to remain after forgetting node-a, got %v", nodes)
	}
	if nodes := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-c"); len(nodes) != 1 || nodes[0] != "node-c" {
		t.Fatalf("expected artifact-c to remain, got %v", nodes)
	}
}

func TestArtifactStoreLookupCanStopEarly(t *testing.T) {
	store := NewInMemoryArtifactStore(10)
	store.Record("cluster-1", "backend", "artifact-a", "node-a")
	store.Record("cluster-1", "backend", "artifact-a", "node-b")
	store.Record("cluster-1", "backend", "artifact-a", "node-c")

	nodes := store.Lookup("cluster-1", "backend", "artifact-a")
	var first string
	for id := range nodes {
		first = id
		break
	}
	if first == "" {
		t.Fatal("expected at least one provider")
	}
	store.Forget("cluster-1", "backend", "artifact-a", first)
	if got := lookupArtifactNodesForTest(store, "cluster-1", "backend", "artifact-a"); len(got) != 2 || slices.Contains(got, first) {
		t.Fatalf("expected both remaining providers, got %v", got)
	}
}

func lookupArtifactNodesForTest(store *InMemoryArtifactStore, clusterID, backend, key string) []string {
	return slices.Collect(store.Lookup(clusterID, backend, key))
}
