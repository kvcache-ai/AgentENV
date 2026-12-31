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

	store.Record("sbx-1", node, base, FenceToken{})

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

	store.Record("sbx-1", node, base, FenceToken{})
	store.Record("sbx-2", node, base, FenceToken{})

	store.ReconcileNode(node, []string{"sbx-2", "sbx-3", "sbx-3", ""}, base.Add(time.Second), FenceToken{})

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

	store.Record("sbx-1", Node{ID: "node-a", Endpoint: "http://node-a"}, base, FenceToken{})
	store.Record("sbx-1", Node{ID: "node-b", Endpoint: "http://node-b"}, base.Add(time.Second), FenceToken{})
	store.ReconcileNode(Node{ID: "node-a", Endpoint: "http://node-a"}, nil, base.Add(2*time.Second), FenceToken{})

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

	token1, err := store.NextEpoch(formatElectionTerm(1))
	if err != nil || token1.Epoch != 1 || token1.Token == "" {
		t.Fatalf("first token = (%+v, %v); want epoch 1 with a non-empty token", token1, err)
	}
	if err := store.Record("sbx-1", nodeA, base, token1); err != nil {
		t.Fatalf("record at epoch 1 failed: %v", err)
	}
	token2, err := store.NextEpoch(formatElectionTerm(2))
	if err != nil || token2.Epoch != 2 || token2.Token == "" || token2.Token == token1.Token {
		t.Fatalf("second token = (%+v, %v); want epoch 2 with a fresh token", token2, err)
	}

	if err := store.Record("sbx-1", nodeB, base.Add(time.Second), token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale record error = %v; want ErrStaleBindingEpoch", err)
	}
	got, ok, err := store.Get("sbx-1", base.Add(2*time.Second))
	if err != nil || !ok || got.ID != nodeA.ID {
		t.Fatalf("stale record changed current binding: got (%+v, %v, %v)", got, ok, err)
	}
	if err := store.Record("sbx-stale", nodeB, base, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale insert error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, ok, err := store.Get("sbx-stale", base); err != nil || ok {
		t.Fatalf("stale record created a binding: ok=%v err=%v", ok, err)
	}
	if err := store.Record("sbx-token-mismatch", nodeB, base, FenceToken{Epoch: token2.Epoch, Token: token1.Token}); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("token mismatch error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, ok, err := store.Get("sbx-token-mismatch", base); err != nil || ok {
		t.Fatalf("token mismatch created a binding: ok=%v err=%v", ok, err)
	}
	if err := store.Record("sbx-ahead", nodeB, base, FenceToken{Epoch: token2.Epoch + 1, Token: token2.Token}); err == nil {
		t.Fatal("record ahead of the current fence must fail")
	}

	if err := store.ReconcileNode(nodeA, nil, base.Add(3*time.Second), token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile error = %v; want ErrStaleBindingEpoch", err)
	}
	if got, ok, err := store.Get("sbx-1", base.Add(4*time.Second)); err != nil || !ok || got.ID != nodeA.ID {
		t.Fatalf("stale reconcile changed current binding: got (%+v, %v, %v)", got, ok, err)
	}
	if err := store.ReconcileNode(nodeB, []string{"sbx-stale-reconcile"}, base, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile insert error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, ok, err := store.Get("sbx-stale-reconcile", base); err != nil || ok {
		t.Fatalf("stale reconcile created a binding: ok=%v err=%v", ok, err)
	}

	if err := store.Record("sbx-current", nodeB, base, token2); err != nil {
		t.Fatalf("current epoch write failed: %v", err)
	}
	if got, ok, err := store.Get("sbx-current", base); err != nil || !ok || got.ID != nodeB.ID {
		t.Fatalf("current epoch binding missing: got (%+v, %v, %v)", got, ok, err)
	}
}

func TestBindingStoreGuardsAllocationByElectionTerm(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	term5 := formatElectionTerm(5)

	token, err := store.NextEpoch(term5)
	if err != nil || token.Epoch != 1 || token.Token == "" {
		t.Fatalf("acquire term 5 = (%+v, %v); want epoch 1 with a token", token, err)
	}
	same, err := store.NextEpoch(term5)
	if err != nil || same != token {
		t.Fatalf("retry of term 5 = (%+v, %v); want %+v", same, err, token)
	}
	if _, err := store.NextEpoch(formatElectionTerm(3)); !errors.Is(err, ErrStaleElectionTerm) {
		t.Fatalf("older term error = %v; want ErrStaleElectionTerm", err)
	}
	if err := store.Record("sbx-current", Node{ID: "node-a", Endpoint: "http://node-a"}, time.Unix(500, 0), token); err != nil {
		t.Fatalf("current term write failed: %v", err)
	}

	next, err := store.NextEpoch(formatElectionTerm(6))
	if err != nil || next.Epoch != 2 || next.Token == token.Token {
		t.Fatalf("newer term = (%+v, %v); want epoch 2 with a fresh token", next, err)
	}

	standalone, err := store.NextEpoch("")
	if err != nil || standalone.Epoch != 3 || standalone.Token == next.Token || standalone.Term != formatElectionTerm(6) {
		t.Fatalf("single-writer allocation = (%+v, %v); want epoch 3 with a fresh token", standalone, err)
	}
	if _, err := store.NextEpoch(formatElectionTerm(5)); !errors.Is(err, ErrStaleElectionTerm) {
		t.Fatalf("pre-standalone term error = %v; want ErrStaleElectionTerm", err)
	}
	if _, err := store.NextEpoch(formatElectionTerm(7)); err != nil {
		t.Fatalf("term newer than single-writer fence failed: %v", err)
	}
}

func TestBindingStoreFreshInitializeRejectsOppositePendingMode(t *testing.T) {
	t.Run("standalone installs before pending election", func(t *testing.T) {
		store := NewInMemoryBindingStore(10 * time.Second)
		observedMode, observedEpoch := store.observedMode()
		standalone, err := store.NextEpoch("")
		if err != nil || standalone.Epoch != 1 {
			t.Fatalf("standalone token = (%+v, %v); want epoch 1", standalone, err)
		}
		if _, err := store.nextEpochObserved(formatElectionTerm(5), observedMode, observedEpoch); !errors.Is(err, ErrBindingModeChanged) {
			t.Fatalf("delayed election error = %v; want ErrBindingModeChanged", err)
		}
		if store.fence.Token != standalone.Token || store.fenceTerm != "" {
			t.Fatalf("delayed election changed fence: %+v term %q", store.fence, store.fenceTerm)
		}
	})

	t.Run("election installs before pending standalone", func(t *testing.T) {
		store := NewInMemoryBindingStore(10 * time.Second)
		observedMode, observedEpoch := store.observedMode()
		election, err := store.NextEpoch(formatElectionTerm(5))
		if err != nil || election.Epoch != 1 {
			t.Fatalf("election token = (%+v, %v); want epoch 1", election, err)
		}
		if _, err := store.nextEpochObserved("", observedMode, observedEpoch); !errors.Is(err, ErrBindingModeChanged) {
			t.Fatalf("delayed standalone error = %v; want ErrBindingModeChanged", err)
		}
		if store.fence.Token != election.Token || store.fenceTerm != formatElectionTerm(5) {
			t.Fatalf("delayed standalone changed fence: %+v term %q", store.fence, store.fenceTerm)
		}
	})

	t.Run("two same-mode fresh election callers use term ordering", func(t *testing.T) {
		store := NewInMemoryBindingStore(10 * time.Second)
		observedMode, observedEpoch := store.observedMode()
		token10, err := store.nextEpochObserved(formatElectionTerm(10), observedMode, observedEpoch)
		if err != nil || token10.Epoch != 1 || token10.Term != formatElectionTerm(10) {
			t.Fatalf("term 10 token = (%+v, %v); want epoch 1 term 10", token10, err)
		}
		token11, err := store.nextEpochObserved(formatElectionTerm(11), observedMode, observedEpoch)
		if err != nil || token11.Epoch != 2 || token11.Term != formatElectionTerm(11) || token11.Token == token10.Token {
			t.Fatalf("term 11 token = (%+v, %v); want epoch 2 term 11", token11, err)
		}
	})
}

func TestBindingStoreElectionAllocationRejectsStandaloneTransition(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	base := time.Unix(600, 0)
	term10 := formatElectionTerm(10)
	term11 := formatElectionTerm(11)
	term12 := formatElectionTerm(12)

	token10, err := store.NextEpoch(term10)
	if err != nil || token10.Epoch != 1 || token10.Term != term10 {
		t.Fatalf("term 10 token = (%+v, %v); want epoch 1 term 10", token10, err)
	}
	observedMode, observedModeEpoch := store.observedMode()

	standalone, err := store.NextEpoch("")
	if err != nil || standalone.Epoch != 2 || standalone.Term != term10 {
		t.Fatalf("single-writer token = (%+v, %v); want epoch 2 term %s", standalone, err, term10)
	}
	if _, err := store.nextEpochObserved(term11, observedMode, observedModeEpoch); !errors.Is(err, ErrBindingModeChanged) {
		t.Fatalf("delayed term 11 error = %v; want ErrBindingModeChanged", err)
	}
	if err := store.Record("sbx-standalone", nodeA, base, standalone); err != nil {
		t.Fatalf("single-writer record after delayed allocation failed: %v", err)
	}

	token12, err := store.NextEpoch(term12)
	if err != nil || token12.Epoch != 3 || token12.Term != term12 || token12.Token == standalone.Token {
		t.Fatalf("term 12 token = (%+v, %v); want epoch 3 term 12", token12, err)
	}
	if err := store.Record("sbx-election", nodeA, base, standalone); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old single-writer write error = %v; want ErrStaleBindingEpoch", err)
	}
}

func TestBindingStoreRecoveryRequiresMissingFenceAndCurrentGeneration(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	base := time.Unix(700, 0)

	token1, err := store.NextEpoch("")
	if err != nil || token1.Epoch != 1 {
		t.Fatalf("initial token = (%+v, %v); want epoch 1", token1, err)
	}
	if _, err := store.RecoverEpoch(token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("recovery with fence present error = %v; want ErrStaleBindingEpoch", err)
	}
	store.fence = FenceToken{}
	recovered, err := store.RecoverEpoch(token1)
	if err != nil || recovered.Epoch != 2 || recovered.Token == "" || recovered.Token == token1.Token {
		t.Fatalf("recovery token = (%+v, %v); want epoch 2 with a fresh token", recovered, err)
	}
	retried, err := store.RecoverEpoch(token1)
	if err != nil || retried != recovered {
		t.Fatalf("retried recovery = (%+v, %v); want existing replacement %+v", retried, err, recovered)
	}
	if err := store.Record("sbx-old", node, base, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("failed token write error = %v; want ErrStaleBindingEpoch", err)
	}
	if err := store.Record("sbx-recovered", node, base, recovered); err != nil {
		t.Fatalf("recovered token write failed: %v", err)
	}

	store.fence = FenceToken{}
	replacement, err := store.NextEpoch("")
	if err != nil || replacement.Epoch != 3 {
		t.Fatalf("replacement token = (%+v, %v); want epoch 3", replacement, err)
	}
	store.fence = FenceToken{}
	if _, err := store.RecoverEpoch(token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery error = %v; want ErrStaleBindingEpoch", err)
	}
	if store.fence != (FenceToken{}) {
		t.Fatalf("delayed recovery installed a fence: %+v", store.fence)
	}
}

func TestBindingStoreRecoveryRestoresPredecessorAfterFenceLoss(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	base := time.Unix(700, 0)

	token1, err := store.NextEpoch("")
	if err != nil || token1.Epoch != 1 || token1.Token == "" {
		t.Fatalf("initial token = (%+v, %v); want epoch 1 with a token", token1, err)
	}
	store.fence = FenceToken{}
	recovered, err := store.RecoverEpoch(token1)
	if err != nil || recovered.Epoch != 2 || recovered.Token == "" || recovered.Token == token1.Token {
		t.Fatalf("first recovery = (%+v, %v); want epoch 2 with a fresh token", recovered, err)
	}
	// The reply was lost and the replacement fence was evicted; durable state
	// still identifies the recovery so the retry restores the same replacement.
	store.fence = FenceToken{}
	restored, err := store.RecoverEpoch(token1)
	if err != nil || restored != recovered {
		t.Fatalf("recovery after fence loss = (%+v, %v); want replacement %+v", restored, err, recovered)
	}
	if err := store.Record("sbx-restored", node, base, recovered); err != nil {
		t.Fatalf("record after restored recovery failed: %v", err)
	}
	if err := store.Record("sbx-old", node, base, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old token write error = %v; want ErrStaleBindingEpoch", err)
	}

	next, err := store.NextEpoch("")
	if err != nil || next.Epoch != 3 || next.Token == recovered.Token {
		t.Fatalf("ordinary allocation after recovery = (%+v, %v); want epoch 3", next, err)
	}
	if store.prevEpoch != 0 || store.prevToken != "" {
		t.Fatalf("predecessor after ordinary allocation = (%d, %q); want cleared", store.prevEpoch, store.prevToken)
	}
	store.fence = FenceToken{}
	if _, err := store.RecoverEpoch(token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery after ordinary allocation error = %v; want ErrStaleBindingEpoch", err)
	}
	if store.fence != (FenceToken{}) {
		t.Fatalf("delayed recovery installed a fence: %+v", store.fence)
	}
}

func TestBindingStoreRecoveryRejectsSameEpochDifferentToken(t *testing.T) {
	store := NewInMemoryBindingStore(10 * time.Second)
	tokenA, err := store.NextEpoch("")
	if err != nil || tokenA.Epoch != 1 || tokenA.Token == "" {
		t.Fatalf("initial token A = (%+v, %v); want epoch 1 with a token", tokenA, err)
	}
	// Simulate both durable keys disappearing, then a new standalone writer
	// bootstrapping the same epoch number with its own token.
	store.fence = FenceToken{}
	store.maxEpoch = 0
	store.lastToken = ""
	tokenB, err := store.NextEpoch("")
	if err != nil || tokenB.Epoch != 1 || tokenB.Token == "" || tokenB.Token == tokenA.Token {
		t.Fatalf("replacement token B = (%+v, %v); want epoch 1 with a fresh token", tokenB, err)
	}
	// Only the fence disappears while B's durable state remains.
	store.fence = FenceToken{}
	if _, err := store.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old writer recovery error = %v; want ErrStaleBindingEpoch", err)
	}
	if store.fence != (FenceToken{}) {
		t.Fatalf("old writer installed a fence: %+v", store.fence)
	}
	recoveredB, err := store.RecoverEpoch(tokenB)
	if err != nil || recoveredB.Epoch != 2 || recoveredB.Token == "" || recoveredB.Token == tokenB.Token {
		t.Fatalf("current writer recovery = (%+v, %v); want epoch 2 with a fresh token", recoveredB, err)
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
