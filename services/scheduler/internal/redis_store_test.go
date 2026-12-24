package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRedisBindingStoreGetCases(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}

	if got, ok, err := store.Get("missing", time.Now()); err != nil || ok || got != (Node{}) {
		t.Fatalf("expected missing binding to return zero/miss, got (%+v, %v, %v)", got, ok, err)
	}
	if got, ok, err := store.Get("   ", time.Now()); err != nil || ok || got != (Node{}) {
		t.Fatalf("expected blank sandbox id to return zero/miss, got (%+v, %v, %v)", got, ok, err)
	}

	writeRawRedisBinding(t, store, "valid", node)
	assertRedisBinding(t, store, " valid ", node)

	// Malformed values should behave like a cache miss but must not be deleted by Get.
	malformedKey := store.bindingKey("malformed")
	if err := store.client.Set(context.Background(), malformedKey, "not-json", time.Minute).Err(); err != nil {
		t.Fatalf("write malformed binding failed: %v", err)
	}
	if got, ok, err := store.Get("malformed", time.Now()); err != nil || ok || got != (Node{}) {
		t.Fatalf("expected malformed binding to return zero/miss, got (%+v, %v, %v)", got, ok, err)
	}
	if exists := redisExists(t, store, malformedKey); !exists {
		t.Fatal("expected malformed binding key to remain after Get")
	}

	invalidNodeKey := store.bindingKey("invalid-node")
	if err := store.client.Set(context.Background(), invalidNodeKey, `{"node":{"node_id":"node-a","endpoint":""}}`, time.Minute).Err(); err != nil {
		t.Fatalf("write invalid-node binding failed: %v", err)
	}
	if got, ok, err := store.Get("invalid-node", time.Now()); err != nil || ok || got != (Node{}) {
		t.Fatalf("expected invalid-node binding to return zero/miss, got (%+v, %v, %v)", got, ok, err)
	}
	if exists := redisExists(t, store, invalidNodeKey); !exists {
		t.Fatal("expected invalid-node binding key to remain after Get")
	}
}

func TestRedisBindingStoreRecordCases(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	epoch := allocateRedisEpochForTest(t, store)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeATrimmed := Node{ID: " node-a ", Endpoint: " http://node-a "}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}

	if err := store.Record("  sbx-1  ", nodeATrimmed, time.Now(), epoch); err != nil {
		t.Fatalf("record sbx-1 failed: %v", err)
	}
	assertRedisBinding(t, store, "sbx-1", nodeA)
	assertRedisSetEqual(t, store, store.nodeKey("node-a"), []string{"sbx-1"})
	assertRedisBindingJSON(t, store, "sbx-1", nodeA)
	assertRedisBindingHasPositiveTTL(t, store, "sbx-1")
	assertRedisKeyHasPositiveTTL(t, store, store.nodeKey("node-a"))

	if err := store.Record("sbx-1", nodeB, time.Now(), epoch); err != nil {
		t.Fatalf("move sbx-1 failed: %v", err)
	}
	assertRedisBinding(t, store, "sbx-1", nodeB)
	assertRedisSetEqual(t, store, store.nodeKey("node-a"), nil)
	assertRedisSetEqual(t, store, store.nodeKey("node-b"), []string{"sbx-1"})
	assertRedisKeyHasPositiveTTL(t, store, store.nodeKey("node-b"))

	if err := store.Record("", Node{ID: "node-c", Endpoint: "http://node-c"}, time.Now(), epoch); err != nil {
		t.Fatalf("record blank sandbox failed: %v", err)
	}
	if err := store.Record("sbx-blank-node", Node{Endpoint: "http://node-c"}, time.Now(), epoch); err != nil {
		t.Fatalf("record blank node failed: %v", err)
	}
	if err := store.Record("sbx-blank-endpoint", Node{ID: "node-c"}, time.Now(), epoch); err != nil {
		t.Fatalf("record blank endpoint failed: %v", err)
	}
	assertRedisMissing(t, store, "sbx-blank-node")
	assertRedisMissing(t, store, "sbx-blank-endpoint")
	assertRedisSetEqual(t, store, store.nodeKey("node-c"), nil)

	// Existing malformed JSON should not block a Record; the new binding is written.
	if err := store.client.Set(context.Background(), store.bindingKey("malformed"), "not-json", time.Minute).Err(); err != nil {
		t.Fatalf("write malformed binding failed: %v", err)
	}
	if err := store.Record("malformed", nodeA, time.Now(), epoch); err != nil {
		t.Fatalf("record over malformed binding failed: %v", err)
	}
	assertRedisBinding(t, store, "malformed", nodeA)
	assertRedisSetEqual(t, store, store.nodeKey("node-a"), []string{"malformed"})
}

func TestRedisBindingStoreReconcileCases(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	epoch := allocateRedisEpochForTest(t, store)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	nodeC := Node{ID: "node-c", Endpoint: "http://node-c"}

	// Build initial state with a stale binding for node-a, two active node-b bindings,
	// and one node-c binding that will be moved by ReconcileNode.
	for sandboxID, node := range map[string]Node{"stale-a": nodeA, "keep-b": nodeB, "drop-b": nodeB, "move-c-to-b": nodeC} {
		if err := store.Record(sandboxID, node, time.Now(), epoch); err != nil {
			t.Fatalf("seed record %s failed: %v", sandboxID, err)
		}
	}

	if err := store.ReconcileNode(Node{ID: " node-b ", Endpoint: " http://node-b "}, []string{"keep-b", "new-b", "move-c-to-b", "keep-b", ""}, time.Now(), epoch); err != nil {
		t.Fatalf("reconcile node-b failed: %v", err)
	}

	assertRedisBinding(t, store, "keep-b", nodeB)
	assertRedisBinding(t, store, "new-b", nodeB)
	assertRedisBinding(t, store, "move-c-to-b", nodeB)
	assertRedisMissing(t, store, "drop-b")
	assertRedisBinding(t, store, "stale-a", nodeA)
	assertRedisSetEqual(t, store, store.nodeKey("node-b"), []string{"keep-b", "new-b", "move-c-to-b"})
	assertRedisSetEqual(t, store, store.nodeKey("node-c"), nil)
	assertRedisSetEqual(t, store, store.nodeKey("node-a"), []string{"stale-a"})
	for _, sandboxID := range []string{"keep-b", "new-b", "move-c-to-b"} {
		assertRedisBindingHasPositiveTTL(t, store, sandboxID)
	}
	assertRedisKeyHasPositiveTTL(t, store, store.nodeKey("node-b"))

	// If a node reverse index has a stale sandbox whose binding now points to another node,
	// empty reconcile should remove only the reverse-index entry and must not delete that binding.
	if err := store.Record("foreign", nodeB, time.Now(), epoch); err != nil {
		t.Fatalf("record foreign failed: %v", err)
	}
	if err := store.client.SAdd(context.Background(), store.nodeKey("node-a"), "foreign").Err(); err != nil {
		t.Fatalf("inject stale reverse-index entry failed: %v", err)
	}
	if err := store.ReconcileNode(nodeA, nil, time.Now(), epoch); err != nil {
		t.Fatalf("reconcile node-a failed: %v", err)
	}
	assertRedisMissing(t, store, "stale-a")
	assertRedisBinding(t, store, "foreign", nodeB)
	assertRedisSetEqual(t, store, store.nodeKey("node-a"), nil)
	assertRedisSetEqual(t, store, store.nodeKey("node-b"), []string{"keep-b", "new-b", "move-c-to-b", "foreign"})

	// Invalid node inputs should be ignored.
	if err := store.ReconcileNode(Node{Endpoint: "http://missing-id"}, []string{"ignored"}, time.Now(), epoch); err != nil {
		t.Fatalf("reconcile missing id failed: %v", err)
	}
	assertRedisMissing(t, store, "ignored")
	if err := store.ReconcileNode(Node{ID: "node-no-endpoint"}, []string{"ignored-no-endpoint"}, time.Now(), epoch); err != nil {
		t.Fatalf("reconcile missing endpoint failed: %v", err)
	}
	assertRedisMissing(t, store, "ignored-no-endpoint")
	if redisExists(t, store, store.bindingKey("ignored-no-endpoint")) {
		t.Fatal("expected reconcile with non-empty desired list and empty endpoint not to write a phantom binding key")
	}
}

func TestRedisBindingStoreFencesStaleWrites(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	now := time.Now()

	token1, err := storeA.NextEpoch(formatElectionTerm(1))
	if err != nil || token1.Epoch != 1 || token1.Token == "" {
		t.Fatalf("first token = (%+v, %v); want epoch 1 with a token", token1, err)
	}
	if err := storeA.Record("sbx-1", nodeA, now, token1); err != nil {
		t.Fatalf("record at epoch 1 failed: %v", err)
	}
	token2, err := storeB.NextEpoch(formatElectionTerm(2))
	if err != nil || token2.Epoch != 2 || token2.Token == "" || token2.Token == token1.Token {
		t.Fatalf("second token = (%+v, %v); want epoch 2 with a fresh token", token2, err)
	}

	if err := storeA.Record("sbx-1", nodeB, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale record error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)
	if err := storeA.Record("sbx-stale", nodeB, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale insert error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-stale")
	if err := storeA.Record("sbx-token-mismatch", nodeB, now, FenceToken{Epoch: token2.Epoch, Token: token1.Token}); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("token mismatch error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-token-mismatch")
	if err := storeA.Record("sbx-zero-token", nodeB, now, FenceToken{}); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("zero token error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-zero-token")

	if err := storeA.ReconcileNode(nodeA, nil, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)
	assertRedisSetEqual(t, storeB, storeB.nodeKey("node-a"), []string{"sbx-1"})
	if err := storeA.ReconcileNode(nodeB, []string{"sbx-stale-reconcile"}, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile insert error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-stale-reconcile")

	if err := storeB.Record("sbx-current", nodeB, now, token2); err != nil {
		t.Fatalf("current epoch record failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-current", nodeB)
	if err := storeB.ReconcileNode(nodeA, []string{"sbx-1", "sbx-3"}, now, token2); err != nil {
		t.Fatalf("current epoch reconcile failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-3", nodeA)

	raw, err := storeB.client.Get(context.Background(), storeB.bindingKey("sbx-current")).Bytes()
	if err != nil {
		t.Fatalf("read fenced binding failed: %v", err)
	}
	var record redisBindingRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("decode fenced binding failed: %v", err)
	}
	if record.Epoch != token2.Epoch {
		t.Fatalf("binding epoch = %d; want %d", record.Epoch, token2.Epoch)
	}

	if err := storeB.client.Del(context.Background(), storeB.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	if err := storeB.Record("sbx-missing-fence", nodeB, now, token2); !errors.Is(err, ErrBindingFenceMissing) {
		t.Fatalf("write without an installed fence error = %v; want ErrBindingFenceMissing", err)
	}
	assertRedisMissing(t, storeB, "sbx-missing-fence")
	if err := storeB.ReconcileNode(nodeA, nil, now, token2); !errors.Is(err, ErrBindingFenceMissing) {
		t.Fatalf("reconcile without an installed fence error = %v; want ErrBindingFenceMissing", err)
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)

	token3, err := storeB.NextEpoch(formatElectionTerm(3))
	if err != nil || token3.Epoch != 3 || token3.Token == "" || token3.Token == token2.Token {
		t.Fatalf("recovered token = (%+v, %v); want epoch 3 with a fresh token", token3, err)
	}
	fence := readRedisFenceForTest(t, storeB)
	if fence.Epoch != 3 || fence.Token != token3.Token || fence.Term != formatElectionTerm(3) || fence.MaxTerm != formatElectionTerm(3) {
		t.Fatalf("installed fence = %+v; want epoch 3 term %s", fence, formatElectionTerm(3))
	}
	if err := storeA.Record("sbx-old-epoch", nodeB, now, token2); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old epoch after recovery error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-old-epoch")
	if err := storeB.Record("sbx-new-epoch", nodeB, now, token3); err != nil {
		t.Fatalf("record at recovered epoch failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-new-epoch", nodeB)

	legacy := `{"node":{"node_id":"node-a","endpoint":"http://node-a"}}`
	if err := storeB.client.Set(context.Background(), storeB.bindingKey("legacy"), legacy, time.Minute).Err(); err != nil {
		t.Fatalf("write legacy binding failed: %v", err)
	}
	assertRedisBinding(t, storeB, "legacy", nodeA)
}

func TestRedisBindingStoreFenceLossDoesNotReissueToken(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	now := time.Now()

	// The first leader allocates epoch 1 while its first Record is still in
	// flight, so no binding carries the acquisition yet.
	tokenA, err := storeA.NextEpoch(formatElectionTerm(1))
	if err != nil || tokenA.Epoch != 1 || tokenA.Token == "" {
		t.Fatalf("first token = (%+v, %v); want epoch 1 with a token", tokenA, err)
	}
	for _, key := range []string{storeA.epochKey(), storeA.epochStateKey()} {
		if err := storeA.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}

	// The next leader recovers the same epoch number from the empty binding
	// set, but its acquisition gets a fresh unique token.
	tokenB, err := storeB.NextEpoch(formatElectionTerm(2))
	if err != nil || tokenB.Epoch != 1 || tokenB.Token == "" || tokenB.Token == tokenA.Token {
		t.Fatalf("recovered token = (%+v, %v); want epoch 1 with a fresh token", tokenB, err)
	}
	if err := storeA.Record("sbx-delayed", nodeA, now, tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed record error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-delayed")
	if err := storeA.ReconcileNode(nodeA, []string{"sbx-delayed-reconcile"}, now, tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed reconcile error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-delayed-reconcile")
	assertRedisSetEqual(t, storeB, storeB.nodeKey("node-a"), nil)
	if err := storeB.Record("sbx-current", nodeB, now, tokenB); err != nil {
		t.Fatalf("current token record failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-current", nodeB)
}

func TestRedisBindingStoreGuardsAllocationByElectionTerm(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()
	term5 := formatElectionTerm(5)
	term6 := formatElectionTerm(6)

	token5, err := storeA.NextEpoch(term5)
	if err != nil || token5.Epoch != 1 || token5.Token == "" {
		t.Fatalf("acquire term 5 = (%+v, %v); want epoch 1 with a token", token5, err)
	}
	retry, err := storeB.NextEpoch(term5)
	if err != nil || retry != token5 {
		t.Fatalf("retry of term 5 = (%+v, %v); want %+v", retry, err, token5)
	}
	fence5 := readRedisFenceForTest(t, storeA)
	if fence5.Epoch != 1 || fence5.Token != token5.Token || fence5.Term != term5 || fence5.MaxTerm != term5 {
		t.Fatalf("term 5 fence = %+v", fence5)
	}

	if _, err := storeB.NextEpoch(formatElectionTerm(3)); !errors.Is(err, ErrStaleElectionTerm) {
		t.Fatalf("older term error = %v; want ErrStaleElectionTerm", err)
	}
	if after := readRedisFenceForTest(t, storeA); after != fence5 {
		t.Fatalf("stale term changed fence: got %+v want %+v", after, fence5)
	}
	if err := storeA.Record("sbx-current", nodeA, now, token5); err != nil {
		t.Fatalf("current term record after stale allocation failed: %v", err)
	}

	token6, err := storeB.NextEpoch(term6)
	if err != nil || token6.Epoch != 2 || token6.Token == token5.Token {
		t.Fatalf("newer term = (%+v, %v); want epoch 2 with a fresh token", token6, err)
	}

	standalone, err := storeA.NextEpoch("")
	if err != nil || standalone.Epoch != 3 || standalone.Token == token6.Token {
		t.Fatalf("single-writer allocation = (%+v, %v); want epoch 3 with a fresh token", standalone, err)
	}
	fenceAfterStandalone := readRedisFenceForTest(t, storeA)
	if fenceAfterStandalone.Term != "" || fenceAfterStandalone.MaxTerm != term6 {
		t.Fatalf("single-writer fence = %+v; want empty term and max term %s", fenceAfterStandalone, term6)
	}
	if _, err := storeB.NextEpoch(term6); !errors.Is(err, ErrStaleElectionTerm) {
		t.Fatalf("term superseded by single-writer error = %v; want ErrStaleElectionTerm", err)
	}
	token7, err := storeB.NextEpoch(formatElectionTerm(7))
	if err != nil || token7.Epoch != 4 {
		t.Fatalf("term newer than single-writer fence = (%+v, %v); want epoch 4", token7, err)
	}
}

func TestRedisBindingStoreFenceLossKeepsElectionTermHighWater(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()
	term11 := formatElectionTerm(11)
	term12 := formatElectionTerm(12)
	term13 := formatElectionTerm(13)
	term14 := formatElectionTerm(14)

	token12, err := storeA.NextEpoch(term12)
	if err != nil || token12.Epoch != 1 || token12.Term != term12 {
		t.Fatalf("term 12 token = (%+v, %v); want epoch 1 term 12", token12, err)
	}
	if err := storeA.client.Del(context.Background(), storeA.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}

	// The high-water term survives losing the fence key: both an older term
	// and an equal term are rejected instead of reinstalling themselves.
	for _, rejected := range []string{term11, term12} {
		if _, err := storeB.NextEpoch(rejected); !errors.Is(err, ErrStaleElectionTerm) {
			t.Fatalf("term %s after fence loss error = %v; want ErrStaleElectionTerm", rejected, err)
		}
		if redisExists(t, storeB, storeB.epochKey()) {
			t.Fatalf("stale allocator for term %s installed a fence after fence loss", rejected)
		}
	}
	state := readRedisEpochStateForTest(t, storeB)
	if state.MaxEpoch != 1 || state.MaxTerm != term12 || state.Mode != "election" || state.ModeEpoch != 0 {
		t.Fatalf("epoch state = %+v; want max epoch 1 max term %s election epoch 0", state, term12)
	}

	// A strictly newer term can install over the recovered state.
	reinstalled, err := storeB.NextEpoch(term13)
	if err != nil || reinstalled.Epoch != 2 || reinstalled.Term != term13 || reinstalled.Token == token12.Token {
		t.Fatalf("term 13 install = (%+v, %v); want epoch 2 term 13 with a fresh token", reinstalled, err)
	}
	if err := storeB.Record("sbx-13", nodeA, now, reinstalled); err != nil {
		t.Fatalf("record after fence reinstall failed: %v", err)
	}

	// Losing both fence and epoch-state keys still recovers term 13 from the
	// bindings written under it.
	for _, key := range []string{storeB.epochKey(), storeB.epochStateKey()} {
		if err := storeB.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	for _, rejected := range []string{term12, term13} {
		if _, err := storeA.NextEpoch(rejected); !errors.Is(err, ErrStaleElectionTerm) {
			t.Fatalf("term %s after binding-only recovery error = %v; want ErrStaleElectionTerm", rejected, err)
		}
		if redisExists(t, storeA, storeA.epochKey()) {
			t.Fatalf("stale allocator for term %s installed a fence after binding-only recovery", rejected)
		}
	}
	recovered, err := storeA.NextEpoch(term14)
	if err != nil || recovered.Epoch != 3 || recovered.Term != term14 || recovered.Token == reinstalled.Token {
		t.Fatalf("term 14 recovery = (%+v, %v); want epoch 3 term 14 with a fresh token", recovered, err)
	}
}

func TestRedisBindingStoreFreshInitializeRejectsOppositePendingMode(t *testing.T) {
	t.Run("standalone installs before pending election", func(t *testing.T) {
		store := newRedisBindingStoreForTest(t, 5*time.Second)
		ctx, cancel := store.context()
		defer cancel()
		observed, err := store.readModeState(ctx)
		if err != nil || observed.Mode != "" || observed.ModeEpoch != 0 {
			t.Fatalf("fresh observed mode = (%+v, %v); want empty mode 0", observed, err)
		}
		standalone, err := store.NextEpoch("")
		if err != nil || standalone.Epoch != 1 {
			t.Fatalf("standalone token = (%+v, %v); want epoch 1", standalone, err)
		}
		if _, err := store.nextEpochObserved(ctx, formatElectionTerm(5), observed.Mode, observed.ModeEpoch); !errors.Is(err, ErrBindingModeChanged) {
			t.Fatalf("delayed election error = %v; want ErrBindingModeChanged", err)
		}
		if fence := readRedisFenceForTest(t, store); fence.Token != standalone.Token || fence.Term != "" {
			t.Fatalf("delayed election changed fence: %+v", fence)
		}
	})

	t.Run("election installs before pending standalone", func(t *testing.T) {
		store := newRedisBindingStoreForTest(t, 5*time.Second)
		ctx, cancel := store.context()
		defer cancel()
		observed, err := store.readModeState(ctx)
		if err != nil || observed.Mode != "" || observed.ModeEpoch != 0 {
			t.Fatalf("fresh observed mode = (%+v, %v); want empty mode 0", observed, err)
		}
		election, err := store.NextEpoch(formatElectionTerm(5))
		if err != nil || election.Epoch != 1 {
			t.Fatalf("election token = (%+v, %v); want epoch 1", election, err)
		}
		if _, err := store.nextEpochObserved(ctx, "", observed.Mode, observed.ModeEpoch); !errors.Is(err, ErrBindingModeChanged) {
			t.Fatalf("delayed standalone error = %v; want ErrBindingModeChanged", err)
		}
		if fence := readRedisFenceForTest(t, store); fence.Token != election.Token || fence.Term != formatElectionTerm(5) {
			t.Fatalf("delayed standalone changed fence: %+v", fence)
		}
	})
	t.Run("two same-mode fresh election callers use term ordering", func(t *testing.T) {
		store := newRedisBindingStoreForTest(t, 5*time.Second)
		ctx, cancel := store.context()
		defer cancel()
		observed, err := store.readModeState(ctx)
		if err != nil || observed.Mode != "" || observed.ModeEpoch != 0 {
			t.Fatalf("fresh observed mode = (%+v, %v); want empty mode 0", observed, err)
		}
		token10, err := store.nextEpochObserved(ctx, formatElectionTerm(10), observed.Mode, observed.ModeEpoch)
		if err != nil || token10.Epoch != 1 || token10.Term != formatElectionTerm(10) {
			t.Fatalf("term 10 token = (%+v, %v); want epoch 1 term 10", token10, err)
		}
		token11, err := store.nextEpochObserved(ctx, formatElectionTerm(11), observed.Mode, observed.ModeEpoch)
		if err != nil || token11.Epoch != 2 || token11.Term != formatElectionTerm(11) || token11.Token == token10.Token {
			t.Fatalf("term 11 token = (%+v, %v); want epoch 2 term 11", token11, err)
		}
	})
}

func TestRedisBindingStoreElectionAllocationRejectsStandaloneTransition(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()
	term10 := formatElectionTerm(10)
	term11 := formatElectionTerm(11)
	term12 := formatElectionTerm(12)

	token10, err := storeA.NextEpoch(term10)
	if err != nil || token10.Epoch != 1 || token10.Term != term10 {
		t.Fatalf("term 10 token = (%+v, %v); want epoch 1 term 10", token10, err)
	}

	// Term 11 observes the election mode epoch, then pauses before its
	// allocate script runs while single-writer mode takes over.
	ctx, cancel := storeA.context()
	defer cancel()
	observed, err := storeA.readModeState(ctx)
	if err != nil || observed.Mode != "election" || observed.ModeEpoch != 0 {
		t.Fatalf("observed mode = (%+v, %v); want election epoch 0", observed, err)
	}
	standalone, err := storeB.NextEpoch("")
	if err != nil || standalone.Epoch != 2 || standalone.Term != term10 {
		t.Fatalf("single-writer token = (%+v, %v); want epoch 2 term %s", standalone, err, term10)
	}
	if _, err := storeB.nextEpochObserved(ctx, term11, observed.Mode, observed.ModeEpoch); !errors.Is(err, ErrBindingModeChanged) {
		t.Fatalf("delayed term 11 error = %v; want ErrBindingModeChanged", err)
	}
	if fence := readRedisFenceForTest(t, storeB); fence.Token != standalone.Token || fence.Term != "" {
		t.Fatalf("delayed term 11 changed fence: %+v", fence)
	}
	if err := storeB.Record("sbx-standalone", nodeA, now, standalone); err != nil {
		t.Fatalf("single-writer record after delayed allocation failed: %v", err)
	}

	// A new election acquisition after the mode switch observes the new mode
	// epoch and takes over the fence.
	token12, err := storeB.NextEpoch(term12)
	if err != nil || token12.Epoch != 3 || token12.Term != term12 || token12.Token == standalone.Token {
		t.Fatalf("term 12 token = (%+v, %v); want epoch 3 term 12", token12, err)
	}
	if err := storeB.Record("sbx-election", nodeA, now, standalone); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old single-writer write error = %v; want ErrStaleBindingEpoch", err)
	}
}

func TestServiceRecoversSingleWriterFenceAfterKeyDeletion(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 30*time.Second)
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	leader := &nonLeadership{}
	svc := NewService(nil, registry, NewStrategy("round_robin"), store, leader.ServiceOption())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- leader.Run(ctx, svc, registry, func() { close(served) }, nil)
	}()
	select {
	case <-served:
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer scheduler did not start serving")
	}
	initial := leader.FenceToken()
	if initial.Epoch != 1 || initial.Token == "" {
		t.Fatalf("initial single-writer fence = %+v; want epoch 1 with a token", initial)
	}
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	if _, err := svc.RecordAssignment(context.Background(), &schedulerv1.RecordAssignmentRequest{
		SandboxId: "sbx-recovered",
		Node:      (&Node{ID: "node-a", Endpoint: "http://node-a"}).ToProto(),
	}); err != nil {
		t.Fatalf("record assignment after fence deletion failed: %v", err)
	}
	got, ok, err := store.Get("sbx-recovered", time.Now())
	if err != nil || !ok || got.ID != "node-a" {
		t.Fatalf("binding after fence recovery = (%+v, %v, %v); want node-a", got, ok, err)
	}
	recovered := leader.FenceToken()
	if recovered.Epoch != 2 || recovered.Token == "" || recovered.Token == initial.Token {
		t.Fatalf("recovered single-writer fence = %+v; want epoch 2 with a fresh token", recovered)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("single-writer run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer run did not stop")
	}
}

func TestRedisBindingStoreDelayedInstallerDoesNotAdvanceFence(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	now := time.Now()

	// A starts installing over an absent fence, then pauses before its
	// install step runs.
	res, err := storeA.runAllocateEpoch(context.Background(), formatElectionTerm(4), 0, "delayed-token", "", "", 0)
	if err != nil || res.Status != "absent" {
		t.Fatalf("initial probe = (%+v, %v); want absent", res, err)
	}

	// B takes over and installs epoch 1 while A is paused.
	tokenB, err := storeB.NextEpoch(formatElectionTerm(5))
	if err != nil || tokenB.Epoch != 1 || tokenB.Token == "" {
		t.Fatalf("B token = (%+v, %v); want epoch 1", tokenB, err)
	}

	// A resumes its install step with a recovered candidate epoch. The fence
	// already belongs to a newer term, so A's install must not advance it.
	res, err = storeA.runAllocateEpoch(context.Background(), formatElectionTerm(4), 1, "delayed-token", "", "", 0)
	if err != nil || res.Status != "stale_term" {
		t.Fatalf("resumed install = (%+v, %v); want stale_term", res, err)
	}
	fence := readRedisFenceForTest(t, storeA)
	if fence.Epoch != 1 || fence.Token != tokenB.Token || fence.Term != formatElectionTerm(5) {
		t.Fatalf("fence after delayed installer = %+v; want B's epoch 1", fence)
	}
	if err := storeB.Record("sbx-b", nodeB, now, tokenB); err != nil {
		t.Fatalf("B record after delayed installer failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-b", nodeB)
}

func TestRedisBindingStoreRecoveryRequiresCurrentGeneration(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()

	tokenA, err := storeA.NextEpoch("")
	if err != nil || tokenA.Epoch != 1 {
		t.Fatalf("standalone token A = (%+v, %v); want epoch 1", tokenA, err)
	}
	if _, err := storeA.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("recovery with fence present error = %v; want ErrStaleBindingEpoch", err)
	}
	if err := storeA.client.Del(context.Background(), storeA.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	tokenB, err := storeB.NextEpoch("")
	if err != nil || tokenB.Epoch != 2 || tokenB.Token == tokenA.Token {
		t.Fatalf("replacement token B = (%+v, %v); want epoch 2 with a fresh token", tokenB, err)
	}
	if _, err := storeA.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery with replacement fence error = %v; want ErrStaleBindingEpoch", err)
	}
	if fence := readRedisFenceForTest(t, storeA); fence.Epoch != 2 || fence.Token != tokenB.Token {
		t.Fatalf("delayed recovery changed fence: %+v", fence)
	}
	if err := storeA.client.Del(context.Background(), storeA.epochKey()).Err(); err != nil {
		t.Fatalf("delete replacement epoch key failed: %v", err)
	}
	if _, err := storeA.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery after state advance error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, storeA, storeA.epochKey()) {
		t.Fatal("delayed recovery installed a fence over newer durable state")
	}
	recoveredB, err := storeB.RecoverEpoch(tokenB)
	if err != nil || recoveredB.Epoch != 3 || recoveredB.Token == "" || recoveredB.Token == tokenB.Token {
		t.Fatalf("replacement recovery token = (%+v, %v); want epoch 3 with a fresh token", recoveredB, err)
	}
	if err := storeB.Record("sbx-b", nodeA, now, recoveredB); err != nil {
		t.Fatalf("record with recovered replacement token failed: %v", err)
	}
	if err := storeA.Record("sbx-old", nodeA, now, tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old writer record error = %v; want ErrStaleBindingEpoch", err)
	}
}

func TestRedisBindingStoreDelayedScanAdvancesPastDurableEpoch(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	term10 := formatElectionTerm(10)
	term11 := formatElectionTerm(11)

	token10, err := store.NextEpoch(term10)
	if err != nil || token10.Epoch != 1 {
		t.Fatalf("term 10 token = (%+v, %v); want epoch 1", token10, err)
	}
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	// A delayed caller scanned before the first install and carries candidate
	// epoch 1 while durable state already reached max_epoch 1.
	res, err := store.runAllocateEpoch(context.Background(), term11, 1, "delayed-scan-token", "", "", 0)
	if err != nil || res.Status != "installed" || res.Epoch != 2 || res.Token != "delayed-scan-token" || res.MaxTerm != term11 {
		t.Fatalf("delayed scan install = (%+v, %v); want epoch 2 with term 11", res, err)
	}
	if fence := readRedisFenceForTest(t, store); fence.Epoch != 2 || fence.Token != "delayed-scan-token" || fence.Term != term11 {
		t.Fatalf("fence after delayed scan install = %+v", fence)
	}
	state := readRedisEpochStateForTest(t, store)
	if state.MaxEpoch != 2 || state.MaxTerm != term11 {
		t.Fatalf("state after delayed scan install = %+v; want max epoch 2 term %s", state, term11)
	}
}

func TestRedisBindingStoreRecoveryRejectsSameEpochDifferentToken(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()

	tokenA, err := storeA.NextEpoch("")
	if err != nil || tokenA.Epoch != 1 || tokenA.Token == "" {
		t.Fatalf("standalone token A = (%+v, %v); want epoch 1 with a token", tokenA, err)
	}
	if state := readRedisEpochStateForTest(t, storeA); state.Token != tokenA.Token || state.MaxEpoch != 1 {
		t.Fatalf("state after A allocation = %+v; want max epoch 1 token %q", state, tokenA.Token)
	}

	// Both metadata keys disappear while no bindings exist, and B starts.
	for _, key := range []string{storeA.epochKey(), storeA.epochStateKey()} {
		if err := storeA.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	tokenB, err := storeB.NextEpoch("")
	if err != nil || tokenB.Epoch != 1 || tokenB.Token == "" || tokenB.Token == tokenA.Token {
		t.Fatalf("replacement token B = (%+v, %v); want epoch 1 with a fresh token", tokenB, err)
	}

	// Just the fence key disappears while B's durable state stays intact.
	if err := storeA.client.Del(context.Background(), storeA.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	if _, err := storeA.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old writer recovery with a different state token error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, storeA, storeA.epochKey()) {
		t.Fatal("old writer installed a fence against another writer's durable state")
	}
	recoveredB, err := storeB.RecoverEpoch(tokenB)
	if err != nil || recoveredB.Epoch != 2 || recoveredB.Token == "" || recoveredB.Token == tokenB.Token {
		t.Fatalf("current writer recovery = (%+v, %v); want epoch 2 with a fresh token", recoveredB, err)
	}
	if state := readRedisEpochStateForTest(t, storeB); state.Token != recoveredB.Token || state.MaxEpoch != 2 {
		t.Fatalf("state after recovery = %+v; want max epoch 2 token %q", state, recoveredB.Token)
	}
	if err := storeB.Record("sbx-b", nodeA, now, recoveredB); err != nil {
		t.Fatalf("current writer record after recovery failed: %v", err)
	}
	if err := storeA.Record("sbx-a", nodeA, now, tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old writer record error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-a")
}

func TestRedisBindingStoreRecoveryRetryReturnsReplacement(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()

	token1, err := store.NextEpoch("")
	if err != nil || token1.Epoch != 1 || token1.Token == "" {
		t.Fatalf("initial token = (%+v, %v); want epoch 1 with a token", token1, err)
	}
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	// The first recovery commits in Redis but its reply is lost, so the caller
	// still only knows the failed token.
	replacement, err := store.RecoverEpoch(token1)
	if err != nil || replacement.Epoch != 2 || replacement.Token == "" || replacement.Token == token1.Token {
		t.Fatalf("first recovery = (%+v, %v); want epoch 2 with a fresh token", replacement, err)
	}
	fence := readRedisFenceForTest(t, store)
	if fence.PrevEpoch != token1.Epoch || fence.PrevToken != token1.Token {
		t.Fatalf("recovered fence predecessor = (%d, %q); want (%d, %q)", fence.PrevEpoch, fence.PrevToken, token1.Epoch, token1.Token)
	}
	retried, err := store.RecoverEpoch(token1)
	if err != nil || retried != replacement {
		t.Fatalf("retried recovery = (%+v, %v); want existing replacement %+v", retried, err, replacement)
	}
	if after := readRedisFenceForTest(t, store); after != fence {
		t.Fatalf("retried recovery changed fence: got %+v want %+v", after, fence)
	}
	if err := store.Record("sbx-recovered", node, now, replacement); err != nil {
		t.Fatalf("record with replacement token failed: %v", err)
	}
	if err := store.Record("sbx-old", node, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old token record error = %v; want ErrStaleBindingEpoch", err)
	}
	if _, err := store.RecoverEpoch(FenceToken{Epoch: token1.Epoch, Token: "different-token"}); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("unrelated failed token recovery error = %v; want ErrStaleBindingEpoch", err)
	}
}

func TestRedisBindingStoreRecoveryRejectsNewerLiveBindings(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()

	// A delayed standalone writer holds epoch 5.
	var delayed FenceToken
	for epoch := int64(1); epoch <= 5; epoch++ {
		token, err := storeA.NextEpoch("")
		if err != nil || token.Epoch != epoch {
			t.Fatalf("standalone token %d = (%+v, %v); want epoch %d", epoch, token, err, epoch)
		}
		delayed = token
	}
	// Election writers advance to epoch 9 and publish a binding under term 12.
	var election FenceToken
	for _, term := range []uint64{9, 10, 11, 12} {
		token, err := storeB.NextEpoch(formatElectionTerm(term))
		if err != nil {
			t.Fatalf("election term %d allocation failed: %v", term, err)
		}
		election = token
	}
	if election.Epoch != 9 || election.Term != formatElectionTerm(12) {
		t.Fatalf("election token = %+v; want epoch 9 term %s", election, formatElectionTerm(12))
	}
	if err := storeB.Record("sbx-election", nodeA, now, election); err != nil {
		t.Fatalf("election record failed: %v", err)
	}

	// Both metadata keys disappear; only the newer live binding remains.
	for _, key := range []string{storeA.epochKey(), storeA.epochStateKey()} {
		if err := storeA.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	if _, err := storeA.RecoverEpoch(delayed); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed writer recovery with newer live binding error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, storeA, storeA.epochKey()) {
		t.Fatal("delayed writer installed a fence over newer live bindings")
	}
	// A later election acquisition still recovers from the live binding.
	next, err := storeB.NextEpoch(formatElectionTerm(13))
	if err != nil || next.Epoch != 10 || next.Term != formatElectionTerm(13) {
		t.Fatalf("later election token = (%+v, %v); want epoch 10 term %s", next, err, formatElectionTerm(13))
	}
	if err := storeA.Record("sbx-delayed", nodeA, now, delayed); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed writer record error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-delayed")

	// When durable state is missing, live bindings cannot prove which writer
	// owns the failed generation: recovery fails closed and leaves metadata
	// untouched until a fresh acquisition installs a new fence.
	storeC := newRedisBindingStoreForTest(t, 5*time.Second)
	tokenC, err := storeC.NextEpoch("")
	if err != nil || tokenC.Epoch != 1 {
		t.Fatalf("standalone token C = (%+v, %v); want epoch 1", tokenC, err)
	}
	if err := storeC.Record("sbx-c", nodeA, now, tokenC); err != nil {
		t.Fatalf("standalone record failed: %v", err)
	}
	for _, key := range []string{storeC.epochKey(), storeC.epochStateKey()} {
		if err := storeC.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	if _, err := storeC.RecoverEpoch(tokenC); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("state-missing recovery error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, storeC, storeC.epochKey()) || redisExists(t, storeC, storeC.epochStateKey()) {
		t.Fatal("state-missing recovery installed metadata")
	}
	nextC, err := storeC.NextEpoch("")
	if err != nil || nextC.Epoch != 2 || nextC.Token == "" || nextC.Token == tokenC.Token {
		t.Fatalf("fresh acquisition after state loss = (%+v, %v); want epoch 2 with a fresh token", nextC, err)
	}
	if err := storeC.Record("sbx-c-recovered", nodeA, now, nextC); err != nil {
		t.Fatalf("record after state loss failed: %v", err)
	}
}

func TestRedisBindingStoreRecoveryFailsClosedWhenMetadataLost(t *testing.T) {
	storeA := newRedisBindingStoreForTest(t, 5*time.Second)
	storeB := connectRedisBindingStoreForTest(t, storeA, 5*time.Second)
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	now := time.Now()

	tokenA, err := storeA.NextEpoch("")
	if err != nil || tokenA.Epoch != 1 || tokenA.Token == "" {
		t.Fatalf("standalone token A = (%+v, %v); want epoch 1 with a token", tokenA, err)
	}
	// Both metadata keys are lost while no bindings exist; B starts at the same
	// epoch number with its own token and records a live binding.
	for _, key := range []string{storeA.epochKey(), storeA.epochStateKey()} {
		if err := storeA.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	tokenB, err := storeB.NextEpoch("")
	if err != nil || tokenB.Epoch != 1 || tokenB.Token == "" || tokenB.Token == tokenA.Token {
		t.Fatalf("replacement token B = (%+v, %v); want epoch 1 with a fresh token", tokenB, err)
	}
	if err := storeB.Record("sbx-b", nodeB, now, tokenB); err != nil {
		t.Fatalf("record under B failed: %v", err)
	}
	// Both keys disappear again; A's delayed recovery cannot prove ownership
	// from live bindings alone because B owns the same epoch under another token.
	for _, key := range []string{storeA.epochKey(), storeA.epochStateKey()} {
		if err := storeA.client.Del(context.Background(), key).Err(); err != nil {
			t.Fatalf("delete %s failed: %v", key, err)
		}
	}
	if _, err := storeA.RecoverEpoch(tokenA); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery after metadata loss error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, storeA, storeA.epochKey()) || redisExists(t, storeA, storeA.epochStateKey()) {
		t.Fatal("delayed recovery installed metadata after metadata loss")
	}
	assertRedisBinding(t, storeA, "sbx-b", nodeB)
	if err := storeA.Record("sbx-a", nodeA, now, tokenA); !errors.Is(err, ErrBindingFenceMissing) {
		t.Fatalf("write after metadata loss error = %v; want ErrBindingFenceMissing", err)
	}
}

func TestRedisBindingStoreRecoveryRestoresPredecessorAfterFenceEviction(t *testing.T) {
	store := newRedisBindingStoreForTest(t, 5*time.Second)
	node := Node{ID: "node-a", Endpoint: "http://node-a"}
	now := time.Now()

	token1, err := store.NextEpoch("")
	if err != nil || token1.Epoch != 1 || token1.Token == "" {
		t.Fatalf("initial token = (%+v, %v); want epoch 1 with a token", token1, err)
	}
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	replacement, err := store.RecoverEpoch(token1)
	if err != nil || replacement.Epoch != 2 || replacement.Token == "" || replacement.Token == token1.Token {
		t.Fatalf("first recovery = (%+v, %v); want epoch 2 with a fresh token", replacement, err)
	}
	state := readRedisEpochStateForTest(t, store)
	if state.MaxEpoch != replacement.Epoch || state.Token != replacement.Token ||
		state.PrevEpoch != token1.Epoch || state.PrevToken != token1.Token {
		t.Fatalf("state after recovery = %+v; want epoch %d token %q predecessor (%d, %q)",
			state, replacement.Epoch, replacement.Token, token1.Epoch, token1.Token)
	}
	fenceBefore := readRedisFenceForTest(t, store)
	// The recovery reply was lost and the replacement fence key was evicted
	// before the retry; durable state still identifies that recovery.
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete replacement epoch key failed: %v", err)
	}
	restored, err := store.RecoverEpoch(token1)
	if err != nil || restored != replacement {
		t.Fatalf("recovery after fence eviction = (%+v, %v); want replacement %+v", restored, err, replacement)
	}
	if after := readRedisFenceForTest(t, store); after != fenceBefore {
		t.Fatalf("restored fence = %+v; want %+v", after, fenceBefore)
	}
	if err := store.Record("sbx-restored", node, now, replacement); err != nil {
		t.Fatalf("record after restored recovery failed: %v", err)
	}
	if err := store.Record("sbx-old", node, now, token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old token record error = %v; want ErrStaleBindingEpoch", err)
	}

	// An ordinary allocation clears the predecessor, so an old failed token can
	// no longer restore a fence after that allocation.
	next, err := store.NextEpoch("")
	if err != nil || next.Epoch != 3 || next.Token == "" || next.Token == replacement.Token {
		t.Fatalf("ordinary allocation after recovery = (%+v, %v); want epoch 3 with a fresh token", next, err)
	}
	if state = readRedisEpochStateForTest(t, store); state.PrevEpoch != 0 || state.PrevToken != "" {
		t.Fatalf("state after ordinary allocation = %+v; want predecessor cleared", state)
	}
	if err := store.client.Del(context.Background(), store.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	if _, err := store.RecoverEpoch(token1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("delayed recovery after ordinary allocation error = %v; want ErrStaleBindingEpoch", err)
	}
	if redisExists(t, store, store.epochKey()) {
		t.Fatal("delayed recovery installed a fence after ordinary allocation")
	}
}

type dropFirstRecoveryBindingStore struct {
	BindingStore
	dropped atomic.Bool
}

func (s *dropFirstRecoveryBindingStore) RecoverEpoch(failed FenceToken) (FenceToken, error) {
	token, err := s.BindingStore.RecoverEpoch(failed)
	if err == nil && !s.dropped.Swap(true) {
		return FenceToken{}, errors.New("recovery reply lost after commit")
	}
	return token, err
}

func TestServiceRecoversAfterDroppedRecoveryReply(t *testing.T) {
	redisStore := newRedisBindingStoreForTest(t, 30*time.Second)
	store := &dropFirstRecoveryBindingStore{BindingStore: redisStore}
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	leader := &nonLeadership{}
	svc := NewService(nil, registry, NewStrategy("round_robin"), store, leader.ServiceOption())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- leader.Run(ctx, svc, registry, func() { close(served) }, nil)
	}()
	select {
	case <-served:
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer scheduler did not start serving")
	}
	initial := leader.FenceToken()
	if initial.Epoch != 1 || initial.Token == "" {
		t.Fatalf("initial single-writer fence = %+v; want epoch 1 with a token", initial)
	}
	if err := redisStore.client.Del(context.Background(), redisStore.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	req := &schedulerv1.RecordAssignmentRequest{
		SandboxId: "sbx-first",
		Node:      (&Node{ID: "node-a", Endpoint: "http://node-a"}).ToProto(),
	}
	if _, err := svc.RecordAssignment(context.Background(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("first record after dropped recovery reply error = %v; want Unavailable", err)
	}
	if got := leader.FenceToken(); got != initial {
		t.Fatalf("leader fence after failed recovery = %+v; want failed token %+v", got, initial)
	}
	req.SandboxId = "sbx-second"
	if _, err := svc.RecordAssignment(context.Background(), req); err != nil {
		t.Fatalf("record after recovery retry failed: %v", err)
	}
	recovered := leader.FenceToken()
	if recovered.Epoch != initial.Epoch+1 || recovered.Token == "" || recovered.Token == initial.Token {
		t.Fatalf("recovered single-writer fence = %+v; want epoch %d with a fresh token", recovered, initial.Epoch+1)
	}
	got, ok, err := redisStore.Get("sbx-second", time.Now())
	if err != nil || !ok || got.ID != "node-a" {
		t.Fatalf("binding after recovery retry = (%+v, %v, %v); want node-a", got, ok, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("single-writer run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer run did not stop")
	}
}

func TestServiceRestoresReplacementAfterLostReplyAndFenceEviction(t *testing.T) {
	redisStore := newRedisBindingStoreForTest(t, 30*time.Second)
	store := &dropFirstRecoveryBindingStore{BindingStore: redisStore}
	registry := NewAtomicNodeRegistry([]Node{{ID: "node-a", Endpoint: "http://node-a"}}, 30*time.Second)
	leader := &nonLeadership{}
	svc := NewService(nil, registry, NewStrategy("round_robin"), store, leader.ServiceOption())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- leader.Run(ctx, svc, registry, func() { close(served) }, nil)
	}()
	select {
	case <-served:
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer scheduler did not start serving")
	}
	initial := leader.FenceToken()
	if initial.Epoch != 1 || initial.Token == "" {
		t.Fatalf("initial single-writer fence = %+v; want epoch 1 with a token", initial)
	}
	if err := redisStore.client.Del(context.Background(), redisStore.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	req := &schedulerv1.RecordAssignmentRequest{
		SandboxId: "sbx-first",
		Node:      (&Node{ID: "node-a", Endpoint: "http://node-a"}).ToProto(),
	}
	if _, err := svc.RecordAssignment(context.Background(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("first record after dropped recovery reply error = %v; want Unavailable", err)
	}
	// The recovery committed a replacement fence whose reply was lost, then the
	// fence key was evicted before the retry. Durable state still records the
	// failed token as the predecessor, so the retry restores the replacement.
	state := readRedisEpochStateForTest(t, redisStore)
	if state.PrevEpoch != initial.Epoch || state.PrevToken != initial.Token || state.Token == "" {
		t.Fatalf("state after dropped recovery reply = %+v; want predecessor (%d, %q)", state, initial.Epoch, initial.Token)
	}
	if err := redisStore.client.Del(context.Background(), redisStore.epochKey()).Err(); err != nil {
		t.Fatalf("delete replacement epoch key failed: %v", err)
	}
	req.SandboxId = "sbx-second"
	if _, err := svc.RecordAssignment(context.Background(), req); err != nil {
		t.Fatalf("record after fence eviction failed: %v", err)
	}
	restored := leader.FenceToken()
	if restored.Epoch != state.MaxEpoch || restored.Token != state.Token || restored.Token == initial.Token {
		t.Fatalf("restored single-writer fence = %+v; want state replacement epoch %d token %q", restored, state.MaxEpoch, state.Token)
	}
	got, ok, err := redisStore.Get("sbx-second", time.Now())
	if err != nil || !ok || got.ID != "node-a" {
		t.Fatalf("binding after restored recovery = (%+v, %v, %v); want node-a", got, ok, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("single-writer run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("single-writer run did not stop")
	}
}

func allocateRedisEpochForTest(t *testing.T, store *RedisBindingStore) FenceToken {
	t.Helper()
	token, err := store.NextEpoch(formatElectionTerm(1))
	if err != nil || token.Epoch <= 0 || token.Token == "" {
		t.Fatalf("allocate redis epoch = (%+v, %v)", token, err)
	}
	return token
}

func connectRedisBindingStoreForTest(t *testing.T, base *RedisBindingStore, ttl time.Duration) *RedisBindingStore {
	t.Helper()
	store, err := NewRedisBindingStore(base.client.Options().Addr, ttl)
	if err != nil {
		t.Fatalf("create second redis binding store failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store
}

func readRedisFenceForTest(t *testing.T, store *RedisBindingStore) redisFenceRecord {
	t.Helper()
	raw, err := store.client.Get(context.Background(), store.epochKey()).Bytes()
	if err != nil {
		t.Fatalf("read epoch fence failed: %v", err)
	}
	var fence redisFenceRecord
	if err := json.Unmarshal(raw, &fence); err != nil {
		t.Fatalf("decode epoch fence failed: %v", err)
	}
	return fence
}

func readRedisEpochStateForTest(t *testing.T, store *RedisBindingStore) redisEpochState {
	t.Helper()
	raw, err := store.client.Get(context.Background(), store.epochStateKey()).Bytes()
	if err != nil {
		t.Fatalf("read epoch state failed: %v", err)
	}
	var state redisEpochState
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("decode epoch state failed: %v", err)
	}
	return state
}

func newRedisBindingStoreForTest(t *testing.T, ttl time.Duration) *RedisBindingStore {
	t.Helper()
	addr := startRedisServerForTest(t)
	store, err := NewRedisBindingStore(addr, ttl)
	if err != nil {
		t.Fatalf("create redis binding store failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	return store
}

func startRedisServerForTest(t *testing.T) string {
	t.Helper()

	bin := strings.TrimSpace(os.Getenv("REDIS_SERVER_BIN"))
	if bin == "" {
		var err error
		bin, err = exec.LookPath("redis-server")
		if err != nil {
			t.Skip("redis-server not found; set REDIS_SERVER_BIN or install redis-server to run RedisBindingStore integration test")
		}
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate redis test port failed: %v", err)
	}
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		_ = listener.Close()
		t.Fatalf("parse redis test listener addr failed: %v", err)
	}
	_ = listener.Close()

	var output bytes.Buffer
	cmd := exec.Command(
		bin,
		"--bind", "127.0.0.1",
		"--port", port,
		"--save", "",
		"--appendonly", "no",
		"--dir", t.TempDir(),
		"--loglevel", "warning",
	)
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start redis-server failed: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	addr := net.JoinHostPort("127.0.0.1", port)
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		err := client.Ping(ctx).Err()
		cancel()
		if err == nil {
			return addr
		}
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			t.Fatalf("redis-server exited before readiness: %s", output.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	t.Fatalf("redis-server pid %s did not become ready; output: %s", strconv.Itoa(pid), output.String())
	return ""
}

func writeRawRedisBinding(t *testing.T, store *RedisBindingStore, sandboxID string, node Node) {
	t.Helper()
	value, err := marshalRedisBindingRecord(node, 0, "")
	if err != nil {
		t.Fatalf("marshal binding record failed: %v", err)
	}
	if err := store.client.Set(context.Background(), store.bindingKey(sandboxID), value, time.Minute).Err(); err != nil {
		t.Fatalf("write raw redis binding failed: %v", err)
	}
}

func assertRedisBinding(t *testing.T, store *RedisBindingStore, sandboxID string, want Node) {
	t.Helper()
	got, ok, err := store.Get(sandboxID, time.Now())
	if err != nil || !ok || got != want {
		t.Fatalf("expected %s to resolve to %+v, got (%+v, %v, %v)", strings.TrimSpace(sandboxID), want, got, ok, err)
	}
}

func assertRedisMissing(t *testing.T, store *RedisBindingStore, sandboxID string) {
	t.Helper()
	if got, ok, err := store.Get(sandboxID, time.Now()); err != nil || ok {
		t.Fatalf("expected %s to be missing, got %+v ok=%v err=%v", sandboxID, got, ok, err)
	}
}

func assertRedisBindingJSON(t *testing.T, store *RedisBindingStore, sandboxID string, want Node) {
	t.Helper()
	raw, err := store.client.Get(context.Background(), store.bindingKey(sandboxID)).Bytes()
	if err != nil {
		t.Fatalf("read raw redis binding %s failed: %v", sandboxID, err)
	}
	var record redisBindingRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("binding value for %s is not JSON: %v; raw=%q", sandboxID, err, raw)
	}
	if record.Node != want {
		t.Fatalf("unexpected JSON binding value for %s: got %+v want %+v", sandboxID, record.Node, want)
	}
}

func assertRedisBindingHasPositiveTTL(t *testing.T, store *RedisBindingStore, sandboxID string) {
	t.Helper()
	assertRedisKeyHasPositiveTTL(t, store, store.bindingKey(sandboxID))
}

func assertRedisKeyHasPositiveTTL(t *testing.T, store *RedisBindingStore, key string) {
	t.Helper()
	ttl, err := store.client.TTL(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read ttl for %s failed: %v", key, err)
	}
	if ttl <= 0 {
		t.Fatalf("expected %s to have positive ttl, got %s", key, ttl)
	}
}

func assertRedisSetEqual(t *testing.T, store *RedisBindingStore, key string, want []string) {
	t.Helper()
	got, err := store.client.SMembers(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("read redis set %s failed: %v", key, err)
	}
	sort.Strings(got)
	want = append([]string{}, want...)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("redis set %s mismatch: got %v want %v", key, got, want)
	}
}

func redisExists(t *testing.T, store *RedisBindingStore, key string) bool {
	t.Helper()
	exists, err := store.client.Exists(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("check redis key %s exists failed: %v", key, err)
	}
	return exists > 0
}
