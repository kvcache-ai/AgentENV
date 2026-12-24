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
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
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
	storeB, err := NewRedisBindingStore(storeA.client.Options().Addr, 5*time.Second)
	if err != nil {
		t.Fatalf("create second redis binding store failed: %v", err)
	}
	t.Cleanup(func() {
		_ = storeB.Close()
	})
	nodeA := Node{ID: "node-a", Endpoint: "http://node-a"}
	nodeB := Node{ID: "node-b", Endpoint: "http://node-b"}
	now := time.Now()

	epoch1, err := storeA.NextEpoch()
	if err != nil || epoch1 != 1 {
		t.Fatalf("first epoch = (%d, %v); want (1, nil)", epoch1, err)
	}
	if err := storeA.Record("sbx-1", nodeA, now, epoch1); err != nil {
		t.Fatalf("record at epoch 1 failed: %v", err)
	}
	epoch2, err := storeB.NextEpoch()
	if err != nil || epoch2 != 2 {
		t.Fatalf("second epoch = (%d, %v); want (2, nil)", epoch2, err)
	}

	if err := storeA.Record("sbx-1", nodeB, now, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale record error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)
	if err := storeA.Record("sbx-stale", nodeB, now, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale insert error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-stale")

	if err := storeA.ReconcileNode(nodeA, nil, now, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)
	assertRedisSetEqual(t, storeB, storeB.nodeKey("node-a"), []string{"sbx-1"})
	if err := storeA.ReconcileNode(nodeB, []string{"sbx-stale-reconcile"}, now, epoch1); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("stale reconcile insert error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-stale-reconcile")

	if err := storeB.Record("sbx-current", nodeB, now, epoch2); err != nil {
		t.Fatalf("current epoch record failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-current", nodeB)
	if err := storeB.ReconcileNode(nodeA, []string{"sbx-1", "sbx-3"}, now, epoch2); err != nil {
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
	if record.Epoch != epoch2 {
		t.Fatalf("binding epoch = %d; want %d", record.Epoch, epoch2)
	}

	if err := storeB.client.Del(context.Background(), storeB.epochKey()).Err(); err != nil {
		t.Fatalf("delete epoch key failed: %v", err)
	}
	if err := storeB.Record("sbx-missing-fence", nodeB, now, epoch2); err == nil {
		t.Fatal("write without an installed fence must fail")
	}
	assertRedisMissing(t, storeB, "sbx-missing-fence")
	if err := storeB.ReconcileNode(nodeA, nil, now, epoch2); err == nil {
		t.Fatal("reconcile without an installed fence must fail")
	}
	assertRedisBinding(t, storeB, "sbx-1", nodeA)

	epoch3, err := storeB.NextEpoch()
	if err != nil || epoch3 != 3 {
		t.Fatalf("recovered epoch = (%d, %v); want (3, nil)", epoch3, err)
	}
	fenceRaw, err := storeB.client.Get(context.Background(), storeB.epochKey()).Int64()
	if err != nil || fenceRaw != 3 {
		t.Fatalf("installed fence = (%d, %v); want (3, nil)", fenceRaw, err)
	}
	if err := storeA.Record("sbx-old-epoch", nodeB, now, epoch2); !errors.Is(err, ErrStaleBindingEpoch) {
		t.Fatalf("old epoch after recovery error = %v; want ErrStaleBindingEpoch", err)
	}
	assertRedisMissing(t, storeB, "sbx-old-epoch")
	if err := storeB.Record("sbx-new-epoch", nodeB, now, epoch3); err != nil {
		t.Fatalf("record at recovered epoch failed: %v", err)
	}
	assertRedisBinding(t, storeB, "sbx-new-epoch", nodeB)

	legacy := `{"node":{"node_id":"node-a","endpoint":"http://node-a"}}`
	if err := storeB.client.Set(context.Background(), storeB.bindingKey("legacy"), legacy, time.Minute).Err(); err != nil {
		t.Fatalf("write legacy binding failed: %v", err)
	}
	assertRedisBinding(t, storeB, "legacy", nodeA)
}

func allocateRedisEpochForTest(t *testing.T, store *RedisBindingStore) int64 {
	t.Helper()
	epoch, err := store.NextEpoch()
	if err != nil || epoch <= 0 {
		t.Fatalf("allocate redis epoch = (%d, %v)", epoch, err)
	}
	return epoch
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
	value, err := marshalRedisBindingRecord(node, 0)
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
