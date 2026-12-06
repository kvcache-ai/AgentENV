package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newBindingCacheTestServer(t *testing.T, schedulerClient stubSchedulerClient, ttl time.Duration) *Server {
	t.Helper()
	return newTestServer(t, schedulerClient, 5*time.Second, 1024, func(options *ServerOptions) {
		options.BindingCacheTTL = ttl
	})
}

func TestBindingCacheDisabledByDefault(t *testing.T) {
	calls := 0
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, 0)
	if server.bindingCache != nil {
		t.Fatal("zero TTL created a binding cache")
	}
	for range 2 {
		if _, err := server.lookupNode(context.Background(), "sbx-1"); err != nil {
			t.Fatalf("lookup failed: %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("LookupNode calls = %d, want 2 with the cache disabled", calls)
	}
}

func TestBindingCacheCachesSuccessfulLookupPerSandbox(t *testing.T) {
	calls := make(map[string]int)
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls[req.GetSandboxId()]++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, time.Minute)
	for _, sandboxID := range []string{"sbx-1", "sbx-1", "sbx-2"} {
		if _, err := server.lookupNode(context.Background(), sandboxID); err != nil {
			t.Fatalf("lookup %s failed: %v", sandboxID, err)
		}
	}
	if calls["sbx-1"] != 1 || calls["sbx-2"] != 1 {
		t.Fatalf("LookupNode calls = %#v, want one for each sandbox", calls)
	}
}

func TestBindingCacheExpiresLookup(t *testing.T) {
	calls := 0
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, time.Minute)
	now := time.Unix(1_800_000_000, 0)
	server.bindingCache.now = func() time.Time { return now }

	for range 2 {
		if _, err := server.lookupNode(context.Background(), "sbx-1"); err != nil {
			t.Fatalf("lookup failed: %v", err)
		}
		now = now.Add(59 * time.Second)
	}
	if calls != 1 {
		t.Fatalf("LookupNode calls before expiry = %d, want 1", calls)
	}
	now = now.Add(2 * time.Second)
	if _, err := server.lookupNode(context.Background(), "sbx-1"); err != nil {
		t.Fatalf("lookup after expiry failed: %v", err)
	}
	if calls != 2 {
		t.Fatalf("LookupNode calls after expiry = %d, want 2", calls)
	}
}

func TestBindingCacheDoesNotCacheUnavailable(t *testing.T) {
	calls := 0
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls++
			if calls == 1 {
				return nil, status.Error(codes.Unavailable, "scheduler is unavailable")
			}
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, time.Minute)
	if _, err := server.lookupNode(context.Background(), "sbx-1"); status.Code(err) != codes.Unavailable {
		t.Fatalf("first lookup error = %v, want Unavailable", err)
	}
	for range 2 {
		if _, err := server.lookupNode(context.Background(), "sbx-1"); err != nil {
			t.Fatalf("later lookup failed: %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("LookupNode calls = %d, want one retry and one cached success", calls)
	}
}

func TestBindingCacheCoalescesConcurrentMisses(t *testing.T) {
	const workers = 16
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			<-release
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, time.Minute)

	var ready sync.WaitGroup
	ready.Add(workers)
	start := make(chan struct{})
	errs := make(chan error, workers)
	for range workers {
		go func() {
			ready.Done()
			<-start
			_, err := server.lookupNode(context.Background(), "sbx-1")
			errs <- err
		}()
	}
	ready.Wait()
	close(start)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("LookupNode did not start")
	}
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Errorf("LookupNode calls while requests are blocked = %d, want 1", got)
	}
	close(release)
	for range workers {
		if err := <-errs; err != nil {
			t.Errorf("concurrent lookup failed: %v", err)
		}
	}
}

func TestBindingCacheCallerCancellationDoesNotCancelSharedLookup(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(ctx context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			select {
			case <-release:
				return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}, time.Minute)

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstResult := make(chan error, 1)
	go func() {
		_, err := server.lookupNode(firstCtx, "sbx-1")
		firstResult <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("LookupNode did not start")
	}

	type result struct {
		node *schedulerv1.Node
		err  error
	}
	secondResult := make(chan result, 1)
	go func() {
		node, err := server.lookupNode(context.Background(), "sbx-1")
		secondResult <- result{node: node, err: err}
	}()
	time.Sleep(100 * time.Millisecond)
	cancelFirst()
	select {
	case err := <-firstResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled caller error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled caller did not return")
	}
	close(release)
	select {
	case got := <-secondResult:
		if got.err != nil || got.node.GetNodeId() != "node-1" {
			t.Fatalf("shared lookup returned node %v, error %v", got.node, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("remaining caller did not receive the shared result")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("LookupNode calls = %d, want 1", got)
	}
}

func TestBindingCachePrunesExpiredEntries(t *testing.T) {
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: req.GetSandboxId()}}, nil
		},
	}, time.Minute)
	now := time.Unix(1_800_000_000, 0)
	server.bindingCache.now = func() time.Time { return now }
	if _, err := server.lookupNode(context.Background(), "expired"); err != nil {
		t.Fatalf("first lookup failed: %v", err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := server.lookupNode(context.Background(), "fresh"); err != nil {
		t.Fatalf("second lookup failed: %v", err)
	}
	if len(server.bindingCache.entries) != 1 {
		t.Fatalf("cache entries = %#v, want only the fresh entry", server.bindingCache.entries)
	}
	if _, ok := server.bindingCache.entries["fresh"]; !ok {
		t.Fatalf("cache entries = %#v, want fresh", server.bindingCache.entries)
	}
}

func bindingCacheLookupMetric(t *testing.T, result string) float64 {
	t.Helper()
	return testutil.ToFloat64(gatewayBindingCacheLookups.WithLabelValues(result))
}

func TestBindingCacheRecordsHitAndMiss(t *testing.T) {
	hitsBefore := bindingCacheLookupMetric(t, "hit")
	missesBefore := bindingCacheLookupMetric(t, "miss")
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, time.Minute)
	for range 2 {
		if _, err := server.lookupNode(context.Background(), "sbx-metrics"); err != nil {
			t.Fatalf("lookup failed: %v", err)
		}
	}
	if got := bindingCacheLookupMetric(t, "hit") - hitsBefore; got != 1 {
		t.Fatalf("hit counter delta = %v, want 1", got)
	}
	if got := bindingCacheLookupMetric(t, "miss") - missesBefore; got != 1 {
		t.Fatalf("miss counter delta = %v, want 1", got)
	}
}

func TestBindingCacheRoutesRepeatedRequestWithoutSecondLookup(t *testing.T) {
	upstreamCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamCalls++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	lookupCalls := 0
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			lookupCalls++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL}}, nil
		},
	}, time.Minute)
	handler := authenticatedTestHandler(server)
	for range 2 {
		request := httptest.NewRequest(http.MethodGet, "http://gateway.test/health", nil)
		request.Header.Set(headerSandboxID, "sbx-1")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent {
			t.Fatalf("gateway status = %d, want 204; body: %s", response.Code, response.Body.String())
		}
	}
	if upstreamCalls != 2 || lookupCalls != 1 {
		t.Fatalf("upstream calls = %d, LookupNode calls = %d; want 2 and 1", upstreamCalls, lookupCalls)
	}
}

func TestBindingCacheZeroRequestTimeoutPreservesLookup(t *testing.T) {
	calls := 0
	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(ctx context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls++
			if _, hasDeadline := ctx.Deadline(); hasDeadline {
				return nil, status.Error(codes.Internal, "unexpected deadline with zero request timeout")
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1"}}, nil
		},
	}, 0, 1024, func(options *ServerOptions) {
		options.BindingCacheTTL = time.Minute
	})
	for range 2 {
		if _, err := server.lookupNode(context.Background(), "sbx-1"); err != nil {
			t.Fatalf("lookup with zero request timeout failed: %v", err)
		}
	}
	if calls != 1 {
		t.Fatalf("LookupNode calls = %d, want one cached success", calls)
	}
}

func TestBindingCacheDoesNotCacheNilNode(t *testing.T) {
	calls := 0
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, _ *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls++
			return &schedulerv1.LookupNodeResponse{}, nil
		},
	}, time.Minute)
	for range 2 {
		node, err := server.lookupNode(context.Background(), "sbx-1")
		if err != nil || node != nil {
			t.Fatalf("nil-node lookup returned node %v, error %v", node, err)
		}
	}
	if calls != 2 {
		t.Fatalf("LookupNode calls = %d, want nil responses not to be cached", calls)
	}
}

func TestBindingCachePrunesExpiredEntriesOnHit(t *testing.T) {
	calls := make(map[string]int)
	server := newBindingCacheTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			calls[req.GetSandboxId()]++
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: req.GetSandboxId()}}, nil
		},
	}, time.Minute)
	now := time.Unix(1_800_000_000, 0)
	server.bindingCache.now = func() time.Time { return now }
	if _, err := server.lookupNode(context.Background(), "expired"); err != nil {
		t.Fatalf("first lookup failed: %v", err)
	}
	now = now.Add(30 * time.Second)
	if _, err := server.lookupNode(context.Background(), "fresh"); err != nil {
		t.Fatalf("second lookup failed: %v", err)
	}
	now = now.Add(31 * time.Second)
	if _, err := server.lookupNode(context.Background(), "fresh"); err != nil {
		t.Fatalf("fresh lookup failed: %v", err)
	}
	if calls["fresh"] != 1 {
		t.Fatalf("fresh LookupNode calls = %d, want a cache hit", calls["fresh"])
	}
	if len(server.bindingCache.entries) != 1 {
		t.Fatalf("cache entries after hit = %#v, want only fresh", server.bindingCache.entries)
	}
	if _, ok := server.bindingCache.entries["fresh"]; !ok {
		t.Fatalf("cache entries after hit = %#v, want fresh", server.bindingCache.entries)
	}
}
