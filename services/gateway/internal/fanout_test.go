package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func verifyTestFanoutToken(t *testing.T, token, apiKey, method, path string, teamID int64) {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 6 || parts[0] != "v2" || parts[1] != strconv.FormatInt(teamID, 10) || len(parts[2]) != 32 {
		t.Fatalf("invalid fanout receipt %q", token)
	}
	mac := hmac.New(sha256.New, []byte(apiKey))
	mac.Write([]byte(strings.Join([]string{"aenv-fanout-v2", parts[1], method, path, parts[2], parts[3], parts[4]}, "\n")))
	if parts[5] != hex.EncodeToString(mac.Sum(nil)) {
		t.Fatalf("fanout token signature mismatch")
	}
}

func TestFanoutReceiptMatchesRustFixture(t *testing.T) {
	got := fanoutReceipt([]byte("test-api-key"), 2, "GET", "/sandboxes",
		"0123456789abcdef0123456789abcdef", time.Unix(1800000000, 0))
	const want = "v2.2.0123456789abcdef0123456789abcdef.1800000000.1800000060.6eecfe1fac526ba0a593a3acef50463af123ababf11ad39774aaf484cce6b5ff"
	if got != want {
		t.Fatalf("receipt = %q", got)
	}
}

func admission(d *schedulerv1.CheckRateLimitResponse) *schedulerv1.AdmitFanoutResponse {
	return &schedulerv1.AdmitFanoutResponse{Result: &schedulerv1.AdmitFanoutResponse_Decision{Decision: d}}
}

func TestGatewayStripsForgedFanoutTokenOnProxiedRequests(t *testing.T) {
	var seenHeader string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeader = r.Header.Get(headerFanoutToken)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("RateLimit-Limit", "10")
		w.Header().Set("RateLimit-Remaining", "9")
		w.Header().Set("RateLimit-Reset", "1")
		_, _ = w.Write([]byte(`{"limits":{"maxVcpu":null}}`))
	}))
	defer upstream.Close()

	nodeProto := &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL}
	srv := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			return &schedulerv1.ScheduleResponse{Node: nodeProto}, nil
		},
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{nodeProto}}, nil
		},
	}, 5*time.Second, 1<<20)

	req := httptest.NewRequest(http.MethodGet, "/unstable/teams/1/limits", nil)
	req.Header.Set("X-API-Key", testAPIKey)
	req.Header.Set(headerFanoutToken, "forged.12345.deadbeef")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}
	if seenHeader != "" {
		t.Fatalf("expected gateway to strip external %s, upstream saw %q", headerFanoutToken, seenHeader)
	}
	if got := rec.Header().Get("RateLimit-Limit"); got != "10" {
		t.Fatalf("expected reverse proxy to preserve RateLimit-Limit=10, got %q", got)
	}
}

func TestClusterListSignsSharedFanoutTokenAndPropagatesRateLimitHeaders(t *testing.T) {
	var (
		mu     sync.Mutex
		tokens []string
	)
	makeNode := func(sandboxID string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			tokens = append(tokens, r.Header.Get(headerFanoutToken))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			// Stale node headers must not replace the scheduler's decision.
			w.Header().Set("RateLimit-Limit", "999")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"sandboxID": sandboxID, "startedAt": "2026-01-01T00:00:00Z"},
			})
		}))
	}
	node1 := makeNode("sbx-1")
	defer node1.Close()
	node2 := makeNode("sbx-2")
	defer node2.Close()

	var calls int
	srv := newTestServer(t, stubSchedulerClient{
		admitFanoutFunc: func(_ context.Context, req *schedulerv1.AdmitFanoutRequest, _ ...grpc.CallOption) (*schedulerv1.AdmitFanoutResponse, error) {
			calls++
			if req.TeamId != 1 || req.Method != "GET" || req.Route != "/sandboxes" || req.Policy != nil {
				t.Fatalf("unexpected admission request %v", req)
			}
			return admission(&schedulerv1.CheckRateLimitResponse{Allowed: true, Limit: 25, Remaining: 24, ResetAfterSecs: 1}), nil
		},
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-1", Endpoint: node1.URL},
					{NodeId: "node-2", Endpoint: node2.URL},
				},
			}, nil
		},
	}, 5*time.Second, 1<<20)

	req := httptest.NewRequest(http.MethodGet, "/sandboxes", nil)
	req.Header.Set("X-API-Key", testAPIKey)
	req.Header.Set(headerFanoutToken, "forged-client-token")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(tokens) != 2 {
		t.Fatalf("expected 2 node fanout calls, got %d", len(tokens))
	}
	if tokens[0] == "forged-client-token" || tokens[0] != tokens[1] {
		t.Fatalf("expected identical gateway-signed fanout token on all nodes, got %v", tokens)
	}
	verifyTestFanoutToken(t, tokens[0], testAPIKey, http.MethodGet, "/sandboxes", 1)
	if calls != 1 {
		t.Fatalf("admission calls = %d, want 1", calls)
	}

	if got := rec.Header().Get("RateLimit-Limit"); got != "25" {
		t.Fatalf("expected RateLimit-Limit=25, got %q", got)
	}
	if got := rec.Header().Get("RateLimit-Remaining"); got != "24" {
		t.Fatalf("expected RateLimit-Remaining=24, got %q", got)
	}
	if got := rec.Header().Get("RateLimit-Reset"); got != "1" {
		t.Fatalf("expected RateLimit-Reset=1, got %q", got)
	}
}

func TestFanoutEndpointsPropagate429JsonAndRetryAfter(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("RateLimit-Limit", "5")
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", "1")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":429,"message":"Rate limit exceeded, retry after 1s"}`))
	}))
	defer node.Close()

	nodeProto := &schedulerv1.Node{NodeId: "node-1", Endpoint: node.URL}
	srv := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{nodeProto},
			}, nil
		},
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			return &schedulerv1.LookupNodeResponse{Node: nodeProto}, nil
		},
	}, 5*time.Second, 1<<20)

	for _, uri := range []string{
		"/sandboxes",
		"/v2/sandboxes",
		"/sandboxes/metrics?sandbox_ids=00000000-0000-0000-0000-000000000001",
	} {
		req := httptest.NewRequest(http.MethodGet, uri, nil)
		req.Header.Set("X-API-Key", testAPIKey)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("%s: expected 429, got %d: %s", uri, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Fatalf("%s: expected Retry-After=1, got %q", uri, got)
		}
		if got := rec.Header().Get("RateLimit-Remaining"); got != "0" {
			t.Fatalf("%s: expected RateLimit-Remaining=0, got %q", uri, got)
		}
		var payload map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("%s: expected JSON error body, got %q: %v", uri, rec.Body.String(), err)
		}
		if payload["code"] != float64(429) {
			t.Fatalf("%s: expected error code 429, got %+v", uri, payload)
		}
	}
}

func TestFanoutAdmissionStopsBeforeRouting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result *schedulerv1.AdmitFanoutResponse
		err    error
		want   int
	}{
		{"over limit", admission(&schedulerv1.CheckRateLimitResponse{Limit: 4, ResetAfterSecs: 1, RetryAfterSecs: 2}), nil, 429},
		{"unavailable", nil, errors.New("scheduler failed"), 503},
		{"missing decision", &schedulerv1.AdmitFanoutResponse{}, nil, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var routed atomic.Int32
			var calls int
			s := newTestServer(t, stubSchedulerClient{
				admitFanoutFunc: func(_ context.Context, req *schedulerv1.AdmitFanoutRequest, _ ...grpc.CallOption) (*schedulerv1.AdmitFanoutResponse, error) {
					calls++
					return tc.result, tc.err
				},
				listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
					routed.Add(1)
					return nil, errors.New("unexpected ListNodes")
				},
				lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
					routed.Add(1)
					return nil, errors.New("unexpected LookupNode")
				},
			}, time.Second, 1024)
			s.httpClient.Transport = clusterListTransportFunc(func(*http.Request) (*http.Response, error) {
				routed.Add(1)
				return nil, errors.New("unexpected node request")
			})
			for _, path := range []string{"/sandboxes", "/v2/sandboxes", "/sandboxes/metrics?sandbox_ids=" + sandboxOnNodeA + "," + sandboxOnNodeB} {
				w := httptest.NewRecorder()
				req := teamKeyRequest(path, headerAPIKey, testAPIKey)
				req.Header.Set(headerAllowPartial, "true")
				s.Handler().ServeHTTP(w, req)
				if w.Code != tc.want || routed.Load() != 0 {
					t.Fatalf("%s: status %d, routed %d", path, w.Code, routed.Load())
				}
				if tc.want == 429 && (w.Header().Get("Retry-After") != "2" || w.Header().Get("RateLimit-Limit") != "4" || !strings.Contains(w.Body.String(), `"code":429`)) {
					t.Fatalf("invalid denial: %v %s", w.Header(), w.Body)
				}
			}
			for _, path := range []string{"/v2/sandboxes?limit=bad", "/v2/sandboxes?nextToken=bad", "/sandboxes/metrics?sandbox_ids=bad"} {
				w := httptest.NewRecorder()
				s.Handler().ServeHTTP(w, teamKeyRequest(path, headerAPIKey, testAPIKey))
				if w.Code != 400 {
					t.Fatalf("%s: status %d", path, w.Code)
				}
			}
			if calls != 3 || routed.Load() != 0 {
				t.Fatalf("calls=%d, routed=%d", calls, routed.Load())
			}
		})
	}
}

func TestFanoutPolicyRefresh(t *testing.T) {
	for _, tc := range []struct {
		name, reply string
		want        int
	}{
		{"limited", `{"teamID":"2","apiTeamRpsList":12,"validForMs":4123}`, 429},
		{"unlimited", `{"teamID":"2","apiTeamRpsList":null,"validForMs":4123}`, 200},
		{"missing", `{"teamID":"2","validForMs":4123}`, 503},
		{"invalid rate", `{"teamID":"2","apiTeamRpsList":0,"validForMs":4123}`, 503},
		{"wrong team", `{"teamID":"3","apiTeamRpsList":null,"validForMs":4123}`, 503},
		{"expired", `{"teamID":"2","apiTeamRpsList":12,"validForMs":0}`, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var policies atomic.Int32
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(headerAPIKey) != "team-key" || r.Header.Get(headerTeamID) != "42" && r.URL.Path == nodeFanoutPolicyPath {
					t.Error("incorrect credentials")
				}
				switch r.URL.Path {
				case nodeAuthPath:
					_, _ = w.Write([]byte(`{"teamID":"2","admin":false}`))
				case nodeFanoutPolicyPath:
					policies.Add(1)
					_, _ = w.Write([]byte(tc.reply))
				default:
					t.Errorf("unexpected node call %s", r.URL.Path)
				}
			}))
			defer node.Close()
			calls := 0
			s := newTestServer(t, stubSchedulerClient{
				scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "n", Endpoint: node.URL}}, nil
				},
				admitFanoutFunc: func(_ context.Context, req *schedulerv1.AdmitFanoutRequest, _ ...grpc.CallOption) (*schedulerv1.AdmitFanoutResponse, error) {
					calls++
					if req.TeamId != 2 || req.Route != "/sandboxes/metrics" {
						t.Fatalf("wrong effective identity or route %v", req)
					}
					if calls == 1 && req.Policy == nil {
						return &schedulerv1.AdmitFanoutResponse{Result: &schedulerv1.AdmitFanoutResponse_NeedPolicy{NeedPolicy: "refresh"}}, nil
					}
					p := req.Policy
					if tc.want == 503 || p == nil || p.RefreshId != "refresh" || p.ValidForMs != 4123 {
						t.Fatalf("unexpected refresh %v", p)
					}
					if tc.want == 200 && p.RatePerSec == nil {
						return admission(&schedulerv1.CheckRateLimitResponse{Allowed: true}), nil
					}
					if p.GetRatePerSec() != 12 {
						t.Fatalf("unexpected rate %v", p)
					}
					return admission(&schedulerv1.CheckRateLimitResponse{Limit: 12, RetryAfterSecs: 1}), nil
				},
				lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
					return nil, status.Error(codes.NotFound, "missing")
				},
			}, time.Second, 1024)
			req := teamKeyRequest("/sandboxes/metrics?sandbox_ids="+sandboxOnNodeA, headerAPIKey, "team-key")
			req.Header.Set(headerTeamID, "42")
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, req)
			if w.Code != tc.want || policies.Load() != 1 {
				t.Fatalf("status=%d, policies=%d, body=%s", w.Code, policies.Load(), w.Body)
			}
		})
	}
}
