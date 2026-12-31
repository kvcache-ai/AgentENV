package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// teamKeyAnswers is how a runtime node answers /internal/auth in these tests.
func teamKeyAnswers(key string) (int, string) {
	switch key {
	case "team-key":
		return http.StatusOK, `{"teamID":"2","admin":false}`
	case "admins-key":
		return http.StatusOK, `{"teamID":"4","admin":true}`
	case "banned-key":
		return http.StatusForbidden, ""
	default:
		return http.StatusUnauthorized, ""
	}
}

// newAuthNode starts a runtime node that answers /internal/auth with answer.
// It returns a scheduler that selects the node, and the node's request count.
func newAuthNode(t *testing.T, answer func(key string) (int, string)) (stubSchedulerClient, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != nodeAuthPath {
			t.Errorf("unexpected node request %s %s", r.Method, r.URL.Path)
		}
		status, body := answer(r.Header.Get(headerAPIKey))
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(node.Close)
	return stubSchedulerClient{
		getAuthNodeFunc: func(context.Context, *schedulerv1.GetAuthNodeRequest, ...grpc.CallOption) (*schedulerv1.GetAuthNodeResponse, error) {
			return &schedulerv1.GetAuthNodeResponse{Node: &schedulerv1.Node{NodeId: "node-a", Endpoint: node.URL}}, nil
		},
	}, &requests
}

func teamKeyRequest(path, header, value string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, path, nil)
	if header != "" {
		r.Header.Set(header, value)
	}
	return r
}

func TestTeamKeyCacheKeepsAnswersForTheirLifetime(t *testing.T) {
	cache := newTeamKeyCache()
	now := time.Unix(1_000, 0)
	cache.now = func() time.Time { return now }
	lookups := 0
	resolve := func(raw string) (teamKey, error) {
		return cache.resolve(raw, func() (teamKey, error) {
			lookups++
			switch raw {
			case "team-key":
				return teamKey{status: http.StatusOK, admin: true}, nil
			case "failing":
				return teamKey{}, errors.New("node unavailable")
			}
			return teamKey{status: http.StatusUnauthorized}, nil
		})
	}

	for range 2 {
		if key, err := resolve("team-key"); err != nil || key != (teamKey{status: http.StatusOK, admin: true}) {
			t.Fatalf("resolve(team-key) = %+v, %v", key, err)
		}
		if key, err := resolve("unknown"); err != nil || key.status != http.StatusUnauthorized {
			t.Fatalf("resolve(unknown) = %+v, %v", key, err)
		}
	}
	if lookups != 2 {
		t.Fatalf("lookups = %d, want 2 cached", lookups)
	}
	for range 2 {
		if _, err := resolve("failing"); err == nil {
			t.Fatal("resolve(failing) succeeded")
		}
	}
	if lookups != 4 {
		t.Fatalf("lookups = %d, want a failed lookup repeated", lookups)
	}
	now = now.Add(teamKeyTTL)
	if _, err := resolve("team-key"); err != nil || lookups != 5 {
		t.Fatalf("lookups = %d, %v, want the expired answer refreshed", lookups, err)
	}
}

func TestNodeRequestsShareTheProxyConnectionPool(t *testing.T) {
	s := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	// The default transport keeps two idle connections per node, too few for
	// key lookups that arrive at request rate.
	if s.httpClient.Transport != s.proxyTransport {
		t.Fatalf("httpClient transport = %T, want the proxy transport", s.httpClient.Transport)
	}
}

func TestSelfServiceKeyCreationRequiresTeamKey(t *testing.T) {
	scheduler, _ := newAuthNode(t, teamKeyAnswers)
	s := newTestServer(t, scheduler, time.Second, 1024)
	for _, tc := range []struct {
		header, value string
		want          int
	}{
		{headerAPIKey, "team-key", 0},
		{headerAPIKey, "admins-key", 0},
		{headerAPIKey, testAPIKey, http.StatusUnauthorized},
		{headerAdminToken, testAPIKey, http.StatusUnauthorized},
		{headerAPIKey, "unknown-key", http.StatusUnauthorized},
		{headerAPIKey, "banned-key", http.StatusForbidden},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api-keys", nil)
		req.Header.Set(tc.header, tc.value)
		req.Header.Set(headerTeamID, "1")
		if got := s.controlPlaneStatus(req); got != tc.want {
			t.Errorf("%s=%s: status %d, want %d", tc.header, tc.value, got, tc.want)
		}
	}
}

func TestControlPlaneStatusForTeamKeys(t *testing.T) {
	scheduler, nodeRequests := newAuthNode(t, teamKeyAnswers)
	s := newTestServer(t, scheduler, time.Second, 1024)
	for _, tc := range []struct {
		path, header, value string
		want                int
	}{
		{"/sandboxes", headerAPIKey, testAPIKey, 0},
		{"/nodes", headerAdminToken, testAPIKey, 0},
		{"/sandboxes", headerAPIKey, "team-key", 0},
		{"/sandboxes", headerAPIKey, "unknown-key", http.StatusUnauthorized},
		{"/sandboxes", headerAPIKey, "banned-key", http.StatusForbidden},
		{"/nodes", headerAPIKey, "team-key", http.StatusForbidden},
		{"/nodes/node-a/sandboxes", headerAPIKey, "team-key", http.StatusForbidden},
		{"/unstable/admin/teams", headerAPIKey, "team-key", http.StatusForbidden},
		{"/admin/teams/2/api-keys", headerAPIKey, "team-key", http.StatusForbidden},
		{"/unstable/admin/teams/2", headerAPIKey, "team-key", http.StatusForbidden},
		{"/unstable/admin/teams/2/limits", headerAPIKey, "team-key", http.StatusForbidden},
		// The gateway dispatches node routes only by their exact paths. Any other
		// spelling is an ordinary request, which the runtime node answers.
		{"/nodes%20", headerAPIKey, "team-key", 0},
		{"//nodes/node-a", headerAPIKey, "team-key", 0},
		{"/nodes", headerAPIKey, "admins-key", 0},
		{"/nodes/node-a/sandboxes", headerAPIKey, "admins-key", 0},
		{"/unstable/admin/teams", headerAPIKey, "admins-key", 0},
		{"/admin/teams/2/api-keys", headerAPIKey, "admins-key", 0},
		{"/unstable/admin/teams/2", headerAPIKey, "admins-key", 0},
		{"/unstable/admin/teams/2/limits", headerAPIKey, "admins-key", 0},
		{"/nodes", headerAdminToken, "admins-key", http.StatusUnauthorized},
		{"/nodes", headerAdminToken, "team-key", http.StatusUnauthorized},
		{"/sandboxes", headerAPIKey, "", http.StatusUnauthorized},
		{"/sandboxes", "", "", http.StatusUnauthorized},
	} {
		if got := s.controlPlaneStatus(teamKeyRequest(tc.path, tc.header, tc.value)); got != tc.want {
			t.Errorf("%s %s=%s: status %d, want %d", tc.path, tc.header, tc.value, got, tc.want)
		}
	}
	// The admin key and X-Admin-Token are checked locally, and each team key
	// is looked up once.
	if got := nodeRequests.Load(); got != 4 {
		t.Errorf("node requests = %d, want one for each of the 4 team keys", got)
	}
}

func TestTeamKeyLookupFallsBackOnlyForLegacyScheduler(t *testing.T) {
	unsupported := status.Error(codes.Unimplemented, "unknown method")
	unavailable := status.Error(codes.Unavailable, "no nodes")
	timeout := status.Error(codes.DeadlineExceeded, "timeout")
	denied := status.Error(codes.PermissionDenied, "denied")
	for _, tc := range []struct {
		name          string
		authErr       error
		scheduleErr   error
		wantSchedules int
		wantErr       error
	}{
		{"supported", nil, nil, 0, nil},
		{"legacy", unsupported, nil, 1, nil},
		{"legacy without active nodes", unsupported, unavailable, 1, unavailable},
		{"unavailable", unavailable, nil, 0, unavailable},
		{"timeout", timeout, nil, 0, timeout},
		{"denied", denied, nil, 0, denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var scheduler stubSchedulerClient
			node := &schedulerv1.Node{NodeId: "node-a"}
			var lookups, schedules int
			scheduler.getAuthNodeFunc = func(context.Context, *schedulerv1.GetAuthNodeRequest, ...grpc.CallOption) (*schedulerv1.GetAuthNodeResponse, error) {
				lookups++
				if tc.authErr != nil {
					return nil, tc.authErr
				}
				return &schedulerv1.GetAuthNodeResponse{Node: node}, nil
			}
			scheduler.scheduleFunc = func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
				schedules++
				if !req.GetSandboxAgnostic() || req.GetHint() != nil {
					t.Fatalf("unexpected legacy schedule request: %v", req)
				}
				if tc.scheduleErr != nil {
					return nil, tc.scheduleErr
				}
				return &schedulerv1.ScheduleResponse{Node: node}, nil
			}
			s := newTestServer(t, scheduler, time.Second, 1024)
			got, err := s.selectAuthNode(context.Background())
			if !errors.Is(err, tc.wantErr) || (err == nil && got != node) {
				t.Fatalf("selectAuthNode returned %v, %v", got, err)
			}
			if lookups != 1 || schedules != tc.wantSchedules {
				t.Fatalf("GetAuthNode calls %d, Schedule calls %d", lookups, schedules)
			}
		})
	}
}

func TestControlPlaneStatusBoundsTeamKeyLookup(t *testing.T) {
	s := newTestServer(t, stubSchedulerClient{
		getAuthNodeFunc: func(ctx context.Context, _ *schedulerv1.GetAuthNodeRequest, _ ...grpc.CallOption) (*schedulerv1.GetAuthNodeResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}, 10*time.Millisecond, 1024)
	if got := s.controlPlaneStatus(teamKeyRequest("/sandboxes", headerAPIKey, "team-key")); got != http.StatusServiceUnavailable {
		t.Errorf("stalled lookup: status %d, want 503", got)
	}
}

func TestTeamKeysNeedANodeAnswer(t *testing.T) {
	for name, answer := range map[string]struct {
		status int
		body   string
	}{
		"node without the route": {http.StatusNotFound, ""},
		"node failure":           {http.StatusInternalServerError, ""},
		"not an identity":        {http.StatusOK, `{}`},
		"not JSON":               {http.StatusOK, "ok"},
	} {
		t.Run(name, func(t *testing.T) {
			scheduler, nodeRequests := newAuthNode(t, func(string) (int, string) {
				return answer.status, answer.body
			})
			s := newTestServer(t, scheduler, time.Second, 1024)
			for range 2 {
				if got := s.controlPlaneStatus(teamKeyRequest("/sandboxes", headerAPIKey, "team-key")); got != http.StatusServiceUnavailable {
					t.Fatalf("status %d, want 503", got)
				}
			}
			if got := nodeRequests.Load(); got != 2 {
				t.Errorf("node requests = %d, want a failed lookup repeated", got)
			}
		})
	}

	// Without any available runtime only the deployment key can be checked.
	s := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	if got := s.controlPlaneStatus(teamKeyRequest("/sandboxes", headerAPIKey, "team-key")); got != http.StatusServiceUnavailable {
		t.Errorf("no active node: status %d, want 503", got)
	}
	if got := s.controlPlaneStatus(teamKeyRequest("/nodes", headerAPIKey, testAPIKey)); got != 0 {
		t.Errorf("no active node: admin key status %d, want 0", got)
	}
}
