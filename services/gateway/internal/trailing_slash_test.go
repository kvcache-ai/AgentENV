package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"

	schedulerv1 "agentenv/services/api/proto"
)

func TestControlPlaneTrailingSlashNormalization(t *testing.T) {
	tests := []struct {
		name       string
		route      routeSource
		path       string
		escaped    string
		wantPath   string
		wantEscape string
	}{
		{
			name:       "path route strips trailing slash",
			route:      routeSourcePath,
			path:       "/sandboxes/sbx-1/pause/",
			escaped:    "/sandboxes/sbx-1/pause/",
			wantPath:   "/sandboxes/sbx-1/pause",
			wantEscape: "/sandboxes/sbx-1/pause",
		},
		{
			name:       "schedule route strips repeated trailing slashes",
			route:      routeSourceSchedule,
			path:       "/sandboxes//",
			escaped:    "/sandboxes//",
			wantPath:   "/sandboxes",
			wantEscape: "/sandboxes",
		},
		{
			name:       "root stays root",
			route:      routeSourceSchedule,
			path:       "/",
			escaped:    "/",
			wantPath:   "/",
			wantEscape: "/",
		},
		{
			name:       "header data plane keeps guest trailing slash",
			route:      routeSourceHeader,
			path:       "/files/",
			escaped:    "/files/",
			wantPath:   "/proxy/files/",
			wantEscape: "/proxy/files/",
		},
		{
			name:       "host data plane keeps guest trailing slash",
			route:      routeSourceHost,
			path:       "/readyz/",
			escaped:    "/readyz/",
			wantPath:   "/proxy/readyz/",
			wantEscape: "/proxy/readyz/",
		},
		{
			name:       "encoded trailing slash stays in segment",
			route:      routeSourceSchedule,
			path:       "/snapshots/foo/",
			escaped:    "/snapshots/foo%2F",
			wantPath:   "/snapshots/foo/",
			wantEscape: "/snapshots/foo%2F",
		},
		{
			name:       "literal trailing slash is trimmed after encoded slash",
			route:      routeSourceSchedule,
			path:       "/snapshots/foo//",
			escaped:    "/snapshots/foo%2F/",
			wantPath:   "/snapshots/foo/",
			wantEscape: "/snapshots/foo%2F",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotPath, gotEscape := upstreamTargetPaths(tc.route, tc.path, tc.escaped)
			if gotPath != tc.wantPath {
				t.Fatalf("upstreamTargetPaths(%q, %q, %q) path = %q, want %q", tc.route, tc.path, tc.escaped, gotPath, tc.wantPath)
			}
			if gotEscape != tc.wantEscape {
				t.Fatalf("upstreamTargetPaths(%q, %q, %q) escaped = %q, want %q", tc.route, tc.path, tc.escaped, gotEscape, tc.wantEscape)
			}
		})
	}
}

func TestGatewayNormalizesControlPlaneTrailingSlashOnUpstream(t *testing.T) {
	type upstreamRequest struct {
		path        string
		escapedPath string
	}
	requests := make(chan upstreamRequest, 5)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequest{path: r.URL.Path, escapedPath: r.URL.EscapedPath()}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer upstream.Close()

	node := &schedulerv1.Node{NodeId: "node-a", Endpoint: upstream.URL}
	server := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			return &schedulerv1.ScheduleResponse{Node: node}, nil
		},
		getNodeFunc: func(context.Context, *schedulerv1.GetNodeRequest, ...grpc.CallOption) (*schedulerv1.GetNodeResponse, error) {
			return &schedulerv1.GetNodeResponse{Node: &schedulerv1.ObservedNode{NodeId: "node-a", Endpoint: upstream.URL}}, nil
		},
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			return &schedulerv1.LookupNodeResponse{Node: node}, nil
		},
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{node}}, nil
		},
	}, time.Second, 1024)

	handler := authenticatedTestHandler(server)
	for _, tc := range []struct {
		name            string
		method          string
		path            string
		wantPath        string
		wantEscapedPath string
	}{
		{name: "node detail", method: http.MethodGet, path: "/nodes/node-a/", wantPath: "/nodes/node-a", wantEscapedPath: "/nodes/node-a"},
		{name: "sandbox path route", method: http.MethodPost, path: "/sandboxes/sbx-1/pause/", wantPath: "/sandboxes/sbx-1/pause", wantEscapedPath: "/sandboxes/sbx-1/pause"},
		{name: "cluster list", method: http.MethodGet, path: "/v2/sandboxes/", wantPath: "/v2/sandboxes", wantEscapedPath: "/v2/sandboxes"},
		{name: "snapshot delete encoded slash", method: http.MethodDelete, path: "/snapshots/foo%2F?type=distributed", wantPath: "/snapshots/foo/", wantEscapedPath: "/snapshots/foo%2F"},
		{name: "snapshot delete encoded slash with trailing slash", method: http.MethodDelete, path: "/snapshots/foo%2F/?type=distributed", wantPath: "/snapshots/foo/", wantEscapedPath: "/snapshots/foo%2F"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "http://gateway.test"+tc.path, nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d (body %q)", rec.Code, http.StatusOK, rec.Body.String())
			}
			select {
			case got := <-requests:
				if got.path != tc.wantPath || got.escapedPath != tc.wantEscapedPath {
					t.Fatalf("upstream path/escaped = %q/%q, want %q/%q", got.path, got.escapedPath, tc.wantPath, tc.wantEscapedPath)
				}
			case <-time.After(time.Second):
				t.Fatal("upstream did not receive request")
			}
		})
	}
}
