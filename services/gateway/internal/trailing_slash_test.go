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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := upstreamTargetPath(tc.route, tc.path); got != tc.wantPath {
				t.Fatalf("upstreamTargetPath(%q, %q) = %q, want %q", tc.route, tc.path, got, tc.wantPath)
			}
			if got := upstreamTargetEscapedPath(tc.route, tc.escaped); got != tc.wantEscape {
				t.Fatalf("upstreamTargetEscapedPath(%q, %q) = %q, want %q", tc.route, tc.escaped, got, tc.wantEscape)
			}
		})
	}
}

func TestGatewayNormalizesControlPlaneTrailingSlashOnUpstream(t *testing.T) {
	paths := make(chan string, 3)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`[]`))
	}))
	defer upstream.Close()

	node := &schedulerv1.Node{NodeId: "node-a", Endpoint: upstream.URL}
	server := newTestServer(t, stubSchedulerClient{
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
		name      string
		method    string
		path      string
		wantPath  string
		reqHeader http.Header
	}{
		{name: "node detail", method: http.MethodGet, path: "/nodes/node-a/", wantPath: "/nodes/node-a"},
		{name: "sandbox path route", method: http.MethodPost, path: "/sandboxes/sbx-1/pause/", wantPath: "/sandboxes/sbx-1/pause"},
		{name: "cluster list", method: http.MethodGet, path: "/v2/sandboxes/", wantPath: "/v2/sandboxes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "http://gateway.test"+tc.path, nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d (body %q)", rec.Code, http.StatusOK, rec.Body.String())
			}
			select {
			case got := <-paths:
				if got != tc.wantPath {
					t.Fatalf("upstream path = %q, want %q", got, tc.wantPath)
				}
			case <-time.After(time.Second):
				t.Fatal("upstream did not receive request")
			}
		})
	}
}
