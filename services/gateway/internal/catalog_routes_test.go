package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Catalog APIs are served from the shared metadata catalog and repository, so
// any active node can answer them. When every node exceeds
// scheduler.node_resource_limit, a placement Schedule fails with Unavailable;
// these requests must use the sandbox-agnostic fast path instead.
func TestCatalogRequestsBypassPlacementFilters(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer upstream.Close()

	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "list v2 templates", method: http.MethodGet, path: "/v2/templates"},
		{name: "list templates", method: http.MethodGet, path: "/templates"},
		{name: "list template builds", method: http.MethodGet, path: "/templates/tmpl-1"},
		{name: "template requirements", method: http.MethodGet, path: "/templates/tmpl-1/requirements"},
		{name: "import Windows template", method: http.MethodPost, path: "/templates/windows/import", body: `{"sourceTemplateID":"win-1"}`},
		{name: "get template alias", method: http.MethodGet, path: "/templates/aliases/tmpl-1"},
		{name: "create template build job", method: http.MethodPost, path: "/v3/templates", body: `{"name":"tmpl-1"}`},
		{name: "list volumes", method: http.MethodGet, path: "/volumes"},
		{name: "create volume", method: http.MethodPost, path: "/volumes", body: `{"name":"vol-1"}`},
		{name: "create NTFS volume", method: http.MethodPost, path: "/volumes/windows", body: `{"name":"vol-1","mode":"exclusive"}`},
		{name: "get volume", method: http.MethodGet, path: "/volumes/vol_123"},
		{name: "delete volume", method: http.MethodDelete, path: "/volumes/vol_123"},
		{name: "publish image", method: http.MethodPost, path: "/images", body: `{"image":"library/ubuntu:24.04"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheduledAgnostic := false
			server := newTestServer(t, stubSchedulerClient{
				scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					if !req.GetSandboxAgnostic() {
						// Mirrors the scheduler when every node exceeds node_resource_limit.
						return nil, status.Error(codes.Unavailable, "no nodes available")
					}
					scheduledAgnostic = true
					return &schedulerv1.ScheduleResponse{
						Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL},
					}, nil
				},
			}, time.Second, 1024)

			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			response := httptest.NewRecorder()
			authenticatedTestHandler(server).ServeHTTP(response, req)

			if !scheduledAgnostic {
				t.Fatalf("%s %s: Schedule was not called with sandbox_agnostic=true", tc.method, tc.path)
			}
			if response.Code != http.StatusOK {
				t.Fatalf("%s %s: status = %d, body = %q; want 200", tc.method, tc.path, response.Code, response.Body.String())
			}
		})
	}
}

// Sandbox creation and template build allocation still need placement, so they
// must keep going through the resource-filtered Schedule path.
func TestPlacementRequestsKeepPlacementFilters(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v2/templates/template-1/builds/build-1":
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPut && r.URL.Path == "/templates/template-1/builds/build-1/builder":
			w.Header().Set("x-agentenv-build-id", "build-1")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"imageName":"aenv-build:build-1"}`))
		default:
			w.Header().Set("x-agentenv-sandbox-id", "sbx-created")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"sandboxID":"sbx-created"}`))
		}
	}))
	defer upstream.Close()

	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "create sandbox", method: http.MethodPost, path: "/sandboxes", body: `{}`},
		{name: "create v2 sandbox", method: http.MethodPost, path: "/v2/sandboxes", body: `{}`},
		{name: "create cold sandbox", method: http.MethodPost, path: "/sandboxes-cold", body: `{"image":"ubuntu:24.04"}`},
		{name: "allocate template build", method: http.MethodPost, path: "/v2/templates/template-1/builds/build-1", body: `{}`},
		{name: "allocate builder", method: http.MethodPut, path: "/templates/template-1/builds/build-1/builder", body: `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheduled := false
			server := newTestServer(t, stubSchedulerClient{
				scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					scheduled = true
					if req.GetSandboxAgnostic() {
						t.Fatal("placement request must not use the sandbox-agnostic fast path")
					}
					return &schedulerv1.ScheduleResponse{
						Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL},
					}, nil
				},
				recordAssignmentFunc: func(context.Context, *schedulerv1.RecordAssignmentRequest, ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
					return &schedulerv1.RecordAssignmentResponse{}, nil
				},
			}, time.Second, 1024)

			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			response := httptest.NewRecorder()
			authenticatedTestHandler(server).ServeHTTP(response, req)

			if !scheduled {
				t.Fatalf("%s %s: Schedule was not called", tc.method, tc.path)
			}
			if response.Code >= 400 {
				t.Fatalf("%s %s: status = %d, body = %q", tc.method, tc.path, response.Code, response.Body.String())
			}
		})
	}
}
