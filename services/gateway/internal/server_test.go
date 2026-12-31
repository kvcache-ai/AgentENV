package gateway

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type stubSchedulerClient struct {
	scheduleFunc           func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error)
	listNodesFunc          func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error)
	lookupNodeFunc         func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error)
	recordAssignmentFunc   func(context.Context, *schedulerv1.RecordAssignmentRequest, ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error)
	heartbeatFunc          func(context.Context, *schedulerv1.HeartbeatRequest, ...grpc.CallOption) (*schedulerv1.HeartbeatResponse, error)
	reportSandboxEventFunc func(context.Context, *schedulerv1.ReportSandboxEventRequest, ...grpc.CallOption) (*schedulerv1.ReportSandboxEventResponse, error)
	listObservedFunc       func(context.Context, *schedulerv1.ListObservedNodesRequest, ...grpc.CallOption) (*schedulerv1.ListObservedNodesResponse, error)
	listP2pPeersFunc       func(context.Context, *schedulerv1.ListP2PPeersRequest, ...grpc.CallOption) (*schedulerv1.ListP2PPeersResponse, error)
	recordP2pArtifactFunc  func(context.Context, *schedulerv1.RecordP2PArtifactRequest, ...grpc.CallOption) (*schedulerv1.RecordP2PArtifactResponse, error)
	forgetP2pArtifactFunc  func(context.Context, *schedulerv1.ForgetP2PArtifactRequest, ...grpc.CallOption) (*schedulerv1.ForgetP2PArtifactResponse, error)
	lookupP2pArtifactFunc  func(context.Context, *schedulerv1.LookupP2PArtifactRequest, ...grpc.CallOption) (*schedulerv1.LookupP2PArtifactResponse, error)
	getNodeFunc            func(context.Context, *schedulerv1.GetNodeRequest, ...grpc.CallOption) (*schedulerv1.GetNodeResponse, error)
	unregisterNodeFunc     func(context.Context, *schedulerv1.UnregisterNodeRequest, ...grpc.CallOption) (*schedulerv1.UnregisterNodeResponse, error)
}

type trackingReadCloser struct {
	readInvoked *bool
	bodyClosed  *bool
}

func (t trackingReadCloser) Read(_ []byte) (int, error) {
	if t.readInvoked != nil {
		*t.readInvoked = true
	}
	return 0, io.EOF
}

func (t trackingReadCloser) Close() error {
	if t.bodyClosed != nil {
		*t.bodyClosed = true
	}
	return nil
}

func (s stubSchedulerClient) Schedule(ctx context.Context, req *schedulerv1.ScheduleRequest, opts ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
	if s.scheduleFunc == nil {
		return nil, fmt.Errorf("unexpected Schedule call")
	}
	return s.scheduleFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) ListNodes(ctx context.Context, req *schedulerv1.ListNodesRequest, opts ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
	if s.listNodesFunc == nil {
		return nil, fmt.Errorf("unexpected ListNodes call")
	}
	return s.listNodesFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) LookupNode(ctx context.Context, req *schedulerv1.LookupNodeRequest, opts ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
	if s.lookupNodeFunc == nil {
		return nil, fmt.Errorf("unexpected LookupNode call")
	}
	return s.lookupNodeFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) RecordAssignment(ctx context.Context, req *schedulerv1.RecordAssignmentRequest, opts ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
	if s.recordAssignmentFunc == nil {
		return nil, fmt.Errorf("unexpected RecordAssignment call")
	}
	return s.recordAssignmentFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) Heartbeat(ctx context.Context, req *schedulerv1.HeartbeatRequest, opts ...grpc.CallOption) (*schedulerv1.HeartbeatResponse, error) {
	if s.heartbeatFunc == nil {
		return nil, fmt.Errorf("unexpected Heartbeat call")
	}
	return s.heartbeatFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) ListObservedNodes(ctx context.Context, req *schedulerv1.ListObservedNodesRequest, opts ...grpc.CallOption) (*schedulerv1.ListObservedNodesResponse, error) {
	if s.listObservedFunc == nil {
		return nil, fmt.Errorf("unexpected ListObservedNodes call")
	}
	return s.listObservedFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) ReportSandboxEvent(ctx context.Context, req *schedulerv1.ReportSandboxEventRequest, opts ...grpc.CallOption) (*schedulerv1.ReportSandboxEventResponse, error) {
	if s.reportSandboxEventFunc == nil {
		return nil, fmt.Errorf("unexpected ReportSandboxEvent call")
	}
	return s.reportSandboxEventFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) ListP2PPeers(ctx context.Context, req *schedulerv1.ListP2PPeersRequest, opts ...grpc.CallOption) (*schedulerv1.ListP2PPeersResponse, error) {
	if s.listP2pPeersFunc == nil {
		return nil, fmt.Errorf("unexpected ListP2pPeers call")
	}
	return s.listP2pPeersFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) RecordP2PArtifact(ctx context.Context, req *schedulerv1.RecordP2PArtifactRequest, opts ...grpc.CallOption) (*schedulerv1.RecordP2PArtifactResponse, error) {
	if s.recordP2pArtifactFunc == nil {
		return nil, fmt.Errorf("unexpected RecordP2PArtifact call")
	}
	return s.recordP2pArtifactFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) ForgetP2PArtifact(ctx context.Context, req *schedulerv1.ForgetP2PArtifactRequest, opts ...grpc.CallOption) (*schedulerv1.ForgetP2PArtifactResponse, error) {
	if s.forgetP2pArtifactFunc == nil {
		return nil, fmt.Errorf("unexpected ForgetP2PArtifact call")
	}
	return s.forgetP2pArtifactFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) LookupP2PArtifact(ctx context.Context, req *schedulerv1.LookupP2PArtifactRequest, opts ...grpc.CallOption) (*schedulerv1.LookupP2PArtifactResponse, error) {
	if s.lookupP2pArtifactFunc == nil {
		return nil, fmt.Errorf("unexpected LookupP2PArtifact call")
	}
	return s.lookupP2pArtifactFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) GetNode(ctx context.Context, req *schedulerv1.GetNodeRequest, opts ...grpc.CallOption) (*schedulerv1.GetNodeResponse, error) {
	if s.getNodeFunc == nil {
		return nil, fmt.Errorf("unexpected GetNode call")
	}
	return s.getNodeFunc(ctx, req, opts...)
}

func (s stubSchedulerClient) UnregisterNode(ctx context.Context, req *schedulerv1.UnregisterNodeRequest, opts ...grpc.CallOption) (*schedulerv1.UnregisterNodeResponse, error) {
	if s.unregisterNodeFunc == nil {
		return nil, fmt.Errorf("unexpected UnregisterNode call")
	}
	return s.unregisterNodeFunc(ctx, req, opts...)
}

const testAPIKey = "test-api-key"

type testServerOption func(*ServerOptions)

func newTestServer(t *testing.T, schedulerClient schedulerv1.SchedulerClient, timeout time.Duration, maxRespSize int64, opts ...testServerOption) *Server {
	t.Helper()

	options := ServerOptions{
		RequestTimeout:  timeout,
		MaxResponseSize: maxRespSize,
		APIKey:          testAPIKey,
	}
	for _, opt := range opts {
		opt(&options)
	}

	server, err := NewServer(zap.NewNop(), schedulerClient, options)
	if err != nil {
		t.Fatalf("new gateway server failed: %v", err)
	}
	return server
}

func authenticatedTestHandler(server *Server) http.Handler {
	handler := server.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set(headerAPIKey, testAPIKey)
		handler.ServeHTTP(w, r)
	})
}

func TestNewServerRejectsEmptyAPIKey(t *testing.T) {
	_, err := NewServer(zap.NewNop(), stubSchedulerClient{}, ServerOptions{
		RequestTimeout:  time.Second,
		MaxResponseSize: 1024,
	})
	if err == nil {
		t.Fatal("NewServer accepted an empty API key")
	}
}

func TestGatewayRequiresExactAPIKey(t *testing.T) {
	scheduler, _ := newAuthNode(t, teamKeyAnswers)
	server := newTestServer(t, scheduler, time.Second, 1024)
	handler := server.Handler()
	tests := []struct {
		name       string
		addHeaders func(http.Header)
		wantStatus int
	}{
		{
			name:       "missing",
			addHeaders: func(http.Header) {},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "wrong",
			addHeaders: func(headers http.Header) {
				headers.Set(headerAPIKey, "wrong-key")
			},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "team key on an operator route",
			addHeaders: func(headers http.Header) {
				headers.Set(headerAPIKey, "team-key")
			},
			wantStatus: http.StatusForbidden,
		},
		{
			name: "admin team key",
			addHeaders: func(headers http.Header) {
				headers.Set(headerAPIKey, "admins-key")
			},
			wantStatus: http.StatusBadGateway,
		},
		{
			name: "authorization is application data",
			addHeaders: func(headers http.Header) {
				headers.Set("Authorization", "Bearer "+testAPIKey)
			},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "valid",
			addHeaders: func(headers http.Header) {
				headers.Set(headerAPIKey, testAPIKey)
			},
			wantStatus: http.StatusBadGateway,
		},
		{
			name: "duplicate",
			addHeaders: func(headers http.Header) {
				headers.Add(headerAPIKey, testAPIKey)
				headers.Add(headerAPIKey, testAPIKey)
			},
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
			tt.addHeaders(req.Header)
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, req)

			if recorder.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", recorder.Code, tt.wantStatus)
			}
		})
	}
}

func TestV2TemplateBuildRequiresAPIKeyWithProxyHeaders(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	req := httptest.NewRequest(http.MethodPost, "/v2/templates/build-123/builds/build-123", strings.NewReader(`{}`))
	req.Header.Set(headerE2BSandboxID, "unrelated-sandbox")
	req.Header.Set(headerE2BTargetPort, "49983")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
}

func TestGatewayMetricsPathDoesNotRequireAPIKey(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNotFound)
	}
}

func TestGatewayLeavesDataPlaneAuthorizationToRuntime(t *testing.T) {
	const sandboxID = "0191f4d0-7b2a-7c11-9c2d-0123456789ab"
	lookupCalls := 0
	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			lookupCalls++
			return nil, fmt.Errorf("lookup reached")
		},
	}, time.Second, 1024)
	handler := server.Handler()

	for i, tt := range []struct {
		port, header, value string
	}{
		{port: "8080"},
		{port: "49983", header: headerTrafficToken, value: "runtime-validates-this-token"},
		{port: "49983", header: headerTrafficToken, value: "wrong-token"},
		{port: "8080", header: headerEnvdAccessToken, value: "runtime-validates-this-token"},
	} {
		req := httptest.NewRequest(http.MethodGet, "/proxy", nil)
		req.Header.Set(headerE2BSandboxID, sandboxID)
		req.Header.Set(headerE2BTargetPort, tt.port)
		if tt.header != "" {
			req.Header.Set(tt.header, tt.value)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code == http.StatusUnauthorized || lookupCalls != i+1 {
			t.Fatalf("data plane case %d: status=%d lookup calls=%d", i, recorder.Code, lookupCalls)
		}
	}

	req := httptest.NewRequest(http.MethodPost, "/sandboxes/"+sandboxID+"/pause", nil)
	req.Header.Set(headerE2BSandboxID, sandboxID)
	req.Header.Set(headerTrafficToken, "runtime-validates-this-token")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusUnauthorized || lookupCalls != 4 {
		t.Fatalf("scoped token reached control plane: status=%d lookup calls=%d", recorder.Code, lookupCalls)
	}
}

func TestGatewayReturnsLabelAffinitySchedulingError(t *testing.T) {
	const message = "no eligible nodes match label affinity"
	for _, path := range []string{"/sandboxes", "/v2/sandboxes", "/sandboxes-cold"} {
		t.Run(path, func(t *testing.T) {
			upstreamCalls := 0
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				upstreamCalls++
				w.WriteHeader(http.StatusCreated)
			}))
			defer upstream.Close()
			scheduleCalls := 0
			server := newTestServer(t, stubSchedulerClient{
				scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					scheduleCalls++
					metadata := req.GetHint().GetNewSandbox().GetMetadata()
					if path == "/sandboxes-cold" {
						metadata = req.GetHint().GetNewColdSandbox().GetMetadata()
					}
					if metadata["pool"] != "gpu" {
						t.Fatalf("scheduling metadata = %v; want pool=gpu", metadata)
					}
					return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "fallback", Endpoint: upstream.URL}},
						status.Error(codes.Unavailable, message)
				},
			}, time.Second, 1024)
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"metadata":{"pool":"gpu"}}`))
			authenticatedTestHandler(server).ServeHTTP(response, request)
			if response.Code != http.StatusServiceUnavailable || strings.TrimSpace(response.Body.String()) != message {
				t.Fatalf("response = %d %q; want 503 with affinity error", response.Code, response.Body.String())
			}
			if scheduleCalls != 1 || upstreamCalls != 0 {
				t.Fatalf("schedule calls = %d, upstream calls = %d; want 1, 0", scheduleCalls, upstreamCalls)
			}
		})
	}
}

func TestGatewayConfiguredScheduleHintBodyLimit(t *testing.T) {
	const base = `{"metadata":{"pool":"gpu"}}`
	body := base + strings.Repeat(" ", 65537-len(base))
	for _, tc := range []struct {
		name     string
		limit    int64
		wantPool string
	}{
		{"default", 0, ""},
		{"increased", 131072, "gpu"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"/sandboxes", "/v2/sandboxes", "/sandboxes-cold"} {
				scheduled := false
				server := newTestServer(t, stubSchedulerClient{
					scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
						scheduled = true
						metadata := req.GetHint().GetNewSandbox().GetMetadata()
						if path == "/sandboxes-cold" {
							metadata = req.GetHint().GetNewColdSandbox().GetMetadata()
						}
						if metadata["pool"] != tc.wantPool {
							t.Fatalf("%s: pool = %q; want %q", path, metadata["pool"], tc.wantPool)
						}
						return nil, status.Error(codes.Unavailable, "no nodes available")
					},
				}, time.Second, 1024, func(options *ServerOptions) {
					options.ScheduleHintMaxBodyBytes = tc.limit
				})
				response := httptest.NewRecorder()
				authenticatedTestHandler(server).ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
				if !scheduled || response.Code != http.StatusServiceUnavailable {
					t.Fatalf("%s: scheduled = %v, status = %d; want true, 503", path, scheduled, response.Code)
				}
			}
		})
	}
}

func TestGatewayOversizedScheduleHintPolicy(t *testing.T) {
	for _, path := range []string{"/sandboxes", "/v2/sandboxes", "/sandboxes-cold"} {
		t.Run(path, func(t *testing.T) {
			for _, tc := range []struct {
				name          string
				reject        bool
				size          int
				unknownLength bool
				wantStatus    int
				wantPool      string
			}{
				{"skip", false, 129, false, http.StatusNoContent, ""},
				{"skip unknown length", false, 129, true, http.StatusNoContent, ""},
				{"reject", true, 129, false, http.StatusRequestEntityTooLarge, ""},
				{"reject unknown length", true, 129, true, http.StatusRequestEntityTooLarge, ""},
				{"at limit", true, 128, false, http.StatusNoContent, "gpu"},
				{"at limit unknown length", true, 128, true, http.StatusNoContent, "gpu"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					const base = `{"metadata":{"pool":"gpu"}}`
					body := base + strings.Repeat(" ", tc.size-len(base))
					forwarded := make(chan string, 1)
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						data, err := io.ReadAll(r.Body)
						if err != nil {
							t.Error(err)
						}
						forwarded <- string(data)
						w.WriteHeader(http.StatusNoContent)
					}))
					defer upstream.Close()
					scheduled := false
					server := newTestServer(t, stubSchedulerClient{
						scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
							scheduled = true
							metadata := req.GetHint().GetNewSandbox().GetMetadata()
							if path == "/sandboxes-cold" {
								metadata = req.GetHint().GetNewColdSandbox().GetMetadata()
							}
							if metadata["pool"] != tc.wantPool {
								t.Fatalf("pool = %q; want %q", metadata["pool"], tc.wantPool)
							}
							return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "node", Endpoint: upstream.URL}}, nil
						},
					}, time.Second, 1024, func(options *ServerOptions) {
						options.ScheduleHintMaxBodyBytes = 128
						options.ScheduleHintRejectOversized = tc.reject
					})
					request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
					if tc.unknownLength {
						request.ContentLength = -1
						request.TransferEncoding = []string{"chunked"}
					}
					response := httptest.NewRecorder()
					authenticatedTestHandler(server).ServeHTTP(response, request)
					if response.Code != tc.wantStatus {
						t.Fatalf("status = %d, body = %q; want %d", response.Code, response.Body.String(), tc.wantStatus)
					}
					if tc.wantStatus == http.StatusRequestEntityTooLarge {
						if scheduled || len(forwarded) != 0 || strings.TrimSpace(response.Body.String()) != "request body exceeds scheduling hint size limit" {
							t.Fatalf("oversized request was scheduled or forwarded, or returned an incorrect error: %s", response.Body.String())
						}
					} else if !scheduled || len(forwarded) != 1 || <-forwarded != body {
						t.Fatal("request was not scheduled and forwarded with its full body")
					}
				})
			}
		})
	}
}

func TestGatewayScheduleHintReadErrorStillReturnsBadRequest(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024, func(options *ServerOptions) {
		options.ScheduleHintRejectOversized = true
	})
	request := httptest.NewRequest(http.MethodPost, "/sandboxes", nil)
	request.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
	response := httptest.NewRecorder()
	authenticatedTestHandler(server).ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || strings.TrimSpace(response.Body.String()) != "failed to read request body" {
		t.Fatalf("read error response = %d %q; want 400", response.Code, response.Body.String())
	}
}

func TestNewServerRejectsInvalidScheduleHintBodyLimit(t *testing.T) {
	for _, limit := range []int64{-1, 1<<63 - 1} {
		_, err := NewServer(zap.NewNop(), stubSchedulerClient{}, ServerOptions{
			APIKey:                   testAPIKey,
			ScheduleHintMaxBodyBytes: limit,
		})
		if err == nil {
			t.Fatalf("NewServer accepted invalid schedule hint body limit %d", limit)
		}
	}
}

func TestGatewayRejectsIncompleteProxyRouteBeforeScheduling(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			t.Fatal("unexpected Schedule")
			return nil, nil
		},
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			t.Fatal("unexpected LookupNode")
			return nil, nil
		},
	}, time.Second, 1024)
	handler := server.Handler()

	check := func(path string, headers map[string]string) {
		t.Helper()
		for _, key := range []string{"", "wrong-key", testAPIKey} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			for name, value := range headers {
				req.Header.Set(name, value)
			}
			if key != "" {
				req.Header.Set(headerAPIKey, key)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s with %v: status = %d, want 400", path, headers, rec.Code)
			}
		}
	}
	check("/proxy", nil)
	for _, path := range []string{"/files", "/proxy", "/proxy/files", "/health", "/metrics", "/sandboxes/"} {
		check(path, map[string]string{headerSandboxID: "sbx-only"})
		check(path, map[string]string{headerE2BSandboxID: "sbx-only"})
		check(path, map[string]string{headerTargetPort: "8080"})
		check(path, map[string]string{headerE2BTargetPort: "8080"})
		check(path, map[string]string{headerTargetPort: ""})
	}
	for _, port := range []string{"", "0", "65536", "invalid"} {
		check("/files", map[string]string{headerSandboxID: "sbx-only", headerTargetPort: port})
	}
}

func TestGatewayRoutingHeadersDoNotOverrideControlPlaneAuth(t *testing.T) {
	handler := newTestServer(t, stubSchedulerClient{}, time.Second, 1024).Handler()
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/sandboxes"},
		{http.MethodPost, "/sandboxes"},
		{http.MethodPost, "/sandboxes/sbx-1/pause"},
		{http.MethodGet, "/snapshots/snap-1"},
		{http.MethodGet, "/nodes"},
		{http.MethodGet, "/volumes"},
	} {
		for _, complete := range []bool{false, true} {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set(headerSandboxID, "sbx-1")
			if complete {
				req.Header.Set(headerTargetPort, "8080")
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s %s: status = %d, want 401", tc.method, tc.path, rec.Code)
			}
		}
	}
}

func withSandboxProxyDomains(domains ...string) testServerOption {
	return func(options *ServerOptions) {
		options.SandboxProxyDomains = domains
	}
}

func withDebugMode(enabled bool) testServerOption {
	return func(options *ServerOptions) {
		options.DebugMode = enabled
	}
}

func withQueryOnlyScheduler(client schedulerv1.SchedulerClient) testServerOption {
	return func(options *ServerOptions) {
		options.QueryOnlySchedulerClient = client
	}
}

func TestSandboxIDFromHeadersPrimary(t *testing.T) {
	h := http.Header{}
	h.Set("x-agentenv-sandbox-id", "abc123")
	id, ok := sandboxIDFromHeaders(h)
	if !ok || id != "abc123" {
		t.Fatalf("expected abc123, got %q (ok=%v)", id, ok)
	}
}

func TestSandboxIDFromHeadersE2B(t *testing.T) {
	h := http.Header{}
	h.Set("e2b-sandbox-id", "xyz")
	id, ok := sandboxIDFromHeaders(h)
	if !ok || id != "xyz" {
		t.Fatalf("expected xyz, got %q (ok=%v)", id, ok)
	}
}

func TestSandboxIDFromHeadersMissing(t *testing.T) {
	_, ok := sandboxIDFromHeaders(http.Header{})
	if ok {
		t.Fatal("expected no sandbox id when headers absent")
	}
}

func TestHasProxyRoutingHeaders(t *testing.T) {
	agentenvSandboxHeader := http.Header{}
	agentenvSandboxHeader.Set(headerSandboxID, "sbx-1")

	e2bPortHeader := http.Header{}
	e2bPortHeader.Set(headerE2BTargetPort, "49983")

	tests := []struct {
		name    string
		headers http.Header
		want    bool
	}{
		{
			name:    "agentenv sandbox header",
			headers: agentenvSandboxHeader,
			want:    true,
		},
		{
			name:    "e2b port header",
			headers: e2bPortHeader,
			want:    true,
		},
		{
			name:    "no proxy headers",
			headers: http.Header{},
			want:    false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasProxyRoutingHeaders(tc.headers); got != tc.want {
				t.Fatalf("hasProxyRoutingHeaders() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNodeIDFromPath(t *testing.T) {
	tests := []struct {
		name string
		path string
		want string
		ok   bool
	}{
		{name: "node detail", path: "/nodes/node-a", want: "node-a", ok: true},
		{name: "node detail trailing slash", path: "/nodes/node-a/", ok: false},
		{name: "nodes list", path: "/nodes", ok: false},
		{name: "nested path", path: "/nodes/node-a/extra", ok: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := nodeIDFromPath(tc.path)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("nodeIDFromPath(%q) = (%q, %v), want (%q, %v)", tc.path, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestWriteJSONEncodeErrorReturnsInternalServerError(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	recorder := httptest.NewRecorder()

	server.writeJSON(recorder, http.StatusOK, map[string]any{
		"unsupported": make(chan int),
	})

	resp := recorder.Result()
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status code = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "text/plain;") {
		t.Fatalf("content type = %q, want text/plain error response", got)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if !strings.Contains(string(body), "failed to encode response") {
		t.Fatalf("body = %q, want encode failure message", string(body))
	}
}

type largeNodeListScheduler struct {
	schedulerv1.UnimplementedSchedulerServer
}

func (largeNodeListScheduler) ListObservedNodes(context.Context, *schedulerv1.ListObservedNodesRequest) (*schedulerv1.ListObservedNodesResponse, error) {
	cfg := strings.Repeat("x", 40<<10)
	nodes := make([]*schedulerv1.ObservedNode, 128)
	for i := range nodes {
		nodes[i] = &schedulerv1.ObservedNode{
			NodeId:      fmt.Sprintf("node-%d", i),
			MachineInfo: &schedulerv1.MachineInfo{CpuConfigJson: cfg},
		}
	}
	return &schedulerv1.ListObservedNodesResponse{Nodes: nodes}, nil
}

func TestNodeListAcceptsLargeSchedulerResponse(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	schedulerv1.RegisterSchedulerServer(server, largeNodeListScheduler{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	gateway := newTestServer(t, schedulerv1.NewSchedulerClient(conn), 5*time.Second, 4<<20)
	response := httptest.NewRecorder()
	authenticatedTestHandler(gateway).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/nodes", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("GET /nodes returned %d: %s", response.Code, response.Body)
	}
	var nodes []nodeListItem
	if err := json.Unmarshal(response.Body.Bytes(), &nodes); err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 128 || nodes[127].ID != "node-127" {
		t.Fatalf("incomplete node list: got %d nodes", len(nodes))
	}
}

func TestHandleProxyReturnsAggregatedNodesFromScheduler(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{
		listObservedFunc: func(_ context.Context, req *schedulerv1.ListObservedNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListObservedNodesResponse, error) {
			if req.GetClusterId() != "cluster-1" {
				t.Fatalf("unexpected cluster id: %s", req.GetClusterId())
			}

			return &schedulerv1.ListObservedNodesResponse{
				Nodes: []*schedulerv1.ObservedNode{
					{
						NodeId:            "node-a",
						ClusterId:         "cluster-1",
						ServiceInstanceId: "svc-a",
						Version:           "0.1.0",
						Commit:            "abc123",
						MachineInfo: &schedulerv1.MachineInfo{
							CpuFamily:       "6",
							CpuModel:        "158",
							CpuModelName:    "Intel",
							CpuArchitecture: "x86_64",
						},
						Snapshot: &schedulerv1.NodeSnapshot{
							Status:               schedulerv1.NodeStatus_NODE_STATUS_READY,
							SandboxCount:         3,
							SandboxStartingCount: 1,
							AllocatedCpu:         4,
							AllocatedMemoryBytes: 1024,
							CpuPercent:           50,
							CpuCount:             8,
							MemoryUsedBytes:      2048,
							MemoryTotalBytes:     4096,
							CreateSuccesses:      9,
							CreateFails:          2,
						},
					},
				},
			}, nil
		},
	}, 5*time.Second, 4<<20)

	request := httptest.NewRequest(http.MethodGet, "http://gateway.test/nodes?clusterID=cluster-1", nil)
	response := httptest.NewRecorder()

	authenticatedTestHandler(server).ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", response.Code)
	}

	var nodes []map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &nodes); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if len(nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(nodes))
	}

	if got := nodes[0]["id"]; got != "node-a" {
		t.Fatalf("unexpected node id field: %v", got)
	}

	if got := nodes[0]["status"]; got != "ready" {
		t.Fatalf("unexpected status field: %v", got)
	}
}

func TestHandleProxyDirectForwardsNodeDetail(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/nodes/node-a" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if got := r.URL.Query().Get("clusterID"); got != "cluster-1" {
			t.Fatalf("unexpected clusterID query: %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"node-a"}`))
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		getNodeFunc: func(_ context.Context, req *schedulerv1.GetNodeRequest, _ ...grpc.CallOption) (*schedulerv1.GetNodeResponse, error) {
			if req.GetNodeId() != "node-a" {
				t.Fatalf("unexpected node id: %s", req.GetNodeId())
			}
			if req.GetClusterId() != "cluster-1" {
				t.Fatalf("unexpected cluster id: %s", req.GetClusterId())
			}
			return &schedulerv1.GetNodeResponse{
				Node: &schedulerv1.ObservedNode{NodeId: "node-a", Endpoint: upstream.URL},
			}, nil
		},
	}, 5*time.Second, 4<<20)

	request := httptest.NewRequest(http.MethodGet, "http://gateway.test/nodes/node-a?clusterID=cluster-1", nil)
	response := httptest.NewRecorder()

	authenticatedTestHandler(server).ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", response.Code)
	}
	if strings.TrimSpace(response.Body.String()) != `{"id":"node-a"}` {
		t.Fatalf("unexpected response body: %s", response.Body.String())
	}
}

func TestLookupNodeUsesQueryOnlySchedulerClient(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	mainLookupCalled := make(chan struct{}, 1)
	mainScheduler := stubSchedulerClient{
		lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			mainLookupCalled <- struct{}{}
			return nil, fmt.Errorf("main scheduler lookup should not be used")
		},
	}
	queryScheduler := stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-1" {
				return nil, fmt.Errorf("lookup sandbox id = %q, want %q", req.GetSandboxId(), "sbx-1")
			}
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL}}, nil
		},
	}
	server := newTestServer(t, mainScheduler, time.Second, 1024, withQueryOnlyScheduler(queryScheduler))

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/health", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Header.Set(headerSandboxID, "sbx-1")
	req.Header.Set(headerTargetPort, "8080")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusNoContent)
	}
	select {
	case <-mainLookupCalled:
		t.Fatal("main scheduler handled LookupNode; want query-only scheduler")
	default:
	}
}

func TestSandboxIDExtractionPathPreferredOverHeader(t *testing.T) {
	h := http.Header{}
	h.Set("x-agentenv-sandbox-id", "from-header")

	route, ok := matchPathRoute(http.MethodPost, "/sandboxes/from-path/pause")
	id := route.id
	if !ok {
		id, ok = sandboxIDFromHeaders(h)
	}

	if !ok || id != "from-path" {
		t.Fatalf("expected path sandbox id to win, got %q (ok=%v)", id, ok)
	}
}

func TestSandboxControlPlaneRequestStripsRoutingHeaders(t *testing.T) {
	for _, path := range []string{"/sandboxes/sbx-path/connect", "/v2/sandboxes/sbx-path/connect"} {
		t.Run(path, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != path || hasProxyRoutingHeaders(r.Header) || r.Header.Get(headerAPIKey) != testAPIKey {
					t.Errorf("unexpected path or headers on control-plane request to %s", r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"sandboxID":"sbx-path"}`))
			}))
			defer upstream.Close()

			server := newTestServer(t, stubSchedulerClient{
				lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
					if req.GetSandboxId() != "sbx-path" {
						return nil, fmt.Errorf("lookup sandbox id = %q, want %q", req.GetSandboxId(), "sbx-path")
					}
					return &schedulerv1.LookupNodeResponse{
						Node: &schedulerv1.Node{
							NodeId:   "node-1",
							Endpoint: upstream.URL,
						},
					}, nil
				},
			}, time.Second, 1024)

			gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
			defer gatewayServer.Close()

			req, err := http.NewRequest(http.MethodPost, gatewayServer.URL+path, strings.NewReader(`{"timeout":60}`))
			if err != nil {
				t.Fatalf("build connect request failed: %v", err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(headerSandboxID, "other")
			req.Header.Set(headerTargetPort, "8080")
			req.Header.Set(headerE2BSandboxID, "other")
			req.Header.Set(headerE2BTargetPort, "49983")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("connect request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusCreated {
				t.Fatalf("connect status = %d, want %d", resp.StatusCode, http.StatusCreated)
			}
		})
	}
}

func TestShouldRecordAssignment(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		path       string
		route      routeSource
		hasSandbox bool
		want       bool
	}{
		{name: "create sandbox", method: http.MethodPost, path: "/sandboxes", route: routeSourceSchedule, hasSandbox: false, want: true},
		{name: "create sandbox with trailing slash", method: http.MethodPost, path: "/sandboxes/", route: routeSourceSchedule, hasSandbox: false, want: false},
		{name: "create v2 sandbox", method: http.MethodPost, path: "/v2/sandboxes", route: routeSourceSchedule, hasSandbox: false, want: true},
		{name: "create v2 sandbox with trailing slash", method: http.MethodPost, path: "/v2/sandboxes/", route: routeSourceSchedule, hasSandbox: false, want: false},
		{name: "create cold sandbox", method: http.MethodPost, path: "/sandboxes-cold", route: routeSourceSchedule, hasSandbox: false, want: true},
		{name: "create cold sandbox with trailing slash", method: http.MethodPost, path: "/sandboxes-cold/", route: routeSourceSchedule, hasSandbox: false, want: false},
		{name: "fork sandbox records child assignment", method: http.MethodPost, path: "/sandboxes/sbx-1/fork", route: routeSourcePath, hasSandbox: true, want: true},
		{name: "fork-shaped host route is data plane", method: http.MethodPost, path: "/sandboxes/sbx-1/fork", route: routeSourceHost, hasSandbox: true, want: false},
		{name: "fork-shaped header route is data plane", method: http.MethodPost, path: "/sandboxes/sbx-1/fork", route: routeSourceHeader, hasSandbox: true, want: false},
		{name: "build-shaped header route is data plane", method: http.MethodPost, path: "/v2/templates/t/builds/b", route: routeSourceHeader, hasSandbox: true, want: false},
		{name: "list sandboxes", method: http.MethodGet, path: "/sandboxes", route: routeSourceSchedule, hasSandbox: false, want: false},
		{name: "get cold sandbox path", method: http.MethodGet, path: "/sandboxes-cold", route: routeSourceSchedule, hasSandbox: false, want: false},
		{name: "control plane path", method: http.MethodPost, path: "/sandboxes/sbx-1/pause", route: routeSourcePath, hasSandbox: true, want: false},
		{name: "other post path", method: http.MethodPost, path: "/templates", route: routeSourceSchedule, hasSandbox: false, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, tc.path, nil)
			if err != nil {
				t.Fatalf("build request failed: %v", err)
			}
			got := shouldRecordAssignment(req, tc.route, tc.hasSandbox)
			if got != tc.want {
				t.Fatalf("expected %v, got %v", tc.want, got)
			}
		})
	}
}

func TestSandboxIDFromHeadersOnResponse(t *testing.T) {
	h := http.Header{}
	h.Set("X-Agentenv-Sandbox-Id", "resp-sbx-1")
	id, ok := sandboxIDFromHeaders(h)
	if !ok || id != "resp-sbx-1" {
		t.Fatalf("expected sandbox id from response header, got %q (ok=%v)", id, ok)
	}
}

func TestExtractSandboxIDFromResponse(t *testing.T) {
	ids := extractSandboxIDsFromResponse([]byte(`{"sandboxID":"sbx-123"}`))
	if !equalStrings(ids, []string{"sbx-123"}) {
		t.Fatalf("expected sandbox id to be extracted, got %#v", ids)
	}
	ids = extractSandboxIDsFromResponse([]byte(`{"sandboxes":[{"sandboxID":"sbx-1"},{"sandboxID":"sbx-2"}]}`))
	if !equalStrings(ids, []string{"sbx-1", "sbx-2"}) {
		t.Fatalf("expected batch sandbox ids, got %#v", ids)
	}
	forkBody := []byte(`[{"sandbox":{"sandboxID":"sbx-child-1"}},{"sandbox":{"sandboxID":"sbx-child-2"}},{"error":{"message":"failed"}}]`)
	if ids := extractSandboxIDsFromResponse(forkBody); len(ids) != 0 {
		t.Fatalf("generic response parser should not infer fork ids, got %#v", ids)
	}
	if ids := extractForkSandboxIDsFromResponse(forkBody); !equalStrings(ids, []string{"sbx-child-1", "sbx-child-2"}) {
		t.Fatalf("expected fork child sandbox ids, got %#v", ids)
	}
}

func TestUpstreamTargetPaths(t *testing.T) {
	tests := []struct {
		name        string
		routeSource routeSource
		path        string
		want        string
	}{
		{
			name:        "header route prefixes /proxy",
			routeSource: routeSourceHeader,
			path:        "/sandboxes/sbx-1/files",
			want:        "/proxy/sandboxes/sbx-1/files",
		},
		{
			name:        "host route preserves path",
			routeSource: routeSourceHost,
			path:        "/readyz",
			want:        "/readyz",
		},
		{
			name:        "header route root path",
			routeSource: routeSourceHeader,
			path:        "/",
			want:        "/proxy/",
		},
		{
			name:        "path route unchanged",
			routeSource: routeSourcePath,
			path:        "/sandboxes/sbx-1/pause",
			want:        "/sandboxes/sbx-1/pause",
		},
		{
			name:        "schedule route unchanged",
			routeSource: routeSourceSchedule,
			path:        "/sandboxes",
			want:        "/sandboxes",
		},
		{
			name:        "header route preserves escaping",
			routeSource: routeSourceHeader,
			path:        "/sandboxes/a%2Fb/%2525",
			want:        "/proxy/sandboxes/a%2Fb/%2525",
		},
		{
			name:        "host route preserves escaping",
			routeSource: routeSourceHost,
			path:        "/api/foo%2Fbar",
			want:        "/api/foo%2Fbar",
		},
		{
			name:        "path route preserves escaping",
			routeSource: routeSourcePath,
			path:        "/sandboxes/a%2Fb/%2525",
			want:        "/sandboxes/a%2Fb/%2525",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			want := httptest.NewRequest(http.MethodGet, tc.want, nil)
			path, escaped := upstreamTargetPaths(tc.routeSource, req.URL.Path, req.URL.EscapedPath())
			if path != want.URL.Path || escaped != tc.want {
				t.Fatalf("upstream paths = (%q, %q), want (%q, %q)", path, escaped, want.URL.Path, tc.want)
			}
		})
	}
}

func TestRequestEscapedPath(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://example.test/sandboxes/a%2Fb/%2525?x=1", nil)
	if got := requestEscapedPath(req); got != "/sandboxes/a%2Fb/%2525" {
		t.Fatalf("requestEscapedPath() = %q, want %q", got, "/sandboxes/a%2Fb/%2525")
	}
}

func TestJoinUpstreamPreservesRawEscapedPath(t *testing.T) {
	target, err := joinUpstream(
		"http://upstream:8000/base",
		"/proxy/sandboxes/a/b/%25",
		"/proxy/sandboxes/a%2Fb/%2525",
		"x=1",
	)
	if err != nil {
		t.Fatalf("joinUpstream() error = %v", err)
	}
	parsed, err := url.Parse(target)
	if err != nil {
		t.Fatalf("url.Parse() error = %v", err)
	}
	if parsed.EscapedPath() != "/base/proxy/sandboxes/a%2Fb/%2525" {
		t.Fatalf("EscapedPath() = %q, want %q", parsed.EscapedPath(), "/base/proxy/sandboxes/a%2Fb/%2525")
	}
}

func mustListedSandbox(id string, startedAt string, state string, envdVersion string) listedSandbox {
	parsed, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		panic(err)
	}
	payload, err := json.Marshal(map[string]any{
		"sandboxID":   id,
		"startedAt":   parsed.UTC(),
		"state":       state,
		"envdVersion": envdVersion,
	})
	if err != nil {
		panic(err)
	}

	var item listedSandbox
	if err := json.Unmarshal(payload, &item); err != nil {
		panic(err)
	}
	return item
}

func decodeListedSandboxResponse(t *testing.T, body io.Reader) []listedSandbox {
	t.Helper()
	var items []listedSandbox
	if err := json.NewDecoder(body).Decode(&items); err != nil {
		t.Fatalf("decode listed sandbox response failed: %v", err)
	}
	return items
}

func sandboxIDs(items []listedSandbox) []string {
	ids := make([]string, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.sandboxID)
	}
	return ids
}

func TestHandleProxyAggregatesSandboxListAcrossNodes(t *testing.T) {
	type upstreamRequestSnapshot struct {
		query         url.Values
		host          string
		forwardedHost string
		forwardedURI  string
	}

	requests := make(chan upstreamRequestSnapshot, 2)
	newNode := func(items []listedSandbox) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests <- upstreamRequestSnapshot{
				query:         r.URL.Query(),
				host:          r.Host,
				forwardedHost: r.Header.Get("X-Forwarded-Host"),
				forwardedURI:  r.Header.Get("X-Forwarded-URI"),
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(items)
		}))
	}

	nodeA := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000002", "2026-01-01T00:00:02Z", "running", "envd-a"),
	})
	defer nodeA.Close()
	nodeB := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:02Z", "running", "envd-b"),
		mustListedSandbox("00000000-0000-0000-0000-000000000003", "2026-01-01T00:00:01Z", "running", "envd-c"),
	})
	defer nodeB.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-a", Endpoint: nodeA.URL},
					{NodeId: "node-b", Endpoint: nodeB.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/sandboxes?metadata=team%3Dalpha", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Host = "gateway.test"

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("aggregate sandbox list request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	items := decodeListedSandboxResponse(t, resp.Body)
	if got := sandboxIDs(items); !equalStrings(got, []string{
		"00000000-0000-0000-0000-000000000001",
		"00000000-0000-0000-0000-000000000002",
		"00000000-0000-0000-0000-000000000003",
	}) {
		t.Fatalf("sandbox ids = %v", got)
	}

	for i := 0; i < 2; i++ {
		upstreamReq := <-requests
		if upstreamReq.query.Get("metadata") != "team=alpha" {
			t.Fatalf("metadata query = %q, want %q", upstreamReq.query.Get("metadata"), "team=alpha")
		}
		if upstreamReq.host != "gateway.test" {
			t.Fatalf("upstream host = %q, want %q", upstreamReq.host, "gateway.test")
		}
		if upstreamReq.forwardedHost != "gateway.test" {
			t.Fatalf("X-Forwarded-Host = %q, want %q", upstreamReq.forwardedHost, "gateway.test")
		}
		if upstreamReq.forwardedURI != "/sandboxes?metadata=team%3Dalpha" {
			t.Fatalf("X-Forwarded-URI = %q, want %q", upstreamReq.forwardedURI, "/sandboxes?metadata=team%3Dalpha")
		}
	}
}

func TestHandleProxyClusterListPreservesNodeFields(t *testing.T) {
	const upstreamBody = `[{"templateID":"template","sandboxID":"00000000-0000-0000-0000-000000000001","startedAt":"2026-01-01T00:00:01Z","state":"running","volumeMounts":[{"name":"workspace","path":"/mnt/data"}],"futureField":{"nested":[1,true,"value"]}}]`

	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(upstreamBody))
	}))
	defer node.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{{NodeId: "node-a", Endpoint: node.URL}},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	var want any
	if err := json.Unmarshal([]byte(upstreamBody), &want); err != nil {
		t.Fatalf("decode expected response failed: %v", err)
	}

	for _, path := range []string{"/sandboxes", "/v2/sandboxes?limit=10"} {
		t.Run(path, func(t *testing.T) {
			resp, err := http.Get(gatewayServer.URL + path)
			if err != nil {
				t.Fatalf("cluster list request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
			}

			var got any
			if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
				t.Fatalf("decode cluster list response failed: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("cluster list response = %#v, want %#v", got, want)
			}
		})
	}
}

func TestHandleProxyAggregatesV2SandboxesWithGlobalPagination(t *testing.T) {
	requests := make(chan url.Values, 4)
	newNode := func(items []listedSandbox) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests <- r.URL.Query()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(items)
		}))
	}

	nodeA := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000003", "2026-01-01T00:00:03Z", "running", "envd-a"),
	})
	defer nodeA.Close()
	nodeB := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000002", "2026-01-01T00:00:02Z", "paused", "envd-b"),
		mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:01Z", "running", "envd-c"),
	})
	defer nodeB.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-a", Endpoint: nodeA.URL},
					{NodeId: "node-b", Endpoint: nodeB.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/v2/sandboxes?metadata=team%3Dalpha&state=running%2Cpaused&order=desc&startedAfter=2026-01-01T00%3A00%3A00Z&template=tmpl&limit=2", nil)
	if err != nil {
		t.Fatalf("build first page request failed: %v", err)
	}
	req.Host = "gateway.test"

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("first page request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first page status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	pageOne := decodeListedSandboxResponse(t, resp.Body)
	if got := sandboxIDs(pageOne); !equalStrings(got, []string{
		"00000000-0000-0000-0000-000000000003",
		"00000000-0000-0000-0000-000000000002",
	}) {
		t.Fatalf("first page ids = %v", got)
	}

	nextToken := resp.Header.Get("x-next-token")
	if nextToken == "" {
		t.Fatal("expected x-next-token on first page")
	}
	if got := resp.Header.Get("x-total-running"); got != "2" {
		t.Fatalf("first page x-total-running = %q, want 2", got)
	}

	req, err = http.NewRequest(http.MethodGet, gatewayServer.URL+"/v2/sandboxes?metadata=team%3Dalpha&state=running%2Cpaused&order=desc&startedAfter=2026-01-01T00%3A00%3A00Z&template=tmpl&limit=2&nextToken="+url.QueryEscape(nextToken), nil)
	if err != nil {
		t.Fatalf("build second page request failed: %v", err)
	}
	req.Host = "gateway.test"

	respTwo, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("second page request failed: %v", err)
	}
	defer respTwo.Body.Close()

	if respTwo.StatusCode != http.StatusOK {
		t.Fatalf("second page status = %d, want %d", respTwo.StatusCode, http.StatusOK)
	}

	pageTwo := decodeListedSandboxResponse(t, respTwo.Body)
	if got := sandboxIDs(pageTwo); !equalStrings(got, []string{
		"00000000-0000-0000-0000-000000000001",
	}) {
		t.Fatalf("second page ids = %v", got)
	}
	if got := respTwo.Header.Get("x-next-token"); got != "" {
		t.Fatalf("second page x-next-token = %q, want empty", got)
	}
	if got := respTwo.Header.Get("x-total-running"); got != "2" {
		t.Fatalf("second page x-total-running = %q, want 2", got)
	}

	for i := 0; i < 4; i++ {
		query := <-requests
		if query.Get("metadata") != "team=alpha" {
			t.Fatalf("metadata query = %q, want %q", query.Get("metadata"), "team=alpha")
		}
		if query.Get("state") != "running,paused" {
			t.Fatalf("state query = %q, want %q", query.Get("state"), "running,paused")
		}
		if query.Get("order") != "desc" {
			t.Fatalf("order query = %q, want %q", query.Get("order"), "desc")
		}
		if query.Get("startedAfter") != "2026-01-01T00:00:00Z" {
			t.Fatalf("startedAfter query = %q, want %q", query.Get("startedAfter"), "2026-01-01T00:00:00Z")
		}
		if query.Get("template") != "tmpl" {
			t.Fatalf("template query = %q, want %q", query.Get("template"), "tmpl")
		}
		if query.Get("limit") != "" {
			t.Fatalf("limit query = %q, want empty", query.Get("limit"))
		}
		if query.Get("nextToken") != "" {
			t.Fatalf("nextToken query = %q, want empty", query.Get("nextToken"))
		}
	}
}

func TestHandleProxyAggregatesV2SandboxesAscendingPagination(t *testing.T) {
	newNode := func(items []listedSandbox) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.URL.Query().Get("order"); got != "asc" {
				t.Errorf("order query = %q, want asc", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(items)
		}))
	}

	nodeA := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000003", "2026-01-01T00:00:02Z", "running", "envd-a"),
	})
	defer nodeA.Close()
	nodeB := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:01Z", "running", "envd-b"),
		mustListedSandbox("00000000-0000-0000-0000-000000000002", "2026-01-01T00:00:02Z", "paused", "envd-c"),
	})
	defer nodeB.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-a", Endpoint: nodeA.URL},
					{NodeId: "node-b", Endpoint: nodeB.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	request := func(nextToken string) (*http.Response, error) {
		query := "order=asc&limit=2"
		if nextToken != "" {
			query += "&nextToken=" + url.QueryEscape(nextToken)
		}
		req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/v2/sandboxes?"+query, nil)
		if err != nil {
			return nil, err
		}
		req.Host = "gateway.test"
		return http.DefaultClient.Do(req)
	}

	resp, err := request("")
	if err != nil {
		t.Fatalf("first page request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first page status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	nextToken := resp.Header.Get("x-next-token")
	if nextToken == "" {
		t.Fatal("expected x-next-token on first page")
	}
	if got := resp.Header.Get("x-total-running"); got != "2" {
		t.Fatalf("first page x-total-running = %q, want 2", got)
	}
	pageOne := decodeListedSandboxResponse(t, resp.Body)
	_ = resp.Body.Close()
	if got := sandboxIDs(pageOne); !equalStrings(got, []string{
		"00000000-0000-0000-0000-000000000001",
		"00000000-0000-0000-0000-000000000003",
	}) {
		t.Fatalf("first page ids = %v", got)
	}

	resp, err = request(nextToken)
	if err != nil {
		t.Fatalf("second page request failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second page status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	pageTwo := decodeListedSandboxResponse(t, resp.Body)
	_ = resp.Body.Close()
	if got := sandboxIDs(pageTwo); !equalStrings(got, []string{
		"00000000-0000-0000-0000-000000000002",
	}) {
		t.Fatalf("second page ids = %v", got)
	}
	if got := resp.Header.Get("x-next-token"); got != "" {
		t.Fatalf("second page x-next-token = %q, want empty", got)
	}
	if got := resp.Header.Get("x-total-running"); got != "2" {
		t.Fatalf("second page x-total-running = %q, want 2", got)
	}
}

func TestHandleProxyAggregatesSandboxListDedupsDuplicateSandboxIDs(t *testing.T) {
	newNode := func(items []listedSandbox) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(items)
		}))
	}

	nodeA := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:01Z", "running", "envd-old"),
	})
	defer nodeA.Close()
	nodeB := newNode([]listedSandbox{
		mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:03Z", "running", "envd-new"),
	})
	defer nodeB.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-a", Endpoint: nodeA.URL},
					{NodeId: "node-b", Endpoint: nodeB.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	resp, err := http.Get(gatewayServer.URL + "/v2/sandboxes?limit=10")
	if err != nil {
		t.Fatalf("dedupe request failed: %v", err)
	}
	defer resp.Body.Close()

	items := decodeListedSandboxResponse(t, resp.Body)
	if len(items) != 1 {
		t.Fatalf("expected 1 sandbox after dedupe, got %d", len(items))
	}
	var payload struct {
		EnvdVersion string `json:"envdVersion"`
	}
	if err := json.Unmarshal(items[0].payload, &payload); err != nil {
		t.Fatalf("decode deduped sandbox failed: %v", err)
	}
	if payload.EnvdVersion != "envd-new" {
		t.Fatalf("deduped sandbox envdVersion = %q, want %q", payload.EnvdVersion, "envd-new")
	}
}

func TestHandleProxyClusterListFailsWhenNodeFails(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]listedSandbox{
			mustListedSandbox("00000000-0000-0000-0000-000000000001", "2026-01-01T00:00:01Z", "running", "envd-a"),
		})
	}))
	defer healthy.Close()

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer failing.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "healthy", Endpoint: healthy.URL},
					{NodeId: "failing", Endpoint: failing.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	resp, err := http.Get(gatewayServer.URL + "/sandboxes")
	if err != nil {
		t.Fatalf("failing cluster list request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
}

func TestHandleProxyClusterListPropagatesUnauthorized(t *testing.T) {
	unauthorized := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "missing auth", http.StatusUnauthorized)
	}))
	defer unauthorized.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{
				Nodes: []*schedulerv1.Node{
					{NodeId: "node-a", Endpoint: unauthorized.URL},
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	resp, err := http.Get(gatewayServer.URL + "/sandboxes")
	if err != nil {
		t.Fatalf("unauthorized cluster list request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusUnauthorized)
	}
}

func equalStrings(got []string, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestIsStreamingRequest(t *testing.T) {
	tests := []struct {
		name    string
		headers http.Header
		want    bool
	}{
		{
			name: "grpc content type",
			headers: http.Header{
				"Content-Type": []string{"application/grpc+proto"},
			},
			want: true,
		},
		{
			name: "connect content type",
			headers: http.Header{
				"Content-Type": []string{"application/connect+proto"},
			},
			want: true,
		},
		{
			name: "connect protocol version header",
			headers: http.Header{
				"Connect-Protocol-Version": []string{"1"},
			},
			want: true,
		},
		{
			name: "grpc-web content type",
			headers: http.Header{
				"Content-Type": []string{"application/grpc-web+proto"},
			},
			want: true,
		},
		{
			name: "sse accept header",
			headers: http.Header{
				"Accept": []string{"text/event-stream"},
			},
			want: true,
		},
		{
			name: "te trailers",
			headers: http.Header{
				"Te": []string{"trailers"},
			},
			want: true,
		},
		{
			name: "normal json request",
			headers: http.Header{
				"Content-Type": []string{"application/json"},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, "/proxy", nil)
			if err != nil {
				t.Fatalf("build request failed: %v", err)
			}
			req.Header = tc.headers
			if got := isStreamingRequest(req); got != tc.want {
				t.Fatalf("isStreamingRequest() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsWebSocketRequest(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "/proxy", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Header.Set("Connection", "keep-alive, Upgrade")
	req.Header.Set("Upgrade", "websocket")

	if !isWebSocketRequest(req) {
		t.Fatal("expected request to be detected as websocket upgrade")
	}

	req.Header.Del("Upgrade")
	if isWebSocketRequest(req) {
		t.Fatal("expected request without upgrade header to be non-websocket")
	}
}

func TestRequestContextForProxy(t *testing.T) {
	t.Run("streaming reuses request context", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, "/proxy", nil)
		if err != nil {
			t.Fatalf("build request failed: %v", err)
		}
		routingCtx, cancelRouting := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancelRouting()
		ctx, cancel := requestContextForProxy(req, routingCtx, true)
		defer cancel()
		if req.Context() != ctx {
			t.Fatal("expected streaming request to reuse original context")
		}
	})

	t.Run("non-streaming reuses routing context", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, "/health", nil)
		if err != nil {
			t.Fatalf("build request failed: %v", err)
		}
		routingCtx, cancelRouting := context.WithTimeout(context.Background(), 5*time.Millisecond)
		defer cancelRouting()
		ctx, cancel := requestContextForProxy(req, routingCtx, false)
		defer cancel()
		if routingCtx != ctx {
			t.Fatal("expected non-streaming request to share routing context")
		}
		<-ctx.Done()
		if ctx.Err() == nil {
			t.Fatal("expected routing timeout context to be canceled")
		}
	})
}

func TestRequestContextNotCanceledWhenStreamingCancelCalled(t *testing.T) {
	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()
	req, err := http.NewRequestWithContext(baseCtx, http.MethodPost, "/proxy", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	routingCtx, cancelRouting := context.WithTimeout(context.Background(), time.Second)
	defer cancelRouting()
	ctx, cancel := requestContextForProxy(req, routingCtx, true)
	cancel()
	if err := ctx.Err(); err != nil {
		t.Fatalf("streaming cancel function should be no-op, got context err: %v", err)
	}
}

func TestSetXForwardedFor(t *testing.T) {
	h := http.Header{}
	setXForwardedFor(h, "10.0.0.2:12345")
	if got := h.Get("X-Forwarded-For"); got != "10.0.0.2" {
		t.Fatalf("X-Forwarded-For = %q, want %q", got, "10.0.0.2")
	}

	setXForwardedFor(h, "10.0.0.3:8080")
	if got := h.Get("X-Forwarded-For"); got != "10.0.0.3" {
		t.Fatalf("X-Forwarded-For overwrite = %q, want %q", got, "10.0.0.3")
	}
}

func TestInjectForwardedHeadersSetsXForwardedFor(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://gateway.test/sandboxes", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.RemoteAddr = "192.168.1.10:5000"
	req.Host = "gateway.test"

	h := http.Header{}
	h.Set("X-Forwarded-For", "10.0.0.1")
	injectForwardedHeaders(h, req)

	if got := h.Get("X-Forwarded-For"); got != "192.168.1.10" {
		t.Fatalf("X-Forwarded-For = %q, want %q", got, "192.168.1.10")
	}
}

func TestTemplateBuildAllocationRequiresRoutingBinding(t *testing.T) {
	for _, buildID := range []string{"build-123", "", "other-build"} {
		t.Run(fmt.Sprintf("build ID %q", buildID), func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("x-agentenv-build-id", buildID)
				w.WriteHeader(http.StatusAccepted)
			}))
			defer upstream.Close()
			server := newTestServer(t, stubSchedulerClient{
				scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "builder", Endpoint: upstream.URL}}, nil
				},
				recordAssignmentFunc: func(context.Context, *schedulerv1.RecordAssignmentRequest, ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
					if buildID != "build-123" {
						t.Error("attempted to bind an absent or mismatched build ID")
					}
					return nil, status.Error(codes.Unavailable, "scheduler unavailable")
				},
			}, time.Second, 1024)
			response := httptest.NewRecorder()
			authenticatedTestHandler(server).ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/templates/build-123/builds/build-123/builder", strings.NewReader(`{}`)))
			want := http.StatusServiceUnavailable
			if buildID != "build-123" {
				want = http.StatusBadGateway
			}
			if response.Code != want {
				t.Fatalf("got %d: %s, want %d", response.Code, response.Body.String(), want)
			}
		})
	}
}

func TestTemplateBuilderRoutingAndAssignment(t *testing.T) {
	requests := make(chan string, 4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.Path
		if r.Method == http.MethodPut {
			w.Header().Set("x-agentenv-build-id", "build-123")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"imageName":"aenv-build:build-123"}`))
		}
	}))
	defer upstream.Close()
	node := &schedulerv1.Node{NodeId: "builder-node", Endpoint: upstream.URL}
	recorded := make(chan string, 1)
	server := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			return &schedulerv1.ScheduleResponse{Node: node}, nil
		},
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "build-123" {
				return nil, fmt.Errorf("unexpected build binding: %s", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{Node: node}, nil
		},
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recorded <- req.GetSandboxId()
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 1024)
	for _, tc := range []struct{ method, path string }{
		{http.MethodPut, "/templates/build-123/builds/build-123/builder"},
		{http.MethodGet, "/templates/build-123/builds/build-123/builder"},
		{http.MethodGet, "/templates/build-123/builds/build-123/status"},
		{http.MethodGet, "/templates/build-123/builds/build-123/logs"},
		{http.MethodDelete, "/templates/build-123/builds/build-123/builder"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{}`))
		req.Header.Set(headerSandboxID, "unrelated-sandbox")
		req.Header.Set(headerTargetPort, "1234")
		unauthenticated := httptest.NewRecorder()
		server.Handler().ServeHTTP(unauthenticated, req)
		if unauthenticated.Code != http.StatusUnauthorized {
			t.Fatalf("template builder status = %d, want 401", unauthenticated.Code)
		}
		response := httptest.NewRecorder()
		authenticatedTestHandler(server).ServeHTTP(response, req)
		if response.Code >= 400 {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, response.Code, response.Body.String())
		}
		if got := <-requests; got != tc.path {
			t.Fatalf("forwarded path %s, want %s", got, tc.path)
		}
	}
	if got := <-recorded; got != "build-123" {
		t.Fatalf("recorded build %s", got)
	}
}

func TestTemplateBuildStatusFallsBackOnlyForMissingBindings(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	for _, tc := range []struct {
		name         string
		resource     string
		lookupCode   codes.Code
		wantStatus   int
		wantSchedule bool
	}{
		{"finished build", "status", codes.NotFound, http.StatusOK, true},
		{"finished build logs", "logs", codes.NotFound, http.StatusOK, true},
		{"logs scheduler unavailable", "logs", codes.Unavailable, http.StatusServiceUnavailable, false},
		{"scheduler unavailable", "status", codes.Unavailable, http.StatusServiceUnavailable, false},
		{"missing builder", "builder", codes.NotFound, http.StatusNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheduled := false
			sandboxAgnostic := false
			server := newTestServer(t, stubSchedulerClient{
				lookupNodeFunc: func(context.Context, *schedulerv1.LookupNodeRequest, ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
					return nil, status.Error(tc.lookupCode, "lookup failed")
				},
				scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
					scheduled = true
					sandboxAgnostic = req.GetSandboxAgnostic()
					return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "repository-node", Endpoint: upstream.URL}}, nil
				},
			}, time.Second, 1024)
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/templates/template-123/builds/build-123/"+tc.resource, nil)
			authenticatedTestHandler(server).ServeHTTP(response, request)
			if response.Code != tc.wantStatus || scheduled != tc.wantSchedule || (tc.wantSchedule && !sandboxAgnostic) {
				t.Fatalf("status=%d scheduled=%t sandboxAgnostic=%t, want status=%d scheduled=%t", response.Code, scheduled, sandboxAgnostic, tc.wantStatus, tc.wantSchedule)
			}
		})
	}
}

func TestRecordAssignmentFromResponseUsesHeaderWithoutReadingBody(t *testing.T) {
	readInvoked := false
	bodyClosed := false

	recorded := make(chan *schedulerv1.RecordAssignmentRequest, 1)
	server := newTestServer(t, stubSchedulerClient{
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recorded <- req
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 1024)

	resp := &http.Response{
		StatusCode: http.StatusCreated,
		Header:     http.Header{},
		Body:       trackingReadCloser{readInvoked: &readInvoked, bodyClosed: &bodyClosed},
	}
	resp.Header.Set(headerSandboxID, "sbx-from-header")

	node := &schedulerv1.Node{NodeId: "node-1", Endpoint: "http://node"}
	if err := server.recordAssignmentFromResponse(context.Background(), resp, node, http.MethodPost, "/sandboxes/sbx-from-header"); err != nil {
		t.Fatalf("recordAssignmentFromResponse returned error: %v", err)
	}

	if readInvoked {
		t.Fatal("expected response body to remain unread when sandbox id header is present")
	}
	if bodyClosed {
		t.Fatal("expected response body to remain open when sandbox id header is present")
	}

	req := <-recorded
	if req.GetSandboxId() != "sbx-from-header" {
		t.Fatalf("recorded sandbox id = %q, want %q", req.GetSandboxId(), "sbx-from-header")
	}
}

func TestReadBodyWithLimitWithinLimit(t *testing.T) {
	body, truncated, err := readBodyWithLimit(strings.NewReader("hello"), 5)
	if err != nil {
		t.Fatalf("readBodyWithLimit returned error: %v", err)
	}
	if truncated {
		t.Fatal("expected body to fit limit")
	}
	if string(body) != "hello" {
		t.Fatalf("unexpected body: %q", string(body))
	}
}

func TestReadBodyWithLimitDetectsOverflow(t *testing.T) {
	_, truncated, err := readBodyWithLimit(strings.NewReader("hello!"), 5)
	if err != nil {
		t.Fatalf("readBodyWithLimit returned error: %v", err)
	}
	if !truncated {
		t.Fatal("expected overflow to be detected")
	}
}

func TestRecordAssignmentTimeout(t *testing.T) {
	if got := recordAssignmentTimeout(2 * time.Second); got != 2*time.Second {
		t.Fatalf("expected timeout to keep smaller value, got %s", got)
	}
	if got := recordAssignmentTimeout(30 * time.Second); got != maxRecordAssignmentTimeout {
		t.Fatalf("expected timeout to be capped at %s, got %s", maxRecordAssignmentTimeout, got)
	}
	if got := recordAssignmentTimeout(0); got != maxRecordAssignmentTimeout {
		t.Fatalf("expected zero timeout to fall back to %s, got %s", maxRecordAssignmentTimeout, got)
	}
}

func TestFlushInterval(t *testing.T) {
	if got := flushInterval(true); got != -1 {
		t.Fatalf("flushInterval(true) = %s, want -1ns", got)
	}
	if got := flushInterval(false); got != 0 {
		t.Fatalf("flushInterval(false) = %s, want 0s", got)
	}
}

func TestMetricsEndpointReturnsNotFoundWithoutProxyRouting(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	gatewayServer := httptest.NewServer(server.Handler())
	defer gatewayServer.Close()

	resp, err := http.Get(gatewayServer.URL + "/metrics")
	if err != nil {
		t.Fatalf("gateway metrics request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("gateway metrics status = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
}

func TestHealthEndpointReturnsGatewayHealthWithoutProxyHeaders(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	resp, err := http.Get(gatewayServer.URL + "/health")
	if err != nil {
		t.Fatalf("gateway health request failed: %v", err)
	}
	defer resp.Body.Close()

	_, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read gateway health body failed: %v", err)
	}

	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("gateway health status = %d, want %d", resp.StatusCode, http.StatusNoContent)
	}
}

func TestHealthAndMetricsEndpointsWithSandboxHeadersProxyToSandbox(t *testing.T) {
	type upstreamRequestSnapshot struct {
		path         string
		targetPort   string
		forwardedURI string
	}

	requests := make(chan upstreamRequestSnapshot, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequestSnapshot{
			path:         r.URL.Path,
			targetPort:   r.Header.Get(headerTargetPort),
			forwardedURI: r.Header.Get("X-Forwarded-URI"),
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-service" {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	for _, path := range []string{"/health", "/metrics"} {
		t.Run(path, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+path, nil)
			if err != nil {
				t.Fatalf("build proxy request failed: %v", err)
			}
			req.Header.Set(headerSandboxID, "sbx-service")
			req.Header.Set(headerTargetPort, "49983")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("proxy request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("proxy status = %d, want %d", resp.StatusCode, http.StatusNoContent)
			}

			upstreamReq := <-requests
			if upstreamReq.path != "/proxy"+path {
				t.Fatalf("upstream path = %q, want %q", upstreamReq.path, "/proxy"+path)
			}
			if upstreamReq.targetPort != "49983" {
				t.Fatalf("target port header = %q, want %q", upstreamReq.targetPort, "49983")
			}
			if upstreamReq.forwardedURI != path {
				t.Fatalf("X-Forwarded-URI = %q, want %q", upstreamReq.forwardedURI, path)
			}
		})
	}
}

func TestHealthAndMetricsEndpointsWithProxyHeadersMissingSandboxIDReturnBadRequest(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)
	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	for _, path := range []string{"/health", "/metrics"} {
		t.Run(path, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+path, nil)
			if err != nil {
				t.Fatalf("build malformed proxy request failed: %v", err)
			}
			req.Header.Set(headerTargetPort, "49983")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("malformed proxy request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("malformed proxy status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
			}
		})
	}
}

func TestHealthAndMetricsEndpointsWithHostRoutingProxyToSandbox(t *testing.T) {
	type upstreamRequestSnapshot struct {
		path       string
		sandboxID  string
		targetPort string
	}

	requests := make(chan upstreamRequestSnapshot, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequestSnapshot{
			path:       r.URL.Path,
			sandboxID:  r.Header.Get(headerSandboxID),
			targetPort: r.Header.Get(headerTargetPort),
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-service" {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
	}, time.Second, 1024, withSandboxProxyDomains("sandbox-proxy.example.invalid"))
	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	for _, path := range []string{"/health", "/metrics"} {
		t.Run(path, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+path, nil)
			if err != nil {
				t.Fatalf("build host-routed request failed: %v", err)
			}
			req.Host = "40988-sbx-service.sandbox-proxy.example.invalid"

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("host-routed request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusAccepted {
				t.Fatalf("proxy status = %d, want %d", resp.StatusCode, http.StatusAccepted)
			}

			upstreamReq := <-requests
			if upstreamReq.path != path {
				t.Fatalf("upstream path = %q, want %q", upstreamReq.path, path)
			}
			if upstreamReq.sandboxID != "sbx-service" {
				t.Fatalf("sandbox routing header = %q, want %q", upstreamReq.sandboxID, "sbx-service")
			}
			if upstreamReq.targetPort != "40988" {
				t.Fatalf("target port header = %q, want 40988", upstreamReq.targetPort)
			}
		})
	}
}

func TestGatewayProxyPaths(t *testing.T) {
	const sandboxID = "018ff4b7-8c0d-7f7c-9a99-123456789abc"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(headerSandboxID, "application-response")
		w.Header().Set("X-Node-URI", r.RequestURI)
		w.Header().Set("X-Node-Port", r.Header.Get(headerTargetPort))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			t.Errorf("unexpected assignment for data-plane request: %s", req.GetSandboxId())
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != sandboxID {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL},
			}, nil
		},
	}, time.Second, 1024, withSandboxProxyDomains("sandbox.example"))
	handler := server.Handler()

	for _, path := range []string{"/sandboxes/", "/v2/sandboxes/", "/sandboxes/sbx-1/pause/"} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		req.Header.Set(headerAPIKey, testAPIKey)
		req.Header.Set(headerE2BSandboxID, sandboxID)
		req.Header.Set(headerE2BTargetPort, "8080")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent || rec.Header().Get("X-Node-URI") != "/proxy"+path {
			t.Errorf("POST %s: status = %d, node URI = %q", path, rec.Code, rec.Header().Get("X-Node-URI"))
		}
	}

	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/sandboxes/"},
		{http.MethodPost, "/v2/templates/t/builds/b"},
		{http.MethodPut, "/templates/t/builds/b/builder"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Host = "8080-" + sandboxID + ".sandbox.example"
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent || rec.Header().Get("X-Node-URI") != tc.path {
			t.Errorf("%s %s: status = %d, node URI = %q", tc.method, tc.path, rec.Code, rec.Header().Get("X-Node-URI"))
		}
	}

	for _, route := range []routeSource{routeSourceHeader, routeSourceHost} {
		for _, tc := range []struct{ uri, headerURI string }{
			{"/", "/proxy/"},
			{"/files/", "/proxy/files/"},
			{"/sandboxes/", "/proxy/sandboxes/"},
			{"/proxy/sandboxes/", "/proxy/sandboxes/"},
			{"/v0/files/a%2Fb?x=1", "/proxy/v0/files/a%2Fb?x=1"},
			{"/proxy/foo", "/proxy/foo"},
			{"/proxy/proxy/foo", "/proxy/proxy/foo"},
			{"/proxy", "/proxy"},
			{"/proxy/", "/proxy/"},
			{"/proxy/v0/files/a%2Fb?x=1", "/proxy/v0/files/a%2Fb?x=1"},
			{"/proxy%2Ffoo", "/proxy%2Ffoo"},
			{"/proxy//api", "/proxy//api"},
			{"/proxyish", "/proxy/proxyish"},
		} {
			t.Run(string(route)+tc.uri, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, tc.uri, nil)
				want := tc.headerURI
				if route == routeSourceHost {
					want = tc.uri
					req.Host = "8080-" + sandboxID + ".sandbox.example"
				} else {
					req.Header.Set(headerSandboxID, sandboxID)
					req.Header.Set(headerTargetPort, "8080")
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != http.StatusNoContent {
					t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
				}
				if got := rec.Header().Get("X-Node-URI"); got != want {
					t.Errorf("node URI = %q, want %q", got, want)
				}
				if got := rec.Header().Get("X-Node-Port"); got != "8080" {
					t.Errorf("node target port = %q, want 8080", got)
				}
			})
		}
	}
}

func TestHandleProxyHostBasedRoutingForwardsToSandboxProxy(t *testing.T) {
	const sandboxID = "018ff4b7-8c0d-7f7c-9a99-123456789abc"

	type upstreamRequestSnapshot struct {
		path          string
		rawQuery      string
		host          string
		sandboxID     string
		targetPort    string
		forwardedHost string
		forwardedURI  string
	}

	requests := make(chan upstreamRequestSnapshot, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequestSnapshot{
			path:          r.URL.Path,
			rawQuery:      r.URL.RawQuery,
			host:          r.Host,
			sandboxID:     r.Header.Get(headerSandboxID),
			targetPort:    r.Header.Get(headerTargetPort),
			forwardedHost: r.Header.Get("X-Forwarded-Host"),
			forwardedURI:  r.Header.Get("X-Forwarded-URI"),
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != sandboxID {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
	}, time.Second, 1024, withSandboxProxyDomains("sandbox-proxy.example.invalid"))

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/sandboxes/other?x=1", nil)
	if err != nil {
		t.Fatalf("build host-routed request failed: %v", err)
	}
	req.Host = "40988-" + sandboxID + ".sandbox-proxy.example.invalid"
	req.Header.Set(headerSandboxID, "sbx-from-header")
	req.Header.Set(headerTargetPort, "1234")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("host-routed request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200; body = %s", resp.StatusCode, string(body))
	}

	upstreamReq := <-requests
	if upstreamReq.path != "/sandboxes/other" {
		t.Fatalf("upstream path = %q, want %q", upstreamReq.path, "/sandboxes/other")
	}
	if upstreamReq.rawQuery != "x=1" {
		t.Fatalf("raw query = %q, want x=1", upstreamReq.rawQuery)
	}
	if upstreamReq.host != req.Host {
		t.Fatalf("upstream host = %q, want %q", upstreamReq.host, req.Host)
	}
	if upstreamReq.sandboxID != sandboxID {
		t.Fatalf("sandbox routing header = %q, want %q", upstreamReq.sandboxID, sandboxID)
	}
	if upstreamReq.targetPort != "40988" {
		t.Fatalf("target port header = %q, want 40988", upstreamReq.targetPort)
	}
	if upstreamReq.forwardedHost != req.Host {
		t.Fatalf("X-Forwarded-Host = %q, want %q", upstreamReq.forwardedHost, req.Host)
	}
	if upstreamReq.forwardedURI != "/sandboxes/other?x=1" {
		t.Fatalf("X-Forwarded-URI = %q, want %q", upstreamReq.forwardedURI, "/sandboxes/other?x=1")
	}
}

func TestHandleProxyHostBasedRoutingRejectsInvalidHost(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024, withSandboxProxyDomains("sandbox-proxy.example.invalid"))
	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/readyz", nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Host = "40988-sbx_bad.sandbox-proxy.example.invalid"

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body failed: %v", err)
	}
	if got, want := strings.TrimSpace(string(body)), "invalid sandbox data-plane host: sandbox id is invalid"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestHandleProxyHTTPForwardingAndRecordAssignment(t *testing.T) {
	type upstreamRequestSnapshot struct {
		method          string
		path            string
		rawQuery        string
		host            string
		contentType     string
		body            string
		forwardedHost   string
		forwardedProto  string
		forwardedMethod string
		forwardedURI    string
	}

	requests := make(chan upstreamRequestSnapshot, 1)
	recorded := make(chan *schedulerv1.RecordAssignmentRequest, 1)
	schedules := 0

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hasProxyRoutingHeaders(r.Header) {
			t.Error("create request forwarded sandbox routing headers")
		}
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read upstream request body failed: %v", err)
		}
		requests <- upstreamRequestSnapshot{
			method:          r.Method,
			path:            r.URL.Path,
			rawQuery:        r.URL.RawQuery,
			host:            r.Host,
			contentType:     r.Header.Get("Content-Type"),
			body:            string(payload),
			forwardedHost:   r.Header.Get("X-Forwarded-Host"),
			forwardedProto:  r.Header.Get("X-Forwarded-Proto"),
			forwardedMethod: r.Header.Get("X-Forwarded-Method"),
			forwardedURI:    r.Header.Get("X-Forwarded-URI"),
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"sandboxID":"sbx-created"}`))
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			t.Error("snapshot launch must not discover metadata nodes")
			return nil, fmt.Errorf("unexpected ListNodes call")
		},
		scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			schedules++
			if req.GetHint().GetNewSandbox() == nil {
				return nil, fmt.Errorf("unexpected schedule hint: %v", req.GetHint())
			}
			return &schedulerv1.ScheduleResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recorded <- req
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 1024, withDebugMode(true))

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodPost, gatewayServer.URL+"/sandboxes", strings.NewReader(`{"templateID":"base"}`))
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Host = "gateway.test"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerE2BSandboxID, "other")
	req.Header.Set(headerE2BTargetPort, "8080")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body failed: %v", err)
	}

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("unexpected response status: %d", resp.StatusCode)
	}
	if got := resp.Header.Get(headerNodeID); got != "node-1" {
		t.Fatalf("response %s = %q, want %q", headerNodeID, got, "node-1")
	}
	if string(body) != `{"sandboxID":"sbx-created"}` {
		t.Fatalf("unexpected response body %q", string(body))
	}

	upstreamReq := <-requests
	if upstreamReq.method != http.MethodPost {
		t.Fatalf("upstream method = %q, want %q", upstreamReq.method, http.MethodPost)
	}
	if upstreamReq.path != "/sandboxes" {
		t.Fatalf("upstream path = %q, want %q", upstreamReq.path, "/sandboxes")
	}
	if upstreamReq.rawQuery != "" {
		t.Fatalf("upstream raw query = %q, want empty", upstreamReq.rawQuery)
	}
	if upstreamReq.host != "gateway.test" {
		t.Fatalf("upstream host = %q, want %q", upstreamReq.host, "gateway.test")
	}
	if upstreamReq.contentType != "application/json" {
		t.Fatalf("upstream content type = %q, want %q", upstreamReq.contentType, "application/json")
	}
	if upstreamReq.body != `{"templateID":"base"}` {
		t.Fatalf("upstream body = %q, want %q", upstreamReq.body, `{"templateID":"base"}`)
	}
	if upstreamReq.forwardedHost != "gateway.test" {
		t.Fatalf("X-Forwarded-Host = %q, want %q", upstreamReq.forwardedHost, "gateway.test")
	}
	if upstreamReq.forwardedProto != "http" {
		t.Fatalf("X-Forwarded-Proto = %q, want %q", upstreamReq.forwardedProto, "http")
	}
	if upstreamReq.forwardedMethod != http.MethodPost {
		t.Fatalf("X-Forwarded-Method = %q, want %q", upstreamReq.forwardedMethod, http.MethodPost)
	}
	if upstreamReq.forwardedURI != "/sandboxes" {
		t.Fatalf("X-Forwarded-URI = %q, want %q", upstreamReq.forwardedURI, "/sandboxes")
	}

	recordReq := <-recorded
	if schedules != 1 {
		t.Fatalf("Schedule calls = %d, want 1", schedules)
	}
	if recordReq.GetSandboxId() != "sbx-created" {
		t.Fatalf("recorded sandbox id = %q, want %q", recordReq.GetSandboxId(), "sbx-created")
	}
	if recordReq.GetNode().GetNodeId() != "node-1" {
		t.Fatalf("recorded node id = %q, want %q", recordReq.GetNode().GetNodeId(), "node-1")
	}
	if recordReq.GetNode().GetEndpoint() != upstream.URL {
		t.Fatalf("recorded node endpoint = %q, want %q", recordReq.GetNode().GetEndpoint(), upstream.URL)
	}
}

func TestHandleProxyColdSandboxCreateRecordsAssignment(t *testing.T) {
	type upstreamRequestSnapshot struct {
		method string
		path   string
		body   string
	}

	requests := make(chan upstreamRequestSnapshot, 1)
	recorded := make(chan *schedulerv1.RecordAssignmentRequest, 1)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read upstream request body failed: %v", err)
		}
		requests <- upstreamRequestSnapshot{
			method: r.Method,
			path:   r.URL.Path,
			body:   string(payload),
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"sandboxID":"sbx-cold"}`))
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			cold := req.GetHint().GetNewColdSandbox()
			if cold == nil {
				return nil, fmt.Errorf("unexpected schedule hint: %v", req.GetHint())
			}
			if len(cold.GetImages()) != 1 || cold.GetImages()[0] != "ubuntu:24.04" {
				return nil, fmt.Errorf("unexpected cold sandbox images: %v", cold.GetImages())
			}
			return &schedulerv1.ScheduleResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recorded <- req
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 1024, withDebugMode(true))

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	req, err := http.NewRequest(http.MethodPost, gatewayServer.URL+"/sandboxes-cold", strings.NewReader(`{"image":"ubuntu:24.04"}`))
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("unexpected response status: %d", resp.StatusCode)
	}

	upstreamReq := <-requests
	if upstreamReq.method != http.MethodPost {
		t.Fatalf("upstream method = %q, want %q", upstreamReq.method, http.MethodPost)
	}
	if upstreamReq.path != "/sandboxes-cold" {
		t.Fatalf("upstream path = %q, want %q", upstreamReq.path, "/sandboxes-cold")
	}
	if upstreamReq.body != `{"image":"ubuntu:24.04"}` {
		t.Fatalf("upstream body = %q", upstreamReq.body)
	}

	recordReq := <-recorded
	if recordReq.GetSandboxId() != "sbx-cold" {
		t.Fatalf("recorded sandbox id = %q, want %q", recordReq.GetSandboxId(), "sbx-cold")
	}
	if recordReq.GetNode().GetNodeId() != "node-1" {
		t.Fatalf("recorded node id = %q, want %q", recordReq.GetNode().GetNodeId(), "node-1")
	}
}

func TestHandleProxyWebSocketForwarding(t *testing.T) {
	type upstreamRequestSnapshot struct {
		path            string
		rawQuery        string
		host            string
		sandboxID       string
		upgrade         string
		connection      string
		forwardedHost   string
		forwardedProto  string
		forwardedMethod string
		forwardedURI    string
	}

	const websocketKey = "dGhlIHNhbXBsZSBub25jZQ=="

	requests := make(chan upstreamRequestSnapshot, 1)
	upstreamDone := make(chan error, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequestSnapshot{
			path:            r.URL.Path,
			rawQuery:        r.URL.RawQuery,
			host:            r.Host,
			sandboxID:       r.Header.Get(headerSandboxID),
			upgrade:         r.Header.Get("Upgrade"),
			connection:      r.Header.Get("Connection"),
			forwardedHost:   r.Header.Get("X-Forwarded-Host"),
			forwardedProto:  r.Header.Get("X-Forwarded-Proto"),
			forwardedMethod: r.Header.Get("X-Forwarded-Method"),
			forwardedURI:    r.Header.Get("X-Forwarded-URI"),
		}

		if !isWebSocketRequest(r) {
			upstreamDone <- fmt.Errorf("expected websocket upgrade request")
			http.Error(w, "expected websocket", http.StatusBadRequest)
			return
		}

		hj, ok := w.(http.Hijacker)
		if !ok {
			upstreamDone <- fmt.Errorf("response writer does not support hijacking")
			http.Error(w, "hijacking unsupported", http.StatusInternalServerError)
			return
		}

		conn, bufrw, err := hj.Hijack()
		if err != nil {
			upstreamDone <- err
			return
		}
		defer conn.Close()

		if _, err := fmt.Fprintf(bufrw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n", websocketAccept(websocketKey)); err != nil {
			upstreamDone <- err
			return
		}
		if err := bufrw.Flush(); err != nil {
			upstreamDone <- err
			return
		}

		payload := make([]byte, 4)
		if _, err := io.ReadFull(conn, payload); err != nil {
			upstreamDone <- err
			return
		}
		if string(payload) != "ping" {
			upstreamDone <- fmt.Errorf("unexpected websocket payload %q", string(payload))
			return
		}
		if _, err := conn.Write([]byte("pong")); err != nil {
			upstreamDone <- err
			return
		}

		upstreamDone <- nil
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-1" {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	gatewayURL, err := url.Parse(gatewayServer.URL)
	if err != nil {
		t.Fatalf("parse gateway url failed: %v", err)
	}

	conn, err := net.Dial("tcp", gatewayURL.Host)
	if err != nil {
		t.Fatalf("dial gateway failed: %v", err)
	}
	defer conn.Close()

	if _, err := fmt.Fprintf(conn, "GET /socket?token=abc HTTP/1.1\r\nHost: gateway.test\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n%s: sbx-1\r\n%s: 8080\r\n\r\n", websocketKey, headerSandboxID, headerTargetPort); err != nil {
		t.Fatalf("write websocket handshake failed: %v", err)
	}

	handshakeReq, err := http.NewRequest(http.MethodGet, gatewayServer.URL+"/socket?token=abc", nil)
	if err != nil {
		t.Fatalf("build handshake request failed: %v", err)
	}
	respReader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(respReader, handshakeReq)
	if err != nil {
		t.Fatalf("read websocket handshake failed: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("unexpected handshake status: %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != websocketAccept(websocketKey) {
		t.Fatalf("unexpected websocket accept header: %q", got)
	}

	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write websocket payload failed: %v", err)
	}
	reply := make([]byte, 4)
	if _, err := io.ReadFull(respReader, reply); err != nil {
		t.Fatalf("read websocket payload failed: %v", err)
	}
	if string(reply) != "pong" {
		t.Fatalf("unexpected websocket reply %q", string(reply))
	}

	req := <-requests
	if req.path != "/proxy/socket" {
		t.Fatalf("upstream path = %q, want %q", req.path, "/proxy/socket")
	}
	if req.rawQuery != "token=abc" {
		t.Fatalf("upstream raw query = %q, want %q", req.rawQuery, "token=abc")
	}
	if req.host != "gateway.test" {
		t.Fatalf("upstream host = %q, want %q", req.host, "gateway.test")
	}
	if req.sandboxID != "sbx-1" {
		t.Fatalf("sandbox routing header = %q, want %q", req.sandboxID, "sbx-1")
	}
	if !strings.EqualFold(req.upgrade, "websocket") {
		t.Fatalf("upgrade header = %q, want websocket", req.upgrade)
	}
	if !strings.Contains(strings.ToLower(req.connection), "upgrade") {
		t.Fatalf("connection header = %q, want token upgrade", req.connection)
	}
	if req.forwardedHost != "gateway.test" {
		t.Fatalf("X-Forwarded-Host = %q, want %q", req.forwardedHost, "gateway.test")
	}
	if req.forwardedProto != "http" {
		t.Fatalf("X-Forwarded-Proto = %q, want %q", req.forwardedProto, "http")
	}
	if req.forwardedMethod != http.MethodGet {
		t.Fatalf("X-Forwarded-Method = %q, want %q", req.forwardedMethod, http.MethodGet)
	}
	if req.forwardedURI != "/socket?token=abc" {
		t.Fatalf("X-Forwarded-URI = %q, want %q", req.forwardedURI, "/socket?token=abc")
	}

	if err := <-upstreamDone; err != nil {
		t.Fatal(err)
	}
}

func TestHandleProxyPreservesEncodedPathSegments(t *testing.T) {
	type upstreamRequestSnapshot struct {
		rawURI      string
		rawQuery    string
		escapedPath string
	}

	requests := make(chan upstreamRequestSnapshot, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- upstreamRequestSnapshot{
			rawURI:      r.RequestURI,
			rawQuery:    r.URL.RawQuery,
			escapedPath: r.URL.EscapedPath(),
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-enc" {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{
					NodeId:   "node-1",
					Endpoint: upstream.URL,
				},
			}, nil
		},
	}, time.Second, 1024)

	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	defer gatewayServer.Close()

	tests := []struct {
		name            string
		rawRequestURI   string
		wantEscapedPath string
		wantRawQuery    string
	}{
		{
			name:            "encoded slash in path segment",
			rawRequestURI:   "/v0/files/%2F?list=true",
			wantEscapedPath: "/proxy/v0/files/%2F",
			wantRawQuery:    "list=true",
		},
		{
			name:            "double encoded percent",
			rawRequestURI:   "/v0/files/%252Fhome%252Fuser?list=true",
			wantEscapedPath: "/proxy/v0/files/%252Fhome%252Fuser",
			wantRawQuery:    "list=true",
		},
		{
			name:            "encoded space in path",
			rawRequestURI:   "/v0/files/my%20file.txt",
			wantEscapedPath: "/proxy/v0/files/my%20file.txt",
			wantRawQuery:    "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Use raw TCP to ensure the encoded path is sent exactly as-is,
			// since http.NewRequest decodes %2F into / in URL.Path.
			gatewayURL, err := url.Parse(gatewayServer.URL)
			if err != nil {
				t.Fatalf("parse gateway url: %v", err)
			}

			conn, err := net.Dial("tcp", gatewayURL.Host)
			if err != nil {
				t.Fatalf("dial gateway: %v", err)
			}
			defer conn.Close()

			rawHTTP := fmt.Sprintf(
				"GET %s HTTP/1.1\r\nHost: gateway.test\r\n%s: sbx-enc\r\n%s: 8080\r\nConnection: close\r\n\r\n",
				tc.rawRequestURI,
				headerSandboxID,
				headerTargetPort,
			)
			if _, err := conn.Write([]byte(rawHTTP)); err != nil {
				t.Fatalf("write request: %v", err)
			}

			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatalf("read response: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("status = %d, want 200; body = %s", resp.StatusCode, string(body))
			}

			upstreamReq := <-requests
			if upstreamReq.escapedPath != tc.wantEscapedPath {
				t.Fatalf("upstream escaped path = %q, want %q", upstreamReq.escapedPath, tc.wantEscapedPath)
			}
			if upstreamReq.rawQuery != tc.wantRawQuery {
				t.Fatalf("upstream raw query = %q, want %q", upstreamReq.rawQuery, tc.wantRawQuery)
			}
		})
	}
}

func websocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func TestProxyRequestContextDeadlineReturnsGatewayTimeout(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{}, time.Second, 1024)

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	proxyReq := httptest.NewRequest(http.MethodGet, "/sandboxes/sbx-timeout", nil).WithContext(ctx)
	recorder := httptest.NewRecorder()

	server.proxyRequest(
		recorder,
		proxyReq,
		context.Background(),
		"http://127.0.0.1:1/sandboxes/sbx-timeout",
		&schedulerv1.Node{NodeId: "node-1", Endpoint: "http://127.0.0.1:1"},
		proxyRequestOptions{},
	)

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusGatewayTimeout)
	}
}

func TestGatewayClassifiesClientCanceledProxyErrors(t *testing.T) {
	streamInputReq := httptest.NewRequest(http.MethodPost, "/process.Process/StreamInput", nil)
	if !isStreamInputProxyRequest(streamInputReq) {
		t.Fatalf("POST StreamInput should be classified as stream input")
	}

	otherReq := httptest.NewRequest(http.MethodPost, "/process.Process/Connect", nil)
	if isStreamInputProxyRequest(otherReq) {
		t.Fatalf("POST Connect should not be classified as stream input")
	}

	getReq := httptest.NewRequest(http.MethodGet, "/process.Process/StreamInput", nil)
	if isStreamInputProxyRequest(getReq) {
		t.Fatalf("GET StreamInput should not be classified as stream input")
	}
}

func TestV2TemplateBuildBindsFromPathWithoutResponseHeader(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer upstream.Close()
	recorded := make(chan *schedulerv1.RecordAssignmentRequest, 1)
	server := newTestServer(t, stubSchedulerClient{
		scheduleFunc: func(context.Context, *schedulerv1.ScheduleRequest, ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			return &schedulerv1.ScheduleResponse{Node: &schedulerv1.Node{NodeId: "builder", Endpoint: upstream.URL}}, nil
		},
		recordAssignmentFunc: func(_ context.Context, req *schedulerv1.RecordAssignmentRequest, _ ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recorded <- req
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 1024)
	response := httptest.NewRecorder()
	authenticatedTestHandler(server).ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v2/templates/build-123/builds/build-123", strings.NewReader(`{}`)))
	if response.Code != http.StatusAccepted {
		t.Fatalf("got %d: %s", response.Code, response.Body.String())
	}
	if response.Header().Get("x-agentenv-build-id") != "" {
		t.Fatal("unexpected build routing header")
	}
	if got := (<-recorded).GetSandboxId(); got != "build-123" {
		t.Fatalf("recorded build %q, want build-123", got)
	}
}

func TestNewServerModeValidation(t *testing.T) {
	defaultSrv, err := NewServer(zap.NewNop(), stubSchedulerClient{}, ServerOptions{
		APIKey:         testAPIKey,
		RequestTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer() default mode error = %v", err)
	}
	if defaultSrv.Mode() != config.GatewayModeAll {
		t.Fatalf("default Mode() = %q, want %q", defaultSrv.Mode(), config.GatewayModeAll)
	}

	if _, err := NewServer(zap.NewNop(), stubSchedulerClient{}, ServerOptions{
		Mode:           "invalid",
		APIKey:         testAPIKey,
		RequestTimeout: time.Second,
	}); err == nil {
		t.Fatal("expected unsupported gateway mode to fail")
	}

	for _, mode := range []string{config.GatewayModeAll, config.GatewayModeControlPlane} {
		if _, err := NewServer(zap.NewNop(), stubSchedulerClient{}, ServerOptions{
			Mode:           mode,
			RequestTimeout: time.Second,
		}); err == nil {
			t.Fatalf("expected mode %q without API key to fail", mode)
		}
		if _, err := NewServer(zap.NewNop(), nil, ServerOptions{
			Mode:                     mode,
			APIKey:                   testAPIKey,
			RequestTimeout:           time.Second,
			QueryOnlySchedulerClient: stubSchedulerClient{},
		}); err == nil {
			t.Fatalf("expected mode %q without primary schedulerClient to fail", mode)
		}
	}

	if _, err := NewServer(zap.NewNop(), nil, ServerOptions{
		Mode:           config.GatewayModeDataPlane,
		RequestTimeout: time.Second,
	}); err == nil {
		t.Fatal("expected data_plane mode without any scheduler client to fail")
	}

	dpSrv, err := NewServer(zap.NewNop(), nil, ServerOptions{
		Mode:                     config.GatewayModeDataPlane,
		RequestTimeout:           time.Second,
		QueryOnlySchedulerClient: stubSchedulerClient{},
	})
	if err != nil {
		t.Fatalf("NewServer() data_plane with query-only scheduler failed: %v", err)
	}
	if dpSrv.Mode() != config.GatewayModeDataPlane {
		t.Fatalf("Mode() = %q, want %q", dpSrv.Mode(), config.GatewayModeDataPlane)
	}
}

func TestGatewayControlPlaneOnlyMode(t *testing.T) {
	type observedUpstream struct {
		method     string
		path       string
		sandboxHdr string
		portHdr    string
	}
	upstreamSeen := make(chan observedUpstream, 8)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamSeen <- observedUpstream{
			method:     r.Method,
			path:       r.URL.Path,
			sandboxHdr: r.Header.Get(headerSandboxID),
			portHdr:    r.Header.Get(headerTargetPort),
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/sandboxes":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"sandboxID":"sbx-created"}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer upstream.Close()

	var scheduleCalls, lookupCalls, recordCalls, agnosticCalls int
	server := newTestServer(t, stubSchedulerClient{
		listObservedFunc: func(context.Context, *schedulerv1.ListObservedNodesRequest, ...grpc.CallOption) (*schedulerv1.ListObservedNodesResponse, error) {
			return &schedulerv1.ListObservedNodesResponse{}, nil
		},
		scheduleFunc: func(_ context.Context, req *schedulerv1.ScheduleRequest, _ ...grpc.CallOption) (*schedulerv1.ScheduleResponse, error) {
			scheduleCalls++
			if req.GetSandboxAgnostic() {
				agnosticCalls++
			}
			return &schedulerv1.ScheduleResponse{
				Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL},
			}, nil
		},
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			lookupCalls++
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{NodeId: "node-owner-" + req.GetSandboxId(), Endpoint: upstream.URL},
			}, nil
		},
		recordAssignmentFunc: func(context.Context, *schedulerv1.RecordAssignmentRequest, ...grpc.CallOption) (*schedulerv1.RecordAssignmentResponse, error) {
			recordCalls++
			return &schedulerv1.RecordAssignmentResponse{}, nil
		},
	}, time.Second, 4<<20, func(options *ServerOptions) {
		options.Mode = config.GatewayModeControlPlane
		options.SandboxProxyDomains = []string{"sandbox.example"}
	})
	handler := server.Handler()

	// Local endpoints remain local on the control-plane listener.
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/health", http.StatusNoContent},
		{"/metrics", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != tc.want {
			t.Fatalf("GET %s status = %d, want %d", tc.path, rec.Code, tc.want)
		}
	}

	// Control-plane auth is enforced.
	unauthRec := httptest.NewRecorder()
	handler.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/nodes", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /nodes = %d, want 401", unauthRec.Code)
	}

	// Authenticated control-plane routes work and strip stray proxy routing headers.
	createReq := httptest.NewRequest(http.MethodPost, "/sandboxes", strings.NewReader(`{"templateID":"base"}`))
	createReq.Header.Set(headerAPIKey, testAPIKey)
	createReq.Header.Set(headerSandboxID, "stray-sbx")
	createReq.Header.Set(headerTargetPort, "8080")
	createRec := httptest.NewRecorder()
	handler.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusCreated || scheduleCalls != 1 || recordCalls != 1 {
		t.Fatalf("POST /sandboxes status=%d schedule=%d record=%d", createRec.Code, scheduleCalls, recordCalls)
	}
	seenCreate := <-upstreamSeen
	if seenCreate.path != "/sandboxes" || seenCreate.sandboxHdr != "" || seenCreate.portHdr != "" {
		t.Fatalf("POST /sandboxes forwarded unexpected request: %+v", seenCreate)
	}

	pauseReq := httptest.NewRequest(http.MethodPost, "/sandboxes/sbx-1/pause", nil)
	pauseReq.Header.Set(headerAPIKey, testAPIKey)
	pauseReq.Header.Set(headerSandboxID, "stray-sbx")
	pauseReq.Header.Set(headerTargetPort, "8080")
	pauseRec := httptest.NewRecorder()
	handler.ServeHTTP(pauseRec, pauseReq)
	if pauseRec.Code != http.StatusOK || lookupCalls != 1 {
		t.Fatalf("POST /sandboxes/sbx-1/pause status=%d lookup=%d", pauseRec.Code, lookupCalls)
	}
	seenPause := <-upstreamSeen
	if seenPause.path != "/sandboxes/sbx-1/pause" || seenPause.sandboxHdr != "" || seenPause.portHdr != "" {
		t.Fatalf("POST /sandboxes/sbx-1/pause forwarded unexpected request: %+v", seenPause)
	}

	volReq := httptest.NewRequest(http.MethodGet, "/volumes", nil)
	volReq.Header.Set(headerAPIKey, testAPIKey)
	volRec := httptest.NewRecorder()
	handler.ServeHTTP(volRec, volReq)
	if volRec.Code != http.StatusOK || agnosticCalls != 1 {
		t.Fatalf("GET /volumes status=%d agnostic=%d", volRec.Code, agnosticCalls)
	}
	<-upstreamSeen

	// Malformed sandbox host still returns 400.
	badHostReq := httptest.NewRequest(http.MethodGet, "/files", nil)
	badHostReq.Host = "badport-sbx1.sandbox.example"
	badHostRec := httptest.NewRecorder()
	handler.ServeHTTP(badHostRec, badHostReq)
	if badHostRec.Code != http.StatusBadRequest {
		t.Fatalf("malformed sandbox host status = %d, want 400", badHostRec.Code)
	}

	// All data-plane entry points (host-based, /proxy, and header-routed unmatched paths/CONNECT)
	// are rejected with 404 without touching LookupNode or Schedule.
	prevSchedule, prevLookup := scheduleCalls, lookupCalls
	rejectedCases := []struct {
		name string
		req  func() *http.Request
	}{
		{
			name: "host-routed app path",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/files", nil)
				r.Host = "8080-sbx1.sandbox.example"
				return r
			},
		},
		{
			name: "host-routed overlapping control-plane path",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "/sandboxes", strings.NewReader(`{}`))
				r.Host = "8080-sbx1.sandbox.example"
				return r
			},
		},
		{
			name: "host-routed health path",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/health", nil)
				r.Host = "8080-sbx1.sandbox.example"
				return r
			},
		},
		{
			name: "host-routed CONNECT",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodConnect, "8080-sbx1.sandbox.example:443", nil)
				r.Host = "8080-sbx1.sandbox.example:443"
				return r
			},
		},
		{
			name: "unrouted CONNECT",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodConnect, "api.example:443", nil)
				r.Host = "api.example:443"
				return r
			},
		},
		{
			name: "explicit /proxy prefix",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/proxy/files", nil)
				r.Header.Set(headerSandboxID, "sbx1")
				r.Header.Set(headerTargetPort, "8080")
				return r
			},
		},
		{
			name: "explicit /proxy without headers",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/proxy", nil)
			},
		},
		{
			name: "header-routed unmatched path",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/files", nil)
				r.Header.Set(headerSandboxID, "sbx1")
				r.Header.Set(headerTargetPort, "8080")
				return r
			},
		},
		{
			name: "header-routed health path",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/health", nil)
				r.Header.Set(headerSandboxID, "sbx1")
				r.Header.Set(headerTargetPort, "8080")
				return r
			},
		},
		{
			name: "header-routed CONNECT",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodConnect, "api.example:443", nil)
				r.Host = "api.example:443"
				r.Header.Set(headerSandboxID, "sbx1")
				r.Header.Set(headerTargetPort, "8080")
				return r
			},
		},
	}

	for _, tc := range rejectedCases {
		for _, withKey := range []bool{false, true} {
			req := tc.req()
			if withKey {
				req.Header.Set(headerAPIKey, testAPIKey)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("%s (withKey=%v): status = %d, want 404", tc.name, withKey, rec.Code)
			}
		}
	}
	if scheduleCalls != prevSchedule || lookupCalls != prevLookup || len(upstreamSeen) != 0 {
		t.Fatalf("data-plane requests in control_plane mode invoked scheduler or upstream: schedule=%d/%d lookup=%d/%d upstream=%d",
			scheduleCalls, prevSchedule, lookupCalls, prevLookup, len(upstreamSeen))
	}
}

func TestGatewayDataPlaneOnlyMode(t *testing.T) {
	type observedUpstream struct {
		method     string
		uri        string
		host       string
		sandboxHdr string
		portHdr    string
	}
	upstreamSeen := make(chan observedUpstream, 16)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect {
			conn, brw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_, _ = fmt.Fprint(brw, "HTTP/1.1 200 Connection Established\r\n\r\n")
			_ = brw.Flush()
			buf := make([]byte, 4)
			if _, err := io.ReadFull(brw, buf); err == nil {
				_, _ = brw.Write([]byte("pong:" + string(buf)))
				_ = brw.Flush()
			}
			return
		}
		if isWebSocketRequest(r) {
			conn, brw, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_, _ = fmt.Fprintf(brw,
				"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\n\r\n",
				websocketAccept(r.Header.Get("Sec-WebSocket-Key")),
			)
			_ = brw.Flush()
			_, _ = brw.Write([]byte("ws-ok"))
			_ = brw.Flush()
			return
		}
		upstreamSeen <- observedUpstream{
			method:     r.Method,
			uri:        r.URL.RequestURI(),
			host:       r.Host,
			sandboxHdr: r.Header.Get(headerSandboxID),
			portHdr:    r.Header.Get(headerTargetPort),
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("dp-ok"))
	}))
	defer upstream.Close()

	lookupCalls := 0
	queryOnlyScheduler := stubSchedulerClient{
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			lookupCalls++
			return &schedulerv1.LookupNodeResponse{
				Node: &schedulerv1.Node{NodeId: "node-" + req.GetSandboxId(), Endpoint: upstream.URL},
			}, nil
		},
	}

	server, err := NewServer(zap.NewNop(), nil, ServerOptions{
		Mode:                     config.GatewayModeDataPlane,
		RequestTimeout:           2 * time.Second,
		MaxResponseSize:          1024,
		SandboxProxyDomains:      []string{"sandbox.example"},
		QueryOnlySchedulerClient: queryOnlyScheduler,
	})
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	gwServer := httptest.NewServer(server.Handler())
	defer gwServer.Close()

	// Local endpoints work without API key or primary scheduler.
	resp, err := http.Get(gwServer.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("GET /health status = %d, want 204", resp.StatusCode)
	}
	resp, err = http.Get(gwServer.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /metrics status = %d, want 404", resp.StatusCode)
	}

	// Host-routed HTTP request (including /health on a sandbox host) forwards raw path to sandbox.
	for _, path := range []string{"/app/items?limit=1", "/health"} {
		req, _ := http.NewRequest(http.MethodGet, gwServer.URL+path, nil)
		req.Host = "8080-sbx1.sandbox.example"
		res, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			t.Fatal(doErr)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("host-routed %s status = %d, want 200", path, res.StatusCode)
		}
		seen := <-upstreamSeen
		if seen.uri != path || seen.sandboxHdr != "sbx1" || seen.portHdr != "8080" {
			t.Fatalf("host-routed %s upstream = %+v", path, seen)
		}
	}

	// Header-routed HTTP requests — including paths that overlap control-plane endpoints —
	// are rewritten under /proxy/... so they can only reach guest ports, never node control-plane handlers.
	for _, tc := range []struct {
		method  string
		path    string
		wantURI string
	}{
		{http.MethodGet, "/files/readme.txt", "/proxy/files/readme.txt"},
		{http.MethodGet, "/proxy/files/readme.txt", "/proxy/files/readme.txt"},
		{http.MethodPost, "/sandboxes", "/proxy/sandboxes"},
		{http.MethodDelete, "/sandboxes/sbx1", "/proxy/sandboxes/sbx1"},
	} {
		req, _ := http.NewRequest(tc.method, gwServer.URL+tc.path, nil)
		req.Header.Set(headerSandboxID, "sbx1")
		req.Header.Set(headerTargetPort, "49983")
		res, doErr := http.DefaultClient.Do(req)
		if doErr != nil {
			t.Fatal(doErr)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("header-routed %s %s status = %d, want 200", tc.method, tc.path, res.StatusCode)
		}
		seen := <-upstreamSeen
		if seen.uri != tc.wantURI || seen.sandboxHdr != "sbx1" || seen.portHdr != "49983" {
			t.Fatalf("header-routed %s %s upstream = %+v, want URI %q", tc.method, tc.path, seen, tc.wantURI)
		}
	}

	// Incomplete proxy routing headers still return 400.
	incompleteReq, _ := http.NewRequest(http.MethodGet, gwServer.URL+"/files", nil)
	incompleteReq.Header.Set(headerSandboxID, "sbx1")
	incompleteRes, err := http.DefaultClient.Do(incompleteReq)
	if err != nil {
		t.Fatal(err)
	}
	incompleteRes.Body.Close()
	if incompleteRes.StatusCode != http.StatusBadRequest {
		t.Fatalf("incomplete header route status = %d, want 400", incompleteRes.StatusCode)
	}

	// WebSocket and HTTP CONNECT work in data_plane mode.
	gwAddr := strings.TrimPrefix(gwServer.URL, "http://")
	wsConn, err := net.DialTimeout("tcp", gwAddr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer wsConn.Close()
	_ = wsConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprint(wsConn, "GET /ws HTTP/1.1\r\nHost: 8080-sbx1.sandbox.example\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
	wsReader := bufio.NewReader(wsConn)
	wsResp, err := http.ReadResponse(wsReader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if wsResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("WebSocket status = %d, want 101", wsResp.StatusCode)
	}
	wsPayload := make([]byte, 5)
	if _, err := io.ReadFull(wsReader, wsPayload); err != nil || string(wsPayload) != "ws-ok" {
		t.Fatalf("WebSocket payload = %q, err = %v", string(wsPayload), err)
	}

	connectConn, err := net.DialTimeout("tcp", gwAddr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer connectConn.Close()
	_ = connectConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprint(connectConn, "CONNECT 8080-sbx1.sandbox.example:443 HTTP/1.1\r\nHost: 8080-sbx1.sandbox.example:443\r\n\r\n")
	connectReader := bufio.NewReader(connectConn)
	connectResp, err := http.ReadResponse(connectReader, nil)
	if err != nil {
		t.Fatal(err)
	}
	if connectResp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status = %d, want 200", connectResp.StatusCode)
	}
	_, _ = connectConn.Write([]byte("ping"))
	tunnelReply := make([]byte, 9)
	if _, err := io.ReadFull(connectReader, tunnelReply); err != nil || string(tunnelReply) != "pong:ping" {
		t.Fatalf("CONNECT reply = %q, err = %v", string(tunnelReply), err)
	}

	// All unrouted / control-plane requests return 404 Not Found even when X-API-Key is provided.
	prevLookups := lookupCalls
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/nodes"},
		{http.MethodGet, "/nodes/node-a"},
		{http.MethodGet, "/sandboxes"},
		{http.MethodGet, "/v2/sandboxes"},
		{http.MethodPost, "/sandboxes"},
		{http.MethodDelete, "/sandboxes/sbx1"},
		{http.MethodPost, "/sandboxes/sbx1/pause"},
		{http.MethodGet, "/snapshots"},
		{http.MethodDelete, "/snapshots/snap-1"},
		{http.MethodGet, "/volumes"},
		{http.MethodPost, "/api-keys"},
		{http.MethodGet, "/unmatched"},
	} {
		for _, withKey := range []bool{false, true} {
			req, _ := http.NewRequest(tc.method, gwServer.URL+tc.path, nil)
			if withKey {
				req.Header.Set(headerAPIKey, testAPIKey)
			}
			res, doErr := http.DefaultClient.Do(req)
			if doErr != nil {
				t.Fatal(doErr)
			}
			res.Body.Close()
			if res.StatusCode != http.StatusNotFound {
				t.Fatalf("data_plane %s %s (withKey=%v) = %d, want 404", tc.method, tc.path, withKey, res.StatusCode)
			}
		}
	}

	unroutedConnect, err := net.DialTimeout("tcp", gwAddr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer unroutedConnect.Close()
	_ = unroutedConnect.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = fmt.Fprint(unroutedConnect, "CONNECT api.example:443 HTTP/1.1\r\nHost: api.example:443\r\nX-API-Key: "+testAPIKey+"\r\n\r\n")
	unroutedResp, err := http.ReadResponse(bufio.NewReader(unroutedConnect), nil)
	if err != nil {
		t.Fatal(err)
	}
	unroutedResp.Body.Close()
	if unroutedResp.StatusCode != http.StatusNotFound {
		t.Fatalf("unrouted CONNECT status = %d, want 404", unroutedResp.StatusCode)
	}
	if lookupCalls != prevLookups || len(upstreamSeen) != 0 {
		t.Fatalf("unrouted requests in data_plane mode invoked LookupNode (%d vs %d) or upstream (%d)",
			lookupCalls, prevLookups, len(upstreamSeen))
	}
}
