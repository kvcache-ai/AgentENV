package gateway

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
)

func TestDashboardProxyUsesStableNodeWithoutAPIKey(t *testing.T) {
	type observedRequest struct {
		method string
		path   string
		query  string
		host   string
		body   string
	}
	requests := make(chan observedRequest, 4)
	newNode := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			requests <- observedRequest{
				method: r.Method,
				path:   r.URL.Path,
				query:  r.URL.RawQuery,
				host:   r.Host,
				body:   string(body),
			}
			_, _ = fmt.Fprintf(w, "%s:%s", name, r.URL.Path)
		}))
	}
	nodeA := newNode("node-a")
	defer nodeA.Close()
	nodeB := newNode("node-b")
	defer nodeB.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{
				{NodeId: "node-b", Endpoint: nodeB.URL},
				{NodeId: "node-a", Endpoint: nodeA.URL},
			}}, nil
		},
	}, time.Second, 1024)
	handler := server.Handler()

	for _, tc := range []struct {
		method string
		path   string
		body   string
		host   string
		want   string
	}{
		{http.MethodGet, "/dashboard", "", "gateway.test", "node-a:/dashboard"},
		{http.MethodGet, "/dashboard/", "", "gateway.test", "node-a:/dashboard/"},
		{http.MethodGet, "/dashboard/assets/app.js", "", "gateway.test", "node-a:/dashboard/assets/app.js"},
		{http.MethodPost, "/dashboard/rpc", "hello", "gateway.test", "node-a:/dashboard/rpc"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Host = tc.host
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code != http.StatusOK {
			t.Fatalf("%s %s status = %d, want 200; body=%q", tc.method, tc.path, recorder.Code, recorder.Body.String())
		}
		if got := recorder.Body.String(); got != tc.want {
			t.Fatalf("%s %s body = %q, want %q", tc.method, tc.path, got, tc.want)
		}
		observed := <-requests
		if observed.path != tc.path {
			t.Fatalf("%s %s upstream path = %q", tc.method, tc.path, observed.path)
		}
		if observed.host != tc.host {
			t.Fatalf("%s %s upstream host = %q, want %q", tc.method, tc.path, observed.host, tc.host)
		}
		if observed.body != tc.body {
			t.Fatalf("%s %s upstream body = %q, want %q", tc.method, tc.path, observed.body, tc.body)
		}
	}
}

func TestDashboardLogNode(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) != `"ServiceLogs"` || r.Header.Get("X-API-Key") != "fixture" {
			t.Error("log RPC or authentication not forwarded")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer node.Close()
	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(context.Context, *schedulerv1.ListNodesRequest, ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{
				{NodeId: "a", Endpoint: "http://unused.invalid"},
				{NodeId: "b", Endpoint: node.URL},
			}}, nil
		},
	}, time.Second, 1024)
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"rpc?log_node=b", `"ServiceLogs"`, http.StatusOK},
		{"rpc?log_node=absent", `"ServiceLogs"`, http.StatusServiceUnavailable},
		{"rpc?log_node=b", `{"Pause":"sandbox"}`, http.StatusBadRequest},
		{"session?log_node=b", `"ServiceLogs"`, http.StatusBadRequest},
	} {
		req := httptest.NewRequest(http.MethodPost, "/dashboard/"+tc.path, strings.NewReader(tc.body))
		req.Header.Set("X-API-Key", "fixture")
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		if rec.Code != tc.status || (tc.status == http.StatusOK && rec.Header().Get(headerNodeID) != "b") {
			t.Errorf("%s: status %d, node %q", tc.path, rec.Code, rec.Header().Get(headerNodeID))
		}
	}
}

func TestDashboardProxyNoActiveNodes(t *testing.T) {
	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{{NodeId: "node-empty"}}}, nil
		},
	}, time.Second, 1024)
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/dashboard/", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
	}
}

func TestDashboardProxyKeepsExplicitSandboxRouting(t *testing.T) {
	dashboardCalls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/proxy/dashboard/" || r.Header.Get(headerSandboxID) != "sbx-1" {
			http.Error(w, "unexpected sandbox proxy request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusTeapot)
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			dashboardCalls++
			return &schedulerv1.ListNodesResponse{}, nil
		},
		lookupNodeFunc: func(_ context.Context, req *schedulerv1.LookupNodeRequest, _ ...grpc.CallOption) (*schedulerv1.LookupNodeResponse, error) {
			if req.GetSandboxId() != "sbx-1" {
				return nil, fmt.Errorf("unexpected sandbox id lookup: %q", req.GetSandboxId())
			}
			return &schedulerv1.LookupNodeResponse{Node: &schedulerv1.Node{NodeId: "node-1", Endpoint: upstream.URL}}, nil
		},
	}, time.Second, 1024)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
	req.Header.Set(headerSandboxID, "sbx-1")
	req.Header.Set(headerTargetPort, "8080")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusTeapot {
		t.Fatalf("status = %d, want %d; body=%q", recorder.Code, http.StatusTeapot, recorder.Body.String())
	}
	if dashboardCalls != 0 {
		t.Fatalf("dashboard ListNodes calls = %d, want 0", dashboardCalls)
	}
}

func TestDashboardProxyWebSocketForwarding(t *testing.T) {
	const websocketKey = "dGhlIHNhbXBsZSBub25jZQ=="
	upstreamDone := make(chan error, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/dashboard/rpc" || !isWebSocketRequest(r) {
			upstreamDone <- fmt.Errorf("unexpected upgrade request: %s", r.URL.Path)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			upstreamDone <- fmt.Errorf("hijacking unsupported")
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
			upstreamDone <- fmt.Errorf("unexpected payload %q", string(payload))
			return
		}
		_, err = conn.Write([]byte("pong"))
		upstreamDone <- err
	}))
	defer upstream.Close()

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{{NodeId: "node-1", Endpoint: upstream.URL}}}, nil
		},
	}, time.Second, 1024)
	gatewayServer := httptest.NewServer(server.Handler())
	defer gatewayServer.Close()
	gatewayURL, err := url.Parse(gatewayServer.URL)
	if err != nil {
		t.Fatalf("parse gateway url: %v", err)
	}
	conn, err := net.Dial("tcp", gatewayURL.Host)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()
	if _, err := fmt.Fprintf(conn, "GET /dashboard/rpc HTTP/1.1\r\nHost: gateway.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n", websocketKey); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	handshakeReq, _ := http.NewRequest(http.MethodGet, gatewayServer.URL+"/dashboard/rpc", nil)
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, handshakeReq)
	if err != nil {
		t.Fatalf("read handshake: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusSwitchingProtocols)
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	reply := make([]byte, 4)
	if _, err := io.ReadFull(reader, reply); err != nil {
		t.Fatalf("read payload: %v", err)
	}
	if string(reply) != "pong" {
		t.Fatalf("reply = %q, want pong", string(reply))
	}
	if err := <-upstreamDone; err != nil {
		t.Fatalf("upstream: %v", err)
	}
}
