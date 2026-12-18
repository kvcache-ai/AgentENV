package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
)

func TestClusterListRejectsInvalidPaginationBeforeScheduling(t *testing.T) {
	var schedulerCalls, nodeCalls atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		nodeCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	t.Cleanup(node.Close)

	server := newTestServer(t, stubSchedulerClient{
		listNodesFunc: func(_ context.Context, _ *schedulerv1.ListNodesRequest, _ ...grpc.CallOption) (*schedulerv1.ListNodesResponse, error) {
			schedulerCalls.Add(1)
			return &schedulerv1.ListNodesResponse{Nodes: []*schedulerv1.Node{
				{NodeId: "node-a", Endpoint: node.URL},
			}}, nil
		},
	}, clusterListTestRequestTimeout, 1024, withClusterListNodeTimeout(clusterListTestNodeTimeout))
	gatewayServer := httptest.NewServer(authenticatedTestHandler(server))
	t.Cleanup(gatewayServer.Close)

	for _, query := range []string{
		"limit=abc",
		"limit=0",
		"limit=-1",
		"limit=101",
		"nextToken=%21",
	} {
		resp := getClusterList(t, gatewayServer.URL+"/v2/sandboxes?"+query, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("query %q status = %d, want %d", query, resp.StatusCode, http.StatusBadRequest)
		}
	}
	if got := schedulerCalls.Load(); got != 0 {
		t.Fatalf("invalid pagination called ListNodes %d times, want 0", got)
	}
	if got := nodeCalls.Load(); got != 0 {
		t.Fatalf("invalid pagination called nodes %d times, want 0", got)
	}

	for _, query := range []string{"limit=1", "limit=100", "nextToken=", "nextToken=%20"} {
		resp := getClusterList(t, gatewayServer.URL+"/v2/sandboxes?"+query, "")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("query %q status = %d, want %d", query, resp.StatusCode, http.StatusOK)
		}
	}
	if got := schedulerCalls.Load(); got != 4 {
		t.Fatalf("valid pagination called ListNodes %d times, want 4", got)
	}
	if got := nodeCalls.Load(); got != 4 {
		t.Fatalf("valid pagination called nodes %d times, want 4", got)
	}
}
