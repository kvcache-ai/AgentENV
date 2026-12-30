package gateway

import (
	"context"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"
)

// isDashboardRequest reports whether the request targets the embedded browser
// dashboard. The node serving the dashboard enforces its own login and RPC
// authentication, so the gateway only forwards these requests to a node.
func isDashboardRequest(r *http.Request) bool {
	path := r.URL.Path
	return path == "/dashboard" || strings.HasPrefix(path, "/dashboard/")
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
	// Only the read-only ServiceLogs RPC may select a different node.
	// The receiving node still checks the caller's admin permissions.
	target := r.URL.Query().Get("log_node")
	if target != "" {
		const logs = `"ServiceLogs"`
		if r.Method != http.MethodPost || r.URL.Path != "/dashboard/rpc" {
			http.Error(w, "invalid log request", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(len(logs)+1)))
		if err != nil || string(body) != logs {
			http.Error(w, "invalid log request", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(strings.NewReader(logs))
	}
	rpcStart := time.Now()
	resp, err := s.scheduler.ListNodes(routingCtx, &schedulerv1.ListNodesRequest{})
	recordGatewaySchedulerRPC("ListNodes", rpcStart, err)
	if err != nil {
		s.writeSchedulerError(w, err)
		return
	}
	nodes := append([]*schedulerv1.Node(nil), resp.GetNodes()...)
	sort.SliceStable(nodes, func(i, j int) bool {
		return nodes[i].GetNodeId() < nodes[j].GetNodeId()
	})
	var node *schedulerv1.Node
	for _, candidate := range nodes {
		if candidate.GetEndpoint() != "" && (target == "" || target == candidate.GetNodeId()) {
			node = candidate
			break
		}
	}
	if node == nil {
		http.Error(w, "no dashboard node available", http.StatusServiceUnavailable)
		return
	}

	upstreamURL, err := joinUpstream(node.GetEndpoint(), r.URL.Path, requestEscapedPath(r), r.URL.RawQuery)
	if err != nil {
		http.Error(w, "invalid upstream endpoint", http.StatusBadGateway)
		return
	}
	longLived := isWebSocketRequest(r)
	upstreamCtx, cancelUpstream := requestContextForProxy(r, routingCtx, longLived)
	defer cancelUpstream()
	s.proxyRequest(
		w,
		r.Clone(upstreamCtx),
		r.Context(),
		upstreamURL,
		node,
		proxyRequestOptions{flushImmediately: longLived, confirmLogNode: target != ""},
	)
}
