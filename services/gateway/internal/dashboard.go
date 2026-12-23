package gateway

import (
	"context"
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
		if candidate.GetEndpoint() != "" {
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
		proxyRequestOptions{flushImmediately: longLived},
	)
}
