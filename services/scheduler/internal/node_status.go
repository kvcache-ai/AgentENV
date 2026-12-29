package scheduler

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Only forward the caller's credential and optional team override. Reject
// ambiguous or missing credentials before changing admission.
func nodeStatusHeaders(ctx context.Context) (http.Header, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("X-API-Key"))+len(md.Get("X-Admin-Token")) != 1 {
		return nil, status.Error(codes.Unauthenticated, "expected one node status credential")
	}
	headers := make(http.Header)
	for _, name := range []string{"X-API-Key", "X-Admin-Token", "X-Team-ID"} {
		values := md.Get(name)
		if len(values) == 0 {
			continue
		}
		if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
			return nil, status.Error(codes.Unauthenticated, "invalid node status credentials")
		}
		headers.Set(name, values[0])
	}
	return headers, nil
}

// The record holds the change only for the duration of the HTTP request.
// A replacement process gets a fresh record, so a late reply cannot change it.
type nodeStatusChange struct {
	node      Node
	clusterID string
	previous  schedulerv1.NodeStatus
	target    schedulerv1.NodeStatus
}

func (r *AtomicNodeRegistry) setAdmissionLocked(record *observedNodeRecord, target schedulerv1.NodeStatus, now time.Time) {
	if record.node.Snapshot.Status == target {
		return
	}
	record.node.Snapshot.Status = target
	record.node.Snapshot.StatusChangedAtUnixMs = now.UnixMilli()
	if !r.lingeringIDs[record.node.GetNodeId()] {
		record.statusChangedAtMs = now.UnixMilli()
	}
}

func (r *AtomicNodeRegistry) beginStatusChange(nodeID, clusterID string, target schedulerv1.NodeStatus, now time.Time) (*nodeStatusChange, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	record, ok := r.observed[nodeID]
	if !ok || (clusterID != "" && record.node.GetClusterId() != clusterID) {
		return nil, status.Error(codes.NotFound, "observed node not found")
	}
	if record.change != nil {
		return nil, status.Error(codes.Aborted, "node status change already in progress")
	}
	record.change = &nodeStatusChange{
		node:      r.nodesByID[nodeID],
		clusterID: record.node.GetClusterId(),
		previous:  record.node.GetSnapshot().GetStatus(),
		target:    target,
	}
	// Remove a draining node before contacting it. For ready, leave the
	// existing admission decision in force until the node acknowledges.
	if target == schedulerv1.NodeStatus_NODE_STATUS_LINGERING {
		r.setAdmissionLocked(&record, target, now)
	}
	r.observed[nodeID] = record
	return record.change, nil
}

func (r *AtomicNodeRegistry) finishStatusChange(change *nodeStatusChange, refused bool, applyErr error, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := change.node.ID
	record := r.observed[id]
	if record.change != change {
		return status.Error(codes.Aborted, "node instance changed during status update")
	}
	record.change = nil
	record.syncToken = rand.Text()
	if r.nodesByID[id].Endpoint != change.node.Endpoint {
		record.provisionalDrain = record.node.Snapshot.Status == schedulerv1.NodeStatus_NODE_STATUS_LINGERING
		r.observed[id] = record
		return status.Error(codes.Aborted, "node endpoint changed during status update")
	}
	result := change.target
	switch {
	case refused:
		// A refused retry leaves any earlier unconfirmed drain in force.
		result = change.previous
	case applyErr != nil:
		result = schedulerv1.NodeStatus_NODE_STATUS_LINGERING
		record.provisionalDrain = true
	default:
		record.provisionalDrain = false
	}
	r.setAdmissionLocked(&record, result, now)
	r.observed[id] = record
	return nil
}

// Capture the instance and its token together, before a pull knows which
// runtime process will answer.
type nodeStatusSync struct {
	instanceID string
	token      string
}

func (r *AtomicNodeRegistry) statusSync(nodeID string) nodeStatusSync {
	r.mu.RLock()
	defer r.mu.RUnlock()
	record := r.observed[nodeID]
	return nodeStatusSync{instanceID: record.node.GetServiceInstanceId(), token: record.syncToken}
}

func (s nodeStatusSync) tokenFor(instanceID string) string {
	if s.instanceID != instanceID {
		return ""
	}
	return s.token
}

func (s *Service) SetNodeStatus(ctx context.Context, req *schedulerv1.SetNodeStatusRequest) (*schedulerv1.SetNodeStatusResponse, error) {
	id := strings.TrimSpace(req.GetNodeId())
	if id == "" || id == "." || id == ".." || strings.Contains(id, "/") {
		return nil, status.Error(codes.InvalidArgument, "invalid node_id")
	}
	var target string
	switch req.GetStatus() {
	case schedulerv1.NodeStatus_NODE_STATUS_READY:
		target = "ready"
	case schedulerv1.NodeStatus_NODE_STATUS_LINGERING:
		target = "draining"
	default:
		return nil, status.Error(codes.InvalidArgument, "status must be ready or draining")
	}
	headers, err := nodeStatusHeaders(ctx)
	if err != nil {
		return nil, err
	}
	change, err := s.nodes.beginStatusChange(id, strings.TrimSpace(req.GetClusterId()), req.GetStatus(), s.now())
	if err != nil {
		if status.Code(err) == codes.NotFound && s.inRecoveryWindow() {
			return nil, status.Error(codes.Unavailable, "observed node not rebuilt yet")
		}
		return nil, err
	}

	// Never hold the registry lock across the network call. A refusal is
	// definitive. On timeout or a lost reply, stay out of placement until
	// a fresh heartbeat confirms the runtime's actual state.
	refused, err := change.apply(ctx, target, headers)
	if finishErr := s.nodes.finishStatusChange(change, refused, err, s.now()); finishErr != nil {
		return nil, finishErr
	}
	if err != nil {
		return nil, err
	}
	return &schedulerv1.SetNodeStatusResponse{}, nil
}

func (c *nodeStatusChange) apply(ctx context.Context, target string, headers http.Header) (refused bool, err error) {
	body, err := json.Marshal(struct {
		Status    string `json:"status"`
		ClusterID string `json:"clusterID,omitempty"`
	}{target, c.clusterID})
	if err != nil {
		return true, status.Error(codes.Internal, "encode node status")
	}
	endpoint := strings.TrimRight(c.node.Endpoint, "/") + "/nodes/" + url.PathEscape(c.node.ID)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return true, status.Error(codes.Internal, "invalid node endpoint")
	}
	request.Header = headers
	request.Header.Set("Content-Type", "application/json")
	response, err := nodeAdminClient.Do(request)
	if err != nil {
		return false, status.Error(codes.Unavailable, "node status change could not be confirmed")
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNoContent:
		return false, nil
	case http.StatusUnauthorized:
		return true, status.Error(codes.Unauthenticated, "node rejected caller credentials")
	case http.StatusForbidden:
		return true, status.Error(codes.PermissionDenied, "node denied status change")
	case http.StatusNotFound:
		return true, status.Error(codes.NotFound, "node not found")
	case http.StatusConflict:
		return true, status.Error(codes.Aborted, "node status change conflicts with current state")
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return true, status.Error(codes.InvalidArgument, "node rejected status change")
	case http.StatusRequestTimeout:
		return false, status.Error(codes.Unavailable, "node status request timed out")
	default:
		return response.StatusCode >= 300 && response.StatusCode < 500, status.Errorf(codes.Unavailable, "node status request returned HTTP %d", response.StatusCode)
	}
}
