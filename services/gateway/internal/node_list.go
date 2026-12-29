package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// A cluster-wide node list can exceed the default 4 MiB gRPC receive limit.
const maxNodeListRecvBytes = 16 << 20

func nodeStatusToString(status schedulerv1.NodeStatus) string {
	switch status {
	case schedulerv1.NodeStatus_NODE_STATUS_READY:
		return "ready"
	case schedulerv1.NodeStatus_NODE_STATUS_LINGERING:
		return "draining"
	case schedulerv1.NodeStatus_NODE_STATUS_CONNECTING:
		return "connecting"
	case schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY:
		return "unhealthy"
	default:
		return "unspecified"
	}
}

type nodeListMachineInfo struct {
	CPUFamily       string `json:"cpuFamily"`
	CPUModel        string `json:"cpuModel"`
	CPUModelName    string `json:"cpuModelName"`
	CPUArchitecture string `json:"cpuArchitecture"`
}

type nodeListDiskMetrics struct {
	MountPoint     string `json:"mountPoint"`
	Device         string `json:"device"`
	FilesystemType string `json:"filesystemType"`
	UsedBytes      uint64 `json:"usedBytes"`
	TotalBytes     uint64 `json:"totalBytes"`
}

type nodeListMetrics struct {
	AllocatedCPU               uint32                `json:"allocatedCPU"`
	AllocatedMemoryBytes       uint64                `json:"allocatedMemoryBytes"`
	CPUPercent                 uint32                `json:"cpuPercent"`
	CPUCount                   uint32                `json:"cpuCount"`
	MemoryUsedBytes            uint64                `json:"memoryUsedBytes"`
	MemoryTotalBytes           uint64                `json:"memoryTotalBytes"`
	Disks                      []nodeListDiskMetrics `json:"disks"`
	PausedAllocatedCPU         uint32                `json:"pausedAllocatedCPU"`
	PausedAllocatedMemoryBytes uint64                `json:"pausedAllocatedMemoryBytes"`
}

type nodeListItem struct {
	Version              string              `json:"version"`
	Commit               string              `json:"commit"`
	ID                   string              `json:"id"`
	ServiceInstanceID    string              `json:"serviceInstanceID"`
	ClusterID            string              `json:"clusterID"`
	MachineInfo          nodeListMachineInfo `json:"machineInfo"`
	Status               string              `json:"status"`
	StatusChangedAt      time.Time           `json:"statusChangedAt,omitzero"`
	SandboxCount         uint32              `json:"sandboxCount"`
	Metrics              nodeListMetrics     `json:"metrics"`
	CreateSuccesses      uint64              `json:"createSuccesses"`
	CreateFails          uint64              `json:"createFails"`
	SandboxStartingCount uint32              `json:"sandboxStartingCount"`
	SandboxPausedCount   uint32              `json:"sandboxPausedCount"`
}

func isNodeListRequest(r *http.Request) bool {
	return r.Method == http.MethodGet && r.URL.Path == "/nodes"
}

func nodeIDFromPath(path string) (string, bool) {
	id, ok := strings.CutPrefix(path, "/nodes/")
	id = strings.TrimSuffix(id, "/sandboxes")
	if !ok || strings.TrimSpace(id) == "" || strings.Contains(id, "/") {
		return "", false
	}
	return id, true
}

func isNodeDetailRequest(r *http.Request) (string, bool) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		return "", false
	}
	id, ok := nodeIDFromPath(r.URL.Path)
	if !ok || (r.Method == http.MethodPost && r.URL.Path != "/nodes/"+id) {
		return "", false
	}
	return id, true
}

func (s *Server) handleNodeList(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
	rpcStart := time.Now()
	resp, err := s.scheduler.ListObservedNodes(routingCtx, &schedulerv1.ListObservedNodesRequest{
		ClusterId: strings.TrimSpace(r.URL.Query().Get("clusterID")),
	}, grpc.MaxCallRecvMsgSize(maxNodeListRecvBytes))
	recordGatewaySchedulerRPC("ListObservedNodes", rpcStart, err)
	if err != nil {
		s.writeSchedulerError(w, err)
		return
	}

	out := make([]nodeListItem, 0, len(resp.GetNodes()))
	for _, observed := range resp.GetNodes() {
		snapshot := observed.GetSnapshot()
		// Older schedulers omit this field during a rolling upgrade.
		var statusChangedAt time.Time
		if ms := snapshot.GetStatusChangedAtUnixMs(); ms > 0 {
			statusChangedAt = time.UnixMilli(ms).UTC()
		}
		disks := make([]nodeListDiskMetrics, 0, len(snapshot.GetDisks()))
		for _, disk := range snapshot.GetDisks() {
			disks = append(disks, nodeListDiskMetrics{
				MountPoint:     disk.GetMountPoint(),
				Device:         disk.GetDevice(),
				FilesystemType: disk.GetFilesystemType(),
				UsedBytes:      disk.GetUsedBytes(),
				TotalBytes:     disk.GetTotalBytes(),
			})
		}

		out = append(out, nodeListItem{
			Version:           observed.GetVersion(),
			Commit:            observed.GetCommit(),
			ID:                observed.GetNodeId(),
			ServiceInstanceID: observed.GetServiceInstanceId(),
			ClusterID:         observed.GetClusterId(),
			MachineInfo: nodeListMachineInfo{
				CPUFamily:       observed.GetMachineInfo().GetCpuFamily(),
				CPUModel:        observed.GetMachineInfo().GetCpuModel(),
				CPUModelName:    observed.GetMachineInfo().GetCpuModelName(),
				CPUArchitecture: observed.GetMachineInfo().GetCpuArchitecture(),
			},
			Status:          nodeStatusToString(snapshot.GetStatus()),
			StatusChangedAt: statusChangedAt,
			SandboxCount:    snapshot.GetSandboxCount(),
			Metrics: nodeListMetrics{
				AllocatedCPU:               snapshot.GetAllocatedCpu(),
				AllocatedMemoryBytes:       snapshot.GetAllocatedMemoryBytes(),
				CPUPercent:                 snapshot.GetCpuPercent(),
				CPUCount:                   snapshot.GetCpuCount(),
				MemoryUsedBytes:            snapshot.GetMemoryUsedBytes(),
				MemoryTotalBytes:           snapshot.GetMemoryTotalBytes(),
				Disks:                      disks,
				PausedAllocatedCPU:         snapshot.GetPausedAllocatedCpu(),
				PausedAllocatedMemoryBytes: snapshot.GetPausedAllocatedMemoryBytes(),
			},
			CreateSuccesses:      snapshot.GetCreateSuccesses(),
			CreateFails:          snapshot.GetCreateFails(),
			SandboxStartingCount: snapshot.GetSandboxStartingCount(),
			SandboxPausedCount:   snapshot.GetPausedSandboxCount(),
		})
	}

	s.writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleNodeDetail(
	w http.ResponseWriter,
	r *http.Request,
	routingCtx context.Context,
	nodeID string,
	longLived bool,
) {
	if r.Method == http.MethodPost {
		s.handleNodeStatusChange(w, r, routingCtx, nodeID)
		return
	}
	rpcStart := time.Now()
	resolveResp, err := s.scheduler.GetNode(routingCtx, &schedulerv1.GetNodeRequest{
		NodeId:    nodeID,
		ClusterId: strings.TrimSpace(r.URL.Query().Get("clusterID")),
	})
	recordGatewaySchedulerRPC("GetNode", rpcStart, err)
	if err != nil {
		s.writeSchedulerError(w, err)
		return
	}

	resolved := resolveResp.GetNode()
	if strings.TrimSpace(resolved.GetEndpoint()) == "" {
		http.Error(w, "resolved node endpoint is empty", http.StatusBadGateway)
		return
	}

	upstreamURL, err := joinUpstream(
		resolved.GetEndpoint(),
		r.URL.Path,
		requestEscapedPath(r),
		r.URL.RawQuery,
	)
	if err != nil {
		http.Error(w, "invalid upstream endpoint", http.StatusBadGateway)
		return
	}

	upstreamCtx, cancelUpstream := requestContextForProxy(r, routingCtx, longLived)
	defer cancelUpstream()

	s.proxyRequest(
		w,
		r.Clone(upstreamCtx),
		r.Context(),
		upstreamURL,
		&schedulerv1.Node{NodeId: resolved.GetNodeId(), Endpoint: resolved.GetEndpoint()},
		proxyRequestOptions{flushImmediately: longLived},
	)
}

func (s *Server) handleNodeStatusChange(w http.ResponseWriter, r *http.Request, ctx context.Context, nodeID string) {
	var body struct {
		Status    string     `json:"status"`
		ClusterID *uuid.UUID `json:"clusterID"`
	}
	// Canceling the routing context alone cannot interrupt a stalled body read.
	if deadline, ok := ctx.Deadline(); ok {
		// Leave the deadline in place while net/http drains an incomplete
		// body after the handler returns. It resets deadlines between requests.
		err := http.NewResponseController(w).SetReadDeadline(deadline)
		if err != nil && !errors.Is(err, http.ErrNotSupported) {
			s.writeJSONError(w, http.StatusInternalServerError, "failed to set request deadline")
			return
		}
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		s.writeJSONError(w, http.StatusRequestTimeout, "node status request body timed out")
		return
	}
	if err != nil || json.Unmarshal(raw, &body) != nil {
		s.writeJSONError(w, http.StatusBadRequest, "invalid node status request")
		return
	}
	req := &schedulerv1.SetNodeStatusRequest{NodeId: nodeID}
	if body.ClusterID != nil {
		req.ClusterId = body.ClusterID.String()
	}
	switch body.Status {
	case "ready":
		req.Status = schedulerv1.NodeStatus_NODE_STATUS_READY
	case "draining":
		req.Status = schedulerv1.NodeStatus_NODE_STATUS_LINGERING
	default:
		s.writeJSONError(w, http.StatusBadRequest, "status must be ready or draining")
		return
	}
	teamIDs := r.Header.Values(headerTeamID)
	if len(teamIDs) > 1 {
		s.writeJSONError(w, http.StatusUnauthorized, http.StatusText(http.StatusUnauthorized))
		return
	}
	// Forward only the credential selected by controlPlaneStatus. An admin
	// token takes precedence when the request also carries an API key.
	credential := headerAPIKey
	if r.Header.Get(headerAdminToken) != "" {
		credential = headerAdminToken
	}
	kv := []string{credential, r.Header.Get(credential)}
	if len(teamIDs) == 1 {
		kv = append(kv, headerTeamID, teamIDs[0])
	}
	ctx = metadata.AppendToOutgoingContext(ctx, kv...)
	start := time.Now()
	_, err = s.scheduler.SetNodeStatus(ctx, req)
	recordGatewaySchedulerRPC("SetNodeStatus", start, err)
	if err != nil {
		response := schedulerResponseError(err)
		s.writeJSONError(w, response.statusCode, response.message)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
