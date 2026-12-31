package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
)

// ============================================================

// NodeSnapshotFetcher retrieves a single node's current snapshot from its
// admin endpoints for sync-node-snapshots on leadership acquisition (#259),
// as a heartbeat-shaped request plus the time the data was captured.
// fetchedAt drives the ingest guard that keeps a slow pull from overwriting
// a newer heartbeat (#341 review): the pull is skipped when the node has
// already reported something captured after this data. It is an injected
// seam so the retrieval logic is testable without HTTP or node credentials.
type NodeSnapshotFetcher func(ctx context.Context, node Node) (req *schedulerv1.HeartbeatRequest, fetchedAt time.Time, err error)

// pullNodeSnapshots drives the post-acquisition state rebuild
// (sync-node-snapshots, #259): fan out a retrieval of every registry node's
// snapshot with a fixed number of workers and feed each response through the
// shared ingest path. Each node is fetched once unless recovery is canceled.
// Failed retrievals leave the node unobserved until its next report.
func pullNodeSnapshots(ctx context.Context, logger *zap.Logger, nodes []Node, fetch NodeSnapshotFetcher, ingest func(req *schedulerv1.HeartbeatRequest, fetchedAt, now time.Time) error, concurrency int) {
	if len(nodes) == 0 || ctx.Err() != nil {
		return
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	if concurrency <= 0 {
		concurrency = 4
	}
	jobs := make(chan Node)
	var wg sync.WaitGroup
	for range min(concurrency, len(nodes)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for node := range jobs {
				if ctx.Err() != nil {
					return
				}
				req, fetchedAt, err := fetch(ctx, node)
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					logger.Warn("sync-node-snapshots: node snapshot pull failed",
						zap.String("node_id", node.ID), zap.Error(err))
					continue
				}
				if req == nil {
					continue
				}
				if err := ingest(req, fetchedAt, time.Now()); err != nil {
					logger.Warn("sync-node-snapshots: ingesting pulled snapshot failed",
						zap.String("node_id", node.ID), zap.Error(err))
				}
			}
		}()
	}

send:
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			break send
		case jobs <- node:
		}
	}
	close(jobs)
	wg.Wait()
}

// ============================================================

// adminNodeResponse mirrors the agentenv server admin GET /nodes entry
// (openapi: Node). Field names follow the API's camelCase JSON.
type adminNodeResponse struct {
	Version            string    `json:"version"`
	Commit             string    `json:"commit"`
	ID                 string    `json:"id"`
	ServiceInstanceID  string    `json:"serviceInstanceID"`
	ClusterID          string    `json:"clusterID"`
	SandboxCount       uint32    `json:"sandboxCount"`
	CreateSuccesses    uint64    `json:"createSuccesses"`
	CreateFails        uint64    `json:"createFails"`
	SandboxStartingCnt uint32    `json:"sandboxStartingCount"`
	SandboxPausedCount uint32    `json:"sandboxPausedCount"`
	Status             string    `json:"status"`
	StatusChangedAt    time.Time `json:"statusChangedAt"`
	P2pEndpoint        *struct {
		Backend string `json:"backend"`
		Address string `json:"address"`
	} `json:"p2pEndpoint"`
	MachineInfo struct {
		CPUFamily       string `json:"cpuFamily"`
		CPUModel        string `json:"cpuModel"`
		CPUModelName    string `json:"cpuModelName"`
		CPUArchitecture string `json:"cpuArchitecture"`
		CPUConfigJSON   string `json:"cpuConfigJSON"`
	} `json:"machineInfo"`
	Metrics struct {
		AllocatedCPU               uint32 `json:"allocatedCPU"`
		AllocatedMemoryBytes       uint64 `json:"allocatedMemoryBytes"`
		CPUPercent                 uint32 `json:"cpuPercent"`
		CPUCount                   uint32 `json:"cpuCount"`
		MemoryUsedBytes            uint64 `json:"memoryUsedBytes"`
		MemoryTotalBytes           uint64 `json:"memoryTotalBytes"`
		PausedAllocatedCPU         uint32 `json:"pausedAllocatedCPU"`
		PausedAllocatedMemoryBytes uint64 `json:"pausedAllocatedMemoryBytes"`
		Disks                      []struct {
			MountPoint     string `json:"mountPoint"`
			Device         string `json:"device"`
			FilesystemType string `json:"filesystemType"`
			UsedBytes      uint64 `json:"usedBytes"`
			TotalBytes     uint64 `json:"totalBytes"`
		} `json:"disks"`
	} `json:"metrics"`
}

// adminStatusToProto maps the admin /nodes status string to the proto
// NodeStatus. Unknown values stay UNSPECIFIED (the registry then derives
// CONNECTING, same as a first heartbeat).
func adminStatusToProto(status string) schedulerv1.NodeStatus {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "ready":
		return schedulerv1.NodeStatus_NODE_STATUS_READY
	case "connecting":
		return schedulerv1.NodeStatus_NODE_STATUS_CONNECTING
	case "unhealthy":
		return schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY
	case "draining":
		return schedulerv1.NodeStatus_NODE_STATUS_LINGERING
	default:
		return schedulerv1.NodeStatus_NODE_STATUS_UNSPECIFIED
	}
}

var nodeAdminClient = &http.Client{
	Timeout: 5 * time.Second,
	// Never follow redirects: Go re-sends headers (including
	// X-API-Key) to the redirect target, which would leak the
	// admin key. A redirect from a node admin API is an
	// error, not a hint.
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// NewAdminSnapshotFetcher builds the production NodeSnapshotFetcher (#259,
// sync-node-snapshots): it pulls GET {endpoint}/nodes for observations and
// shapes the response as a heartbeat-equivalent request for the shared
// ingest path. The node's admin API requires the X-API-Key header
// (OpenAPI ApiKeyAuth). The HTTP
// client is an implementation detail with a bounded per-request timeout;
// tests inject through the NodeSnapshotFetcher seam, not this constructor.
func NewAdminSnapshotFetcher(apiKey string, registry NodeRegistry) NodeSnapshotFetcher {
	return func(ctx context.Context, node Node) (*schedulerv1.HeartbeatRequest, time.Time, error) {
		base := strings.TrimRight(node.Endpoint, "/")
		// Stamp the capture time before the request: a heartbeat landing
		// while this request is in flight must count as newer than whatever
		// the response contains (#341 review).
		fetchedAt := time.Now()
		// A status write that finishes during the GET rotates this token.
		// Reading it after the GET would let an older snapshot undo that write.
		statusSync := registry.statusSync(node.ID)

		var nodes []adminNodeResponse
		if err := adminGetJSON(ctx, nodeAdminClient, apiKey, base+"/nodes", &nodes); err != nil {
			return nil, time.Time{}, fmt.Errorf("pull %s /nodes: %w", node.ID, err)
		}
		var entry *adminNodeResponse
		for i := range nodes {
			if nodes[i].ID == node.ID {
				entry = &nodes[i]
				break
			}
		}
		// Never accept a response for a different node ID: a stale or
		// misconfigured endpoint must not overwrite another node's
		// observation (#341 review).
		if entry == nil {
			return nil, time.Time{}, fmt.Errorf("pull %s /nodes: node not in admin response", node.ID)
		}

		report := reportFromAdmin(entry)
		report.StatusSyncToken = statusSync.tokenFor(entry.ServiceInstanceID)
		return report, fetchedAt, nil
	}
}

func adminGetJSON(ctx context.Context, client *http.Client, apiKey, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if strings.TrimSpace(apiKey) != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %s", resp.Status)
	}
	// Bound the decoded body: pulls fan out across nodes during acquisition,
	// and a faulty or compromised node must not make the leader allocate
	// from an arbitrarily large response (#341 review).
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// reportFromAdmin shapes an admin /nodes entry as a heartbeat-equivalent
// request carrying observations only: pulls never reconcile bindings, so
// the roster is not mapped (heartbeats deliver it; #341 review).
func reportFromAdmin(n *adminNodeResponse) *schedulerv1.HeartbeatRequest {
	var statusChangedAtMs int64
	if !n.StatusChangedAt.IsZero() {
		statusChangedAtMs = n.StatusChangedAt.UnixMilli()
	}
	var p2p *schedulerv1.P2PEndpoint
	if n.P2pEndpoint != nil {
		p2p = &schedulerv1.P2PEndpoint{Backend: n.P2pEndpoint.Backend, Address: n.P2pEndpoint.Address}
	}
	disks := make([]*schedulerv1.DiskMetric, 0, len(n.Metrics.Disks))
	for _, d := range n.Metrics.Disks {
		disks = append(disks, &schedulerv1.DiskMetric{
			MountPoint:     d.MountPoint,
			Device:         d.Device,
			FilesystemType: d.FilesystemType,
			UsedBytes:      d.UsedBytes,
			TotalBytes:     d.TotalBytes,
		})
	}
	return &schedulerv1.HeartbeatRequest{
		NodeId:            n.ID,
		ClusterId:         n.ClusterID,
		ServiceInstanceId: n.ServiceInstanceID,
		Version:           n.Version,
		Commit:            n.Commit,
		P2PEndpoint:       p2p,
		MachineInfo: &schedulerv1.MachineInfo{
			CpuFamily:       n.MachineInfo.CPUFamily,
			CpuModel:        n.MachineInfo.CPUModel,
			CpuModelName:    n.MachineInfo.CPUModelName,
			CpuArchitecture: n.MachineInfo.CPUArchitecture,
			CpuConfigJson:   n.MachineInfo.CPUConfigJSON,
		},
		Snapshot: &schedulerv1.NodeSnapshot{
			Status:                     adminStatusToProto(n.Status),
			StatusChangedAtUnixMs:      statusChangedAtMs,
			AllocatedCpu:               n.Metrics.AllocatedCPU,
			AllocatedMemoryBytes:       n.Metrics.AllocatedMemoryBytes,
			CpuPercent:                 n.Metrics.CPUPercent,
			CpuCount:                   n.Metrics.CPUCount,
			MemoryUsedBytes:            n.Metrics.MemoryUsedBytes,
			MemoryTotalBytes:           n.Metrics.MemoryTotalBytes,
			Disks:                      disks,
			SandboxCount:               n.SandboxCount,
			SandboxStartingCount:       n.SandboxStartingCnt,
			CreateSuccesses:            n.CreateSuccesses,
			CreateFails:                n.CreateFails,
			ReportedAtUnixMs:           time.Now().UnixMilli(),
			PausedSandboxCount:         n.SandboxPausedCount,
			PausedAllocatedCpu:         n.Metrics.PausedAllocatedCPU,
			PausedAllocatedMemoryBytes: n.Metrics.PausedAllocatedMemoryBytes,
		},
	}
}
