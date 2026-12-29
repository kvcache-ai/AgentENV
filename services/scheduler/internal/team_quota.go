package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	schedulerv1 "agentenv/services/api/proto"
)

const (
	defaultSandboxReservationTTL = 5 * time.Minute
	maxSandboxReservationTTL     = 30 * time.Minute
)

type teamReservation struct {
	id         string
	nodeID     string
	teamID     int64
	sandboxIDs []string
	expiresAt  time.Time
}

// TeamQuotaTracker maintains cluster-wide active sandbox sets per team across
// runtime nodes, deduplicating heartbeat-reported active sandboxes with
// short-lived in-flight launch/resume/fork reservations by sandbox ID.
type TeamQuotaTracker struct {
	mu           sync.Mutex
	seq          atomic.Uint64
	activeByNode map[string]map[string]int64
	reservations map[string]teamReservation
}

func NewTeamQuotaTracker() *TeamQuotaTracker {
	return &TeamQuotaTracker{
		activeByNode: make(map[string]map[string]int64),
		reservations: make(map[string]teamReservation),
	}
}

func (t *TeamQuotaTracker) Acquire(
	req *schedulerv1.AcquireTeamSandboxQuotaRequest,
	now time.Time,
	nodeHealthy func(nodeID string) bool,
) *schedulerv1.AcquireTeamSandboxQuotaResponse {
	nodeID := strings.TrimSpace(req.GetNodeId())
	teamID := req.GetTeamId()
	sandboxIDs := normalizeQuotaSandboxIDs(req.GetSandboxIds())
	requested := uint64(len(sandboxIDs))

	ttl := defaultSandboxReservationTTL
	if req.GetLeaseTtlMs() > 0 {
		ttl = time.Duration(req.GetLeaseTtlMs()) * time.Millisecond
		if ttl > maxSandboxReservationTTL {
			ttl = maxSandboxReservationTTL
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.sweepExpiredLocked(now, nodeHealthy)
	activeSet := t.teamActiveSetLocked(teamID)
	activeCount := uint64(len(activeSet))

	if req.GetHasLimit() {
		limit := req.GetLimit()
		if limit == 0 {
			return &schedulerv1.AcquireTeamSandboxQuotaResponse{
				Status:      schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_LIMIT_EXCEEDED,
				ActiveCount: activeCount,
				Message:     "team concurrent sandbox limit is 0 (all sandbox launches are paused)",
			}
		}
		if req.GetIsFork() && requested >= limit {
			return &schedulerv1.AcquireTeamSandboxQuotaResponse{
				Status:      schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_INVALID_REQUEST,
				ActiveCount: activeCount,
				Message: fmt.Sprintf(
					"fork count %d cannot satisfy team concurrentSandboxes limit of %d while the source sandbox is running",
					requested, limit,
				),
			}
		}
		additional := uint64(0)
		for _, id := range sandboxIDs {
			if _, exists := activeSet[id]; !exists {
				additional++
			}
		}
		if activeCount+additional > limit {
			return &schedulerv1.AcquireTeamSandboxQuotaResponse{
				Status:      schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_LIMIT_EXCEEDED,
				ActiveCount: activeCount,
				Message: fmt.Sprintf(
					"team has reached the maximum number of concurrent sandboxes (%d)",
					limit,
				),
			}
		}
	}

	resID := ""
	if len(sandboxIDs) > 0 {
		resID = "res-" + strconv.FormatUint(t.seq.Add(1), 10)
		t.reservations[resID] = teamReservation{
			id:         resID,
			nodeID:     nodeID,
			teamID:     teamID,
			sandboxIDs: sandboxIDs,
			expiresAt:  now.Add(ttl),
		}
	}
	newCount := activeCount
	for _, id := range sandboxIDs {
		if _, exists := activeSet[id]; !exists {
			newCount++
		}
	}
	return &schedulerv1.AcquireTeamSandboxQuotaResponse{
		Status:        schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_ALLOWED,
		ReservationId: resID,
		ActiveCount:   newCount,
	}
}

func (t *TeamQuotaTracker) Release(req *schedulerv1.ReleaseTeamSandboxQuotaRequest) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	resID := strings.TrimSpace(req.GetReservationId())
	teamID := req.GetTeamId()
	sandboxIDs := normalizeQuotaSandboxIDs(req.GetSandboxIds())

	t.mu.Lock()
	defer t.mu.Unlock()

	if resID != "" {
		if res, ok := t.reservations[resID]; ok {
			if nodeID == "" {
				nodeID = res.nodeID
			}
			if teamID <= 0 {
				teamID = res.teamID
			}
			if len(sandboxIDs) == 0 {
				sandboxIDs = res.sandboxIDs
			}
			delete(t.reservations, resID)
		}
	}
	if nodeID == "" || len(sandboxIDs) == 0 {
		return
	}
	if req.GetCommitted() {
		if teamID <= 0 {
			return
		}
		nodeMap := t.activeByNode[nodeID]
		if nodeMap == nil {
			nodeMap = make(map[string]int64, len(sandboxIDs))
			t.activeByNode[nodeID] = nodeMap
		}
		for _, id := range sandboxIDs {
			nodeMap[id] = teamID
		}
		return
	}

	if nodeMap := t.activeByNode[nodeID]; nodeMap != nil {
		for _, id := range sandboxIDs {
			delete(nodeMap, id)
		}
		if len(nodeMap) == 0 {
			delete(t.activeByNode, nodeID)
		}
	}
}

func (t *TeamQuotaTracker) ReconcileNode(nodeID string, sandboxes []*schedulerv1.ActiveTeamSandbox) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if len(sandboxes) == 0 {
		delete(t.activeByNode, nodeID)
		return
	}
	next := make(map[string]int64, len(sandboxes))
	for _, entry := range sandboxes {
		id := strings.TrimSpace(entry.GetSandboxId())
		if id == "" || entry.GetTeamId() <= 0 {
			continue
		}
		next[id] = entry.GetTeamId()
	}
	if len(next) == 0 {
		delete(t.activeByNode, nodeID)
		return
	}
	t.activeByNode[nodeID] = next
}

func (t *TeamQuotaTracker) ApplyEvents(nodeID string, events []*schedulerv1.SandboxEvent) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" || len(events) == 0 {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	for _, ev := range events {
		if ev.GetTemplateBuilder() {
			continue
		}
		id := strings.TrimSpace(ev.GetSandboxId())
		if id == "" {
			continue
		}
		switch ev.GetEventType() {
		case schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_CREATE,
			schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_RESUME,
			schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_FORK:
			if ev.GetTeamId() <= 0 {
				continue
			}
			nodeMap := t.activeByNode[nodeID]
			if nodeMap == nil {
				nodeMap = make(map[string]int64)
				t.activeByNode[nodeID] = nodeMap
			}
			nodeMap[id] = ev.GetTeamId()
		case schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_PAUSE,
			schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_DELETE:
			if nodeMap := t.activeByNode[nodeID]; nodeMap != nil {
				delete(nodeMap, id)
				if len(nodeMap) == 0 {
					delete(t.activeByNode, nodeID)
				}
			}
		}
	}
}

func (t *TeamQuotaTracker) ForgetNode(nodeID string) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.activeByNode, nodeID)
	for id, res := range t.reservations {
		if res.nodeID == nodeID {
			delete(t.reservations, id)
		}
	}
}

func (t *TeamQuotaTracker) Counts(now time.Time, nodeHealthy func(nodeID string) bool) map[int64]uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.sweepExpiredLocked(now, nodeHealthy)
	sets := make(map[int64]map[string]struct{})
	add := func(teamID int64, sandboxID string) {
		if teamID <= 0 || sandboxID == "" {
			return
		}
		s := sets[teamID]
		if s == nil {
			s = make(map[string]struct{})
			sets[teamID] = s
		}
		s[sandboxID] = struct{}{}
	}
	for _, nodeMap := range t.activeByNode {
		for sandboxID, teamID := range nodeMap {
			add(teamID, sandboxID)
		}
	}
	for _, res := range t.reservations {
		for _, sandboxID := range res.sandboxIDs {
			add(res.teamID, sandboxID)
		}
	}
	counts := make(map[int64]uint64, len(sets))
	for teamID, set := range sets {
		counts[teamID] = uint64(len(set))
	}
	return counts
}

func (t *TeamQuotaTracker) sweepExpiredLocked(now time.Time, nodeHealthy func(nodeID string) bool) {
	for id, res := range t.reservations {
		if !res.expiresAt.After(now) || (nodeHealthy != nil && res.nodeID != "" && !nodeHealthy(res.nodeID)) {
			delete(t.reservations, id)
		}
	}
	if nodeHealthy != nil {
		for nodeID := range t.activeByNode {
			if !nodeHealthy(nodeID) {
				delete(t.activeByNode, nodeID)
			}
		}
	}
}

func (t *TeamQuotaTracker) teamActiveSetLocked(teamID int64) map[string]struct{} {
	set := make(map[string]struct{})
	for _, nodeMap := range t.activeByNode {
		for sandboxID, owner := range nodeMap {
			if owner == teamID {
				set[sandboxID] = struct{}{}
			}
		}
	}
	for _, res := range t.reservations {
		if res.teamID == teamID {
			for _, sandboxID := range res.sandboxIDs {
				set[sandboxID] = struct{}{}
			}
		}
	}
	return set
}

func normalizeQuotaSandboxIDs(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, id := range raw {
		trimmed := strings.TrimSpace(id)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}
