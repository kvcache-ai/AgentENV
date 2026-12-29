package scheduler

import (
	"context"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
)

func TestTeamQuotaAcquireCommitRollbackAndParked(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, defaultObservedReportTTL)
	service := NewService(
		zap.NewNop(),
		registry,
		NewStrategy("round_robin"),
		NewInMemoryBindingStore(defaultObservedReportTTL),
	)
	ctx := t.Context()

	// Limit = 0 freezes all launches for the team ("parked project" semantics).
	parked, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      0,
		SandboxIds: []string{"sbx-1"},
	})
	if err != nil {
		t.Fatalf("AcquireTeamSandboxQuota failed: %v", err)
	}
	if parked.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_LIMIT_EXCEEDED {
		t.Fatalf("expected LIMIT_EXCEEDED for limit=0, got %v", parked.GetStatus())
	}

	// Limit = 2 across two nodes.
	first, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"sbx-1"},
	})
	if err != nil || first.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_ALLOWED {
		t.Fatalf("first acquire failed: resp=%+v err=%v", first, err)
	}
	second, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-b",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"sbx-2"},
	})
	if err != nil || second.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_ALLOWED {
		t.Fatalf("second acquire failed: resp=%+v err=%v", second, err)
	}

	// 3rd concurrent launch is rejected while both reservations are held.
	third, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"sbx-3"},
	})
	if err != nil {
		t.Fatalf("third acquire failed: %v", err)
	}
	if third.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_LIMIT_EXCEEDED {
		t.Fatalf("expected LIMIT_EXCEEDED, got %v", third.GetStatus())
	}

	// Rolling back `second` frees a slot; committing `first` retains its active slot.
	_, err = service.ReleaseTeamSandboxQuota(ctx, &schedulerv1.ReleaseTeamSandboxQuotaRequest{
		NodeId:        "node-a",
		ReservationId: first.GetReservationId(),
		Committed:     true,
		TeamId:        2,
		SandboxIds:    []string{"sbx-1"},
	})
	if err != nil {
		t.Fatalf("commit release failed: %v", err)
	}
	_, err = service.ReleaseTeamSandboxQuota(ctx, &schedulerv1.ReleaseTeamSandboxQuotaRequest{
		NodeId:        "node-b",
		ReservationId: second.GetReservationId(),
		Committed:     false,
		TeamId:        2,
		SandboxIds:    []string{"sbx-2"},
	})
	if err != nil {
		t.Fatalf("rollback release failed: %v", err)
	}

	retryThird, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-b",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"sbx-3"},
	})
	if err != nil || retryThird.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_ALLOWED {
		t.Fatalf("expected ALLOWED after rollback, got resp=%+v err=%v", retryThird, err)
	}

	// Fork requesting `count >= limit` is INVALID_REQUEST (400), whereas `count < limit`
	// when slots are full is LIMIT_EXCEEDED (429).
	badFork, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"fork-1", "fork-2"},
		IsFork:     true,
	})
	if err != nil || badFork.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_INVALID_REQUEST {
		t.Fatalf("expected INVALID_REQUEST for count>=limit fork, got resp=%+v err=%v", badFork, err)
	}
	busyFork, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"fork-1"},
		IsFork:     true,
	})
	if err != nil || busyFork.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_LIMIT_EXCEEDED {
		t.Fatalf("expected LIMIT_EXCEEDED for busy fork, got resp=%+v err=%v", busyFork, err)
	}
}

func TestTeamQuotaHeartbeatEventDedupAndNodeUnregister(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{
		{ID: "node-a", Endpoint: "http://node-a"},
		{ID: "node-b", Endpoint: "http://node-b"},
	}, defaultObservedReportTTL)
	service := NewService(
		zap.NewNop(),
		registry,
		NewStrategy("round_robin"),
		NewInMemoryBindingStore(defaultObservedReportTTL),
	)
	ctx := t.Context()

	// Reserve `sbx-1` on node-a, then report `sbx-1` via Heartbeat before Release:
	// deduplication by sandbox ID must keep team 2's count at 1, not 2.
	acq, err := service.AcquireTeamSandboxQuota(ctx, &schedulerv1.AcquireTeamSandboxQuotaRequest{
		NodeId:     "node-a",
		TeamId:     2,
		HasLimit:   true,
		Limit:      2,
		SandboxIds: []string{"sbx-1"},
	})
	if err != nil || acq.GetStatus() != schedulerv1.TeamSandboxQuotaStatus_TEAM_SANDBOX_QUOTA_STATUS_ALLOWED {
		t.Fatalf("acquire failed: resp=%+v err=%v", acq, err)
	}
	_, err = service.Heartbeat(ctx, &schedulerv1.HeartbeatRequest{
		NodeId:                 "node-a",
		ClusterId:              "cluster-1",
		ServiceInstanceId:      "svc-a",
		Snapshot:               &schedulerv1.NodeSnapshot{Status: schedulerv1.NodeStatus_NODE_STATUS_READY},
		HasActiveTeamSandboxes: true,
		ActiveTeamSandboxes: []*schedulerv1.ActiveTeamSandbox{
			{SandboxId: "sbx-1", TeamId: 2},
		},
	})
	if err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}

	counts, err := service.GetTeamSandboxCounts(ctx, &schedulerv1.GetTeamSandboxCountsRequest{})
	if err != nil {
		t.Fatalf("GetTeamSandboxCounts failed: %v", err)
	}
	if got := counts.GetCounts()[2]; got != 1 {
		t.Fatalf("expected deduplicated count 1, got %d", got)
	}

	// Report events on node-b: template_builder is ignored, user CREATE counts, PAUSE removes.
	registerObservedNodeForTest(t, service, "node-b", "svc-b")
	_, err = service.ReportSandboxEvent(ctx, &schedulerv1.ReportSandboxEventRequest{
		NodeId: "node-b",
		Events: []*schedulerv1.SandboxEvent{
			{
				SandboxId:       "builder-1",
				EventType:       schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_CREATE,
				TeamId:          2,
				TemplateBuilder: true,
			},
			{
				SandboxId: "sbx-2",
				EventType: schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_CREATE,
				TeamId:    2,
			},
		},
	})
	if err != nil {
		t.Fatalf("ReportSandboxEvent create failed: %v", err)
	}
	counts, _ = service.GetTeamSandboxCounts(ctx, &schedulerv1.GetTeamSandboxCountsRequest{})
	if got := counts.GetCounts()[2]; got != 2 {
		t.Fatalf("expected count 2 after node-b CREATE, got %d", got)
	}

	_, err = service.ReportSandboxEvent(ctx, &schedulerv1.ReportSandboxEventRequest{
		NodeId: "node-b",
		Events: []*schedulerv1.SandboxEvent{
			{
				SandboxId: "sbx-2",
				EventType: schedulerv1.SandboxEventType_SANDBOX_EVENT_TYPE_PAUSE,
				TeamId:    2,
			},
		},
	})
	if err != nil {
		t.Fatalf("ReportSandboxEvent pause failed: %v", err)
	}
	counts, _ = service.GetTeamSandboxCounts(ctx, &schedulerv1.GetTeamSandboxCountsRequest{})
	if got := counts.GetCounts()[2]; got != 1 {
		t.Fatalf("expected count 1 after PAUSE, got %d", got)
	}

	// Unregistering node-a immediately releases its active sandboxes and reservations.
	_, err = service.UnregisterNode(ctx, &schedulerv1.UnregisterNodeRequest{
		NodeId:            "node-a",
		ServiceInstanceId: "svc-a",
	})
	if err != nil {
		t.Fatalf("UnregisterNode failed: %v", err)
	}
	counts, _ = service.GetTeamSandboxCounts(ctx, &schedulerv1.GetTeamSandboxCountsRequest{})
	if got := counts.GetCounts()[2]; got != 0 {
		t.Fatalf("expected count 0 after UnregisterNode, got %d", got)
	}
}

func TestInMemoryRateLimiterGCRAAndFanoutDedup(t *testing.T) {
	limiter := NewInMemoryRateLimiter()
	ctx := context.Background()
	base := time.Unix(1_700_000_000, 0)

	// Two node sub-requests carrying the same Gateway fan-out dedup key consume 1 token.
	reqFanout := &schedulerv1.CheckRateLimitRequest{
		TeamId:     2,
		Method:     "GET",
		Route:      "/sandboxes",
		RatePerSec: 2,
		DedupKey:   "0123456789abcdef0123456789abcdef",
	}
	first, err := limiter.Check(ctx, reqFanout, base)
	if err != nil || !first.GetAllowed() || first.GetRemaining() != 1 {
		t.Fatalf("unexpected first fanout decision: %+v err=%v", first, err)
	}
	dup, err := limiter.Check(ctx, reqFanout, base.Add(5*time.Millisecond))
	if err != nil || !dup.GetAllowed() || dup.GetRemaining() != 1 {
		t.Fatalf("expected fanout dedup to return cached decision, got %+v err=%v", dup, err)
	}

	// Second distinct request consumes the remaining burst token.
	reqDirect := &schedulerv1.CheckRateLimitRequest{
		TeamId:     2,
		Method:     "GET",
		Route:      "/sandboxes",
		RatePerSec: 2,
	}
	second, err := limiter.Check(ctx, reqDirect, base.Add(10*time.Millisecond))
	if err != nil || !second.GetAllowed() || second.GetRemaining() != 0 {
		t.Fatalf("unexpected second decision: %+v err=%v", second, err)
	}

	// Third distinct request within the burst window is rejected with Retry-After = 1s.
	third, err := limiter.Check(ctx, reqDirect, base.Add(20*time.Millisecond))
	if err != nil || third.GetAllowed() || third.GetRetryAfterSecs() != 1 {
		t.Fatalf("expected rate-limited decision, got %+v err=%v", third, err)
	}

	// Different route has an independent bucket.
	otherRoute, err := limiter.Check(ctx, &schedulerv1.CheckRateLimitRequest{
		TeamId:     2,
		Method:     "GET",
		Route:      "/volumes",
		RatePerSec: 2,
	}, base.Add(20*time.Millisecond))
	if err != nil || !otherRoute.GetAllowed() || otherRoute.GetRemaining() != 1 {
		t.Fatalf("expected independent per-route bucket, got %+v err=%v", otherRoute, err)
	}

	// Advancing by 500ms (= 1s / 2 rps) replenishes 1 token on `/sandboxes`.
	replenished, err := limiter.Check(ctx, reqDirect, base.Add(510*time.Millisecond))
	if err != nil || !replenished.GetAllowed() {
		t.Fatalf("expected replenished token after 500ms, got %+v err=%v", replenished, err)
	}
}
