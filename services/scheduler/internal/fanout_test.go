package scheduler

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdmitFanoutSharesBucketWithDirectRequests(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	s := NewService(nil, nil, nil, nil, WithClock(func() time.Time { return now }))
	ctx := t.Context()
	req := &schedulerv1.AdmitFanoutRequest{TeamId: 2, Method: "GET", Route: "/sandboxes"}
	miss, err := s.AdmitFanout(ctx, req)
	if err != nil || miss.GetNeedPolicy() == "" || miss.GetDecision() != nil {
		t.Fatalf("first admission: %v, %v", miss, err)
	}
	rate := uint64(2)
	now = now.Add(100 * time.Millisecond)
	req.Policy = &schedulerv1.FanoutPolicy{RefreshId: miss.GetNeedPolicy(), RatePerSec: &rate, ValidForMs: 1500}
	first, err := s.AdmitFanout(ctx, req)
	if err != nil || !first.GetDecision().GetAllowed() || first.GetDecision().GetRemaining() != 1 {
		t.Fatalf("refresh should charge once: %v, %v", first, err)
	}
	if _, err := s.AdmitFanout(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("duplicated refresh: %v", err)
	}
	req.Policy = nil
	direct, err := s.CheckRateLimit(ctx, &schedulerv1.CheckRateLimitRequest{TeamId: 2, Method: "GET", Route: "/sandboxes", RatePerSec: rate})
	if err != nil || !direct.GetAllowed() || direct.GetRemaining() != 0 {
		t.Fatalf("direct request failed: %v, %v", direct, err)
	}
	denied, err := s.AdmitFanout(ctx, req)
	if err != nil || denied.GetDecision().GetAllowed() || denied.GetDecision().GetRetryAfterSecs() != 1 {
		t.Fatalf("expected denial: %v, %v", denied, err)
	}
	if len(s.rateLimiter.(*gcraLimiter).store.(*memoryBucketStore).dedup) != 0 {
		t.Fatal("fan-out admission retained a dedup record")
	}
	req.Route = "/v2/sandboxes"
	other, err := s.AdmitFanout(ctx, req)
	if err != nil || !other.GetDecision().GetAllowed() || other.GetDecision().GetRemaining() != 1 {
		t.Fatalf("expected shared policy but independent route bucket: %v, %v", other, err)
	}
	// The 100ms the gateway spent fetching the policy counts against its TTL.
	now = now.Add(1400 * time.Millisecond)
	expired, err := s.AdmitFanout(ctx, req)
	if err != nil || expired.GetNeedPolicy() == "" {
		t.Fatalf("stale policy used: %v, %v", expired, err)
	}
	req.Policy = &schedulerv1.FanoutPolicy{RefreshId: expired.GetNeedPolicy(), ValidForMs: 5000}
	unlimited, err := s.AdmitFanout(ctx, req)
	if err != nil || !unlimited.GetDecision().GetAllowed() || unlimited.GetDecision().GetLimit() != 0 {
		t.Fatalf("explicit null: %v, %v", unlimited, err)
	}
	req.Policy = nil
	req.TeamId = 3
	otherTeam, err := s.AdmitFanout(ctx, req)
	if err != nil || otherTeam.GetNeedPolicy() == "" {
		t.Fatalf("policy crossed team boundary: %v, %v", otherTeam, err)
	}
	req.Route = "/volumes"
	if _, err := s.AdmitFanout(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unexpected route accepted: %v", err)
	}
}

func TestAdmitFanoutCoalescesRefreshButChargesEachRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewService(nil, nil, nil, nil)
		request := func() *schedulerv1.AdmitFanoutRequest {
			return &schedulerv1.AdmitFanoutRequest{TeamId: 7, Method: "GET", Route: "/sandboxes/metrics"}
		}
		miss, err := s.AdmitFanout(t.Context(), request())
		if err != nil || miss.GetNeedPolicy() == "" {
			t.Fatalf("expected cache miss: %v, %v", miss, err)
		}
		const waiters = 12
		results := make(chan bool, waiters+1)
		check := func(req *schedulerv1.AdmitFanoutRequest) {
			resp, err := s.AdmitFanout(t.Context(), req)
			if err != nil || resp.GetDecision() == nil {
				t.Errorf("expected decision: %v, %v", resp, err)
			}
			results <- resp.GetDecision().GetAllowed()
		}
		for range waiters {
			go check(request())
		}
		synctest.Wait()
		if len(results) != 0 {
			t.Fatal("requests did not wait for the single outstanding refresh")
		}
		rate := uint64(3)
		req := request()
		req.Policy = &schedulerv1.FanoutPolicy{RefreshId: miss.GetNeedPolicy(), RatePerSec: &rate, ValidForMs: 5000}
		check(req)
		allowed := 0
		for range waiters + 1 {
			if <-results {
				allowed++
			}
		}
		if allowed != int(rate) {
			t.Fatalf("got %d admissions, want %d", allowed, rate)
		}
	})
}

func TestAdmitFanoutLostRefreshIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewService(nil, nil, nil, nil)
		req := &schedulerv1.AdmitFanoutRequest{TeamId: 1, Method: "GET", Route: "/sandboxes"}
		first, err := s.AdmitFanout(t.Context(), req)
		if err != nil || first.GetNeedPolicy() == "" {
			t.Fatalf("missing refresh: %v, %v", first, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.AdmitFanout(ctx, req); status.Code(err) != codes.Canceled {
			t.Fatalf("canceled waiter: %v", err)
		}
		if _, err := s.AdmitFanout(t.Context(), req); status.Code(err) != codes.Unavailable {
			t.Fatalf("abandoned refresh: %v", err)
		}
		second, err := s.AdmitFanout(t.Context(), req)
		if err != nil || second.GetNeedPolicy() == "" || second.GetNeedPolicy() == first.GetNeedPolicy() {
			t.Fatalf("expected new refresh: %v %v", second, err)
		}
		req.Policy = &schedulerv1.FanoutPolicy{RefreshId: first.GetNeedPolicy(), ValidForMs: 5000}
		if _, err := s.AdmitFanout(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("late refresh accepted: %v", err)
		}
	})
}

func TestRedisRateLimiterPreservesUnixMicroseconds(t *testing.T) {
	store := newRedisBindingStoreForTest(t, time.Minute)
	client := store.Client()
	limiter := NewRedisRateLimiter(client)
	ctx := t.Context()
	const route = "/sandboxes"
	key := defaultRedisRateLimitPrefix + ":tat:" + rateLimitBucketKey(2, "GET", route)
	now, err := client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	// A partially spent bucket makes the next TAT deterministic despite
	// Redis TIME. Lua tostring used to round both 40us steps back to base.
	base := now.Add(500*time.Millisecond).UnixMicro() / 100 * 100
	if err := client.Set(ctx, key, base, 2*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	req := &schedulerv1.CheckRateLimitRequest{TeamId: 2, Method: "GET", Route: route, RatePerSec: 25_000}
	for i, step := range []int64{40, 40, 80} {
		if i < 2 {
			req.DedupKey = "legacy"
		} else {
			req.DedupKey = ""
		}
		d, err := limiter.Check(ctx, req, now)
		if err != nil || !d.GetAllowed() {
			t.Fatalf("check %d: %v, %v", i, d, err)
		}
		if got, err := client.Get(ctx, key).Result(); err != nil || got != strconv.FormatInt(base+step, 10) {
			t.Fatalf("check %d: stored TAT = %q, want %d (err %v)", i, got, base+step, err)
		}
	}
	if err := client.Set(ctx, key, now.Add(2*time.Second).UnixMicro(), 2*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	d, err := limiter.Check(ctx, req, now)
	if err != nil || d.GetAllowed() || d.GetRetryAfterSecs() == 0 {
		t.Fatalf("expected rejection: %v, %v", d, err)
	}
}
