package scheduler

import (
	"context"
	"crypto/rand"
	"net/http"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxFanoutPolicies = 10_000
	fanoutPolicyTTL   = 5 * time.Second
	fanoutRefreshTTL  = 3 * time.Second
)

// A policy is shared by all three list endpoints. Their GCRA buckets remain
// separate, and are shared with node-direct requests through CheckRateLimit.
type fanoutPolicyCache struct {
	mu      sync.Mutex
	entries map[int64]*fanoutPolicy
}

type fanoutPolicy struct {
	rate      uint64 // zero means explicitly unlimited
	requested time.Time
	expires   time.Time
	refreshID string
	ready     chan struct{} // non-nil while one gateway fetches the policy
}

// AdmitFanout asks one gateway to fetch the policy on a miss. Other gateways
// wait for that lookup, then each spends its own token. A lost refresh expires
// without ever granting access or charging the team.
func (s *Service) AdmitFanout(ctx context.Context, req *schedulerv1.AdmitFanoutRequest) (*schedulerv1.AdmitFanoutResponse, error) {
	if req.GetTeamId() <= 0 || req.GetMethod() != http.MethodGet {
		return nil, status.Error(codes.InvalidArgument, "fan-out requires a team and GET")
	}
	switch req.GetRoute() {
	case "/sandboxes", "/v2/sandboxes", "/sandboxes/metrics":
	default:
		return nil, status.Error(codes.InvalidArgument, "invalid fan-out route")
	}

	rate, refreshID, err := s.fanoutPolicies.resolve(ctx, req.TeamId, req.Policy, s.now)
	if err != nil {
		return nil, err
	}
	if refreshID != "" {
		return &schedulerv1.AdmitFanoutResponse{
			Result: &schedulerv1.AdmitFanoutResponse_NeedPolicy{NeedPolicy: refreshID},
		}, nil
	}
	decision := &schedulerv1.CheckRateLimitResponse{Allowed: true}
	if rate != 0 {
		// The gateway sends only one chargeable request. Do not allocate a
		// per-request dedup entry, particularly for rejected traffic.
		decision, err = s.CheckRateLimit(ctx, &schedulerv1.CheckRateLimitRequest{
			TeamId: req.TeamId, Method: req.Method, Route: req.Route, RatePerSec: rate,
		})
		if err != nil {
			return nil, err
		}
	}
	return &schedulerv1.AdmitFanoutResponse{
		Result: &schedulerv1.AdmitFanoutResponse_Decision{Decision: decision},
	}, nil
}

func (c *fanoutPolicyCache) resolve(ctx context.Context, teamID int64, policy *schedulerv1.FanoutPolicy, now func() time.Time) (uint64, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := now()
	entry := c.entries[teamID]
	if policy != nil {
		if entry == nil || entry.ready == nil || policy.RefreshId != entry.refreshID || !t.Before(entry.expires) {
			return 0, "", status.Error(codes.FailedPrecondition, "stale fan-out policy refresh")
		}
		if policy.ValidForMs == 0 || policy.ValidForMs > uint64(fanoutPolicyTTL.Milliseconds()) ||
			(policy.RatePerSec != nil && policy.GetRatePerSec() == 0) {
			return 0, "", status.Error(codes.InvalidArgument, "invalid fan-out policy")
		}
		// Start the remaining lifetime at the initial miss to include network
		// time without comparing clocks on different hosts.
		expires := entry.requested.Add(time.Duration(policy.ValidForMs) * time.Millisecond)
		if !t.Before(expires) {
			return 0, "", status.Error(codes.Unavailable, "expired fan-out policy")
		}
		entry.rate, entry.expires = policy.GetRatePerSec(), expires
		close(entry.ready)
		entry.ready = nil
		entry.refreshID = ""
		return entry.rate, "", nil
	}
	if entry == nil || !t.Before(entry.expires) {
		if c.entries == nil {
			c.entries = make(map[int64]*fanoutPolicy)
		}
		if entry == nil && len(c.entries) >= maxFanoutPolicies {
			// Evict a disposable policy, never an active refresh.
			for id, cached := range c.entries {
				if cached.ready == nil || !t.Before(cached.expires) {
					delete(c.entries, id)
					break
				}
			}
			if len(c.entries) >= maxFanoutPolicies {
				return 0, "", status.Error(codes.Unavailable, "too many pending fan-out policies")
			}
		}
		entry = &fanoutPolicy{
			requested: t, expires: t.Add(fanoutRefreshTTL),
			refreshID: rand.Text(), ready: make(chan struct{}),
		}
		c.entries[teamID] = entry
		return 0, entry.refreshID, nil
	}
	if entry.ready != nil {
		ready, timeout := entry.ready, entry.expires.Sub(t)
		c.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-ready:
		case <-time.After(timeout):
		}
		c.mu.Lock()
		if err := ctx.Err(); err != nil {
			return 0, "", status.FromContextError(err).Err()
		}
		if entry.ready != nil || !now().Before(entry.expires) {
			return 0, "", status.Error(codes.Unavailable, "fan-out policy refresh timed out")
		}
	}
	return entry.rate, "", nil
}
