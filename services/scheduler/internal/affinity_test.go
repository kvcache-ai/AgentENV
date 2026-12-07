package scheduler

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func affinityScheduleRequest(metadata map[string]string, cold bool) *schedulerv1.ScheduleRequest {
	hint := &schedulerv1.ScheduleRequestHint{
		Kind: &schedulerv1.ScheduleRequestHint_NewSandbox{
			NewSandbox: &schedulerv1.NewSandboxHint{Metadata: metadata},
		},
	}
	if cold {
		hint.Kind = &schedulerv1.ScheduleRequestHint_NewColdSandbox{
			NewColdSandbox: &schedulerv1.NewColdSandboxHint{Metadata: metadata},
		}
	}
	return &schedulerv1.ScheduleRequest{Hint: hint}
}

func TestScheduleWithLabelAffinity(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	registry.SetWithLabels(
		[]Node{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}},
		[]Node{{ID: "draining"}},
		map[string]map[string]string{
			"a":        {"pool": "gpu", "arch": "arm64"},
			"b":        {"pool": "gpu", "arch": "amd64"},
			"c":        {"pool": ""},
			"draining": {"pool": "draining"},
		},
	)
	for _, strategy := range []string{"round_robin", "random"} {
		t.Run(strategy, func(t *testing.T) {
			limit := uint32(1)
			svc := NewService(nil, registry, NewStrategy(strategy), NewInMemoryBindingStore(defaultBindingTTL),
				WithAffinityLabelKeys([]string{"pool", "arch"}),
				WithNodeResourceLimit(&config.NodeResourceLimit{MaxSandboxCount: &limit}),
			)
			registerObservedNodeForTest(t, svc, "b", "b-instance")
			for _, tc := range []struct {
				name     string
				metadata map[string]string
				cold     bool
				wantIDs  []string
			}{
				{"two keys", map[string]string{"pool": "gpu", "arch": "arm64", "job": "test"}, false, []string{"a"}},
				{"cold create", map[string]string{"pool": "gpu"}, true, []string{"a"}},
				{"empty value", map[string]string{"pool": ""}, false, []string{"c"}},
				{"unknown group", map[string]string{"pool": "GPU"}, false, []string{"a", "c", "d"}},
				{"no complete match", map[string]string{"pool": "", "arch": "arm64"}, false, []string{"a", "c", "d"}},
				{"at capacity", map[string]string{"pool": "gpu", "arch": "amd64"}, false, []string{"a", "c", "d"}},
				{"draining group", map[string]string{"pool": "draining"}, false, []string{"a", "c", "d"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resp, err := svc.Schedule(context.Background(), affinityScheduleRequest(tc.metadata, tc.cold))
					if err != nil || !slices.Contains(tc.wantIDs, resp.GetNode().GetNodeId()) {
						t.Fatalf("Schedule() = %v, %v; want one of %v", resp, err, tc.wantIDs)
					}
				})
			}
		})
	}
}

func TestAffinityRoundRobinGroupsAreIndependent(t *testing.T) {
	ctx := context.Background()
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	registry.SetWithLabels(
		[]Node{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}}, nil,
		map[string]map[string]string{
			"a": {"pool": "one"}, "b": {"pool": "one"}, "c": {"pool": "two"}, "d": {"pool": "two"},
		},
	)
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil, WithAffinityLabelKeys([]string{"pool"}))
	for _, tc := range []struct {
		pool string
		id   string
	}{
		{"one", "a"}, {"two", "c"}, {"", "a"},
		{"two", "d"}, {"one", "b"}, {"missing", "b"},
		{"two", "c"}, {"", "c"}, {"one", "a"}, {"", "d"},
	} {
		metadata := map[string]string{"job": "ignored"}
		if tc.pool != "" {
			metadata["pool"] = tc.pool
		}
		resp, err := svc.Schedule(ctx, affinityScheduleRequest(metadata, false))
		if err != nil || resp.GetNode().GetNodeId() != tc.id {
			t.Fatalf("pool %q: Schedule() = %v, %v; want node %s", tc.pool, resp, err, tc.id)
		}
	}
	for i := 0; i < maxAffinityRoundRobinGroups; i++ {
		req := affinityScheduleRequest(map[string]string{"pool": strconv.Itoa(i)}, false)
		if _, err := svc.Schedule(ctx, req); err != nil {
			t.Fatalf("fallback failed: %v", err)
		}
	}
	if got := svc.affinity.roundRobinGroups.Len(); got != 2 {
		t.Fatalf("cached groups = %d; want 2 successful groups", got)
	}
}

func TestAffinityWithoutMetadataUsesDefaultPlacement(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "default"}}, defaultObservedReportTTL)
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil, WithAffinityLabelKeys([]string{"pool"}))
	for _, req := range []*schedulerv1.ScheduleRequest{
		{},
		affinityScheduleRequest(nil, false),
		affinityScheduleRequest(nil, true),
		affinityScheduleRequest(map[string]string{"job": "ignored"}, false),
	} {
		resp, err := svc.Schedule(context.Background(), req)
		if err != nil || resp.GetNode().GetNodeId() != "default" {
			t.Fatalf("Schedule(%v) = %v, %v; want default node", req, resp, err)
		}
	}
}

func TestAffinityFallbackRespectsLeadershipRecovery(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	preferred := Node{ID: "preferred"}
	fallback := Node{ID: "fallback"}
	labels := map[string]map[string]string{"preferred": {"pool": "gpu"}}
	registry.SetWithLabels([]Node{preferred, fallback}, nil, labels)
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil,
		WithAffinityLabelKeys([]string{"pool"}),
		WithLeadership(acquiredLeadershipSnapshot(30*time.Second, time.Now(), preferred.ID)),
	)
	req := affinityScheduleRequest(map[string]string{"pool": "gpu"}, false)
	resp, err := svc.Schedule(context.Background(), req)
	if err != nil || resp.GetNode().GetNodeId() != fallback.ID {
		t.Fatalf("Schedule() = %v, %v; want fallback node", resp, err)
	}
	registry.SetWithLabels([]Node{preferred}, nil, labels)
	if _, err := svc.Schedule(context.Background(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("Schedule() with no eligible nodes: got %v; want Unavailable", err)
	}
}
