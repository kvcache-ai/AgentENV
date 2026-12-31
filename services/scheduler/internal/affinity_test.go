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
	for _, mode := range []struct {
		name     string
		strategy string
		strict   bool
	}{
		{"round_robin", "round_robin", false},
		{"random", "random", false},
		{"strict round_robin", "round_robin", true},
		{"strict random", "random", true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			limit := uint32(1)
			svc := NewService(nil, registry, NewStrategy(mode.strategy), NewInMemoryBindingStore(defaultBindingTTL),
				WithAffinityLabelKeys([]string{"pool", "arch"}),
				WithAffinityStrict(mode.strict),
				WithNodeResourceLimit(&config.NodeResourceLimit{MaxSandboxCount: &limit}),
			)
			registerObservedNodeForTest(t, svc, "b", "b-instance")
			for _, tc := range []struct {
				name     string
				metadata map[string]string
				cold     bool
				wantIDs  []string
				fallback bool
			}{
				{"two keys", map[string]string{"pool": "gpu", "arch": "arm64", "job": "test"}, false, []string{"a"}, false},
				{"cold create", map[string]string{"pool": "gpu"}, true, []string{"a"}, false},
				{"empty value", map[string]string{"pool": ""}, false, []string{"c"}, false},
				{"unknown group", map[string]string{"pool": "GPU"}, false, []string{"a", "c", "d"}, true},
				{"cold unknown group", map[string]string{"pool": "GPU"}, true, []string{"a", "c", "d"}, true},
				{"no complete match", map[string]string{"pool": "", "arch": "arm64"}, false, []string{"a", "c", "d"}, true},
				{"at capacity", map[string]string{"pool": "gpu", "arch": "amd64"}, false, []string{"a", "c", "d"}, true},
				{"draining group", map[string]string{"pool": "draining"}, false, []string{"a", "c", "d"}, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resp, err := svc.Schedule(context.Background(), affinityScheduleRequest(tc.metadata, tc.cold))
					if mode.strict && tc.fallback {
						if resp != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "no eligible nodes match label affinity" {
							t.Fatalf("Schedule() = %v, %v; want label affinity Unavailable error", resp, err)
						}
						return
					}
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
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil,
		WithAffinityStrict(true),
		WithAffinityLabelKeys([]string{"pool"}),
	)
	for _, req := range []*schedulerv1.ScheduleRequest{
		{},
		affinityScheduleRequest(nil, false),
		affinityScheduleRequest(nil, true),
		affinityScheduleRequest(map[string]string{"job": "ignored"}, false),
		affinityScheduleRequest(map[string]string{"job": "ignored"}, true),
	} {
		resp, err := svc.Schedule(context.Background(), req)
		if err != nil || resp.GetNode().GetNodeId() != "default" {
			t.Fatalf("Schedule(%v) = %v, %v; want default node", req, resp, err)
		}
	}
}

func TestStrictAffinityWithoutKeysUsesDefaultPlacement(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "default"}}, defaultObservedReportTTL)
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil,
		WithAffinityLabelKeys(nil),
		WithAffinityStrict(true),
	)
	resp, err := svc.Schedule(context.Background(), affinityScheduleRequest(map[string]string{"pool": "gpu"}, false))
	if err != nil || resp.GetNode().GetNodeId() != "default" {
		t.Fatalf("Schedule() = %v, %v; want default node", resp, err)
	}
}

func TestStrictAffinitySandboxAgnosticUsesDefaultPlacement(t *testing.T) {
	registry := NewAtomicNodeRegistry([]Node{{ID: "default"}}, defaultObservedReportTTL)
	svc := NewService(nil, registry, NewStrategy("round_robin"), nil,
		WithAffinityLabelKeys([]string{"pool"}),
		WithAffinityStrict(true),
	)
	req := affinityScheduleRequest(map[string]string{"pool": "gpu"}, false)
	req.SandboxAgnostic = true
	resp, err := svc.Schedule(context.Background(), req)
	if err != nil || resp.GetNode().GetNodeId() != "default" {
		t.Fatalf("Schedule() = %v, %v; want default node", resp, err)
	}
}

func TestStrictAffinityRespectsLeadershipRecovery(t *testing.T) {
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	preferred := Node{ID: "preferred"}
	fallback := Node{ID: "fallback"}
	registry.SetWithLabels([]Node{preferred, fallback}, nil,
		map[string]map[string]string{preferred.ID: {"pool": "gpu"}},
	)
	svc := NewService(nil, registry, NewStrategy("round_robin"), NewInMemoryBindingStore(defaultBindingTTL),
		WithAffinityLabelKeys([]string{"pool"}),
		WithAffinityStrict(true),
		WithLeadership(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{}, preferred.ID)),
	)
	req := affinityScheduleRequest(map[string]string{"pool": "gpu"}, false)
	resp, err := svc.Schedule(context.Background(), req)
	if resp != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "no eligible nodes match label affinity" {
		t.Fatalf("Schedule() = %v, %v; want label affinity Unavailable error", resp, err)
	}
	registerObservedNodeForTest(t, svc, preferred.ID, "preferred-instance")
	resp, err = svc.Schedule(context.Background(), req)
	if err != nil || resp.GetNode().GetNodeId() != preferred.ID {
		t.Fatalf("Schedule() after observation = %v, %v; want preferred node", resp, err)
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
		WithLeadership(acquiredLeadershipSnapshot(30*time.Second, time.Now(), FenceToken{}, preferred.ID)),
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
