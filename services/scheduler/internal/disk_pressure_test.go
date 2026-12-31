package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func diskLimits() *config.NodeResourceLimit {
	return &config.NodeResourceLimit{
		DiskMountPoints:    []string{"/workspace", "/cache"},
		MaxDiskUsedPercent: uint32Ptr(80), ResumeDiskUsedPercent: uint32Ptr(70),
	}
}

func disk(mount string, used uint64) *schedulerv1.DiskMetric {
	return &schedulerv1.DiskMetric{MountPoint: mount, UsedBytes: used, TotalBytes: 1000}
}

func TestDiskPressurePerMount(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	registry := NewAtomicNodeRegistry([]Node{{ID: "a"}}, time.Minute)
	svc := NewService(zap.New(core), registry, NewRandomStrategy(), NewInMemoryBindingStore(time.Minute), WithNodeResourceLimit(diskLimits()))
	now := time.Now()
	report := func(disks ...*schedulerv1.DiskMetric) {
		t.Helper()
		now = now.Add(time.Second)
		req := heartbeatFor("a", "inst", "existing")
		req.Snapshot = &schedulerv1.NodeSnapshot{Disks: disks, ReportedAtUnixMs: now.UnixMilli()}
		if _, err := svc.ingestNodeReport(req, time.Time{}, now); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want bool) {
		t.Helper()
		if got := registry.SchedulingSnapshot("a").DiskPressure; got != want {
			t.Fatalf("DiskPressure = %t, want %t", got, want)
		}
	}
	report(disk("/workspace", 750), disk("/cache", 750), disk("/workspace/env", 999), disk("/", 999))
	check(false)
	// The high sample and subsequent drop can both precede the first Schedule.
	report(disk("/workspace", 800))
	report(disk("/workspace", 750), disk("/cache", 750))
	check(true)
	report(disk("/workspace", 701))
	check(true)
	report(disk("/workspace", 700), disk("/cache", 750))
	check(false)
	report(disk("/workspace", 850), disk("/cache", 800))
	report(disk("/workspace", 650))
	check(true)
	report(nil, &schedulerv1.DiskMetric{MountPoint: "/cache"}, disk("/cache", 1001))
	check(true)
	report(disk("/workspace", 750), disk("/cache", 700))
	check(false)
	if got := logs.FilterMessage("scheduler disk pressure changed").Len(); got != 5 {
		t.Fatalf("got %d transitions, want 5", got)
	}
}

func TestDiskPressureFreshness(t *testing.T) {
	now := time.Now()
	registry := NewAtomicNodeRegistry([]Node{{ID: "a"}}, 30*time.Second)
	svc := NewService(nil, registry, NewRandomStrategy(), NewInMemoryBindingStore(time.Minute), WithNodeResourceLimit(diskLimits()))
	send := func(sample, pull, received time.Time, used uint64, want bool) {
		t.Helper()
		req := heartbeatFor("a", "inst")
		req.Snapshot = &schedulerv1.NodeSnapshot{
			Disks: []*schedulerv1.DiskMetric{disk("/workspace", used)}, ReportedAtUnixMs: sample.UnixMilli(),
		}
		if _, err := svc.ingestNodeReport(req, pull, received); err != nil {
			t.Fatal(err)
		}
		if got := registry.SchedulingSnapshot("a").DiskPressure; got != want {
			t.Fatalf("DiskPressure = %t, want %t", got, want)
		}
	}
	zero := time.Time{}
	send(now, zero, now, 850, true)
	later := now.Add(time.Second)
	send(later, now.Add(-time.Second), later, 600, true) // slow pull
	send(now.Add(-time.Second), zero, later, 600, true)  // older heartbeat
	send(now, zero, later, 600, true)                    // duplicate timestamp
	send(time.UnixMilli(0), zero, later, 600, true)      // missing timestamp
	send(later, zero, later.Add(time.Minute), 600, true) // expired
	end := later.Add(3 * time.Minute)
	send(end, end.Add(-time.Minute), end, 600, true) // expired pull with a new decode timestamp
	send(end.Add(time.Second), zero, end.Add(time.Second), 700, false)
}

func TestDiskPressureClockSkew(t *testing.T) {
	svc, registry, _ := newTestService(t, []string{"a"})
	WithNodeResourceLimit(diskLimits())(svc)
	start := time.Unix(1800000000, 0)
	// The runtime clock lags the scheduler by 15s, within the 30s report TTL.
	for _, step := range []struct {
		received, runtime int
		pull              bool
		used              uint64
		want              bool
	}{
		{0, 0, true, 600, false},
		{5, -10, false, 850, true}, // A fresh heartbeat must see the crossing.
		{10, -5, false, 750, true},
		{11, -11, false, 600, true}, // An older heartbeat cannot clear it.
		{20, 5, false, 750, true},
		{25, 10, false, 700, false},
		{30, 30, true, 850, true},
		{35, 20, false, 650, false}, // Recovery also works across sources.
	} {
		now := start.Add(time.Duration(step.received) * time.Second)
		var fetchedAt time.Time
		if step.pull {
			fetchedAt = now
		}
		req := heartbeatFor("a", "inst")
		req.Snapshot = &schedulerv1.NodeSnapshot{
			ReportedAtUnixMs: start.Add(time.Duration(step.runtime) * time.Second).UnixMilli(),
			Disks:            []*schedulerv1.DiskMetric{disk("/workspace", step.used)},
		}
		if _, err := svc.ingestNodeReport(req, fetchedAt, now); err != nil {
			t.Fatal(err)
		}
		if got := registry.SchedulingSnapshot("a").DiskPressure; got != step.want {
			t.Errorf("at +%ds: pressure = %t, want %t", step.received, got, step.want)
		}
	}
}

func TestDiskPressureIncompleteOption(t *testing.T) {
	// Direct service options bypass LoadScheduler's validation.
	for _, limit := range []*config.NodeResourceLimit{
		{DiskMountPoints: []string{"/workspace"}, MaxDiskUsedPercent: uint32Ptr(80)},
		{DiskMountPoints: []string{"/workspace"}, ResumeDiskUsedPercent: uint32Ptr(70)},
	} {
		registry := NewAtomicNodeRegistry([]Node{{ID: "a"}}, time.Minute)
		svc := NewService(nil, registry, NewRandomStrategy(), NewInMemoryBindingStore(time.Minute), WithNodeResourceLimit(limit))
		req := heartbeatFor("a", "inst")
		req.Snapshot = &schedulerv1.NodeSnapshot{
			ReportedAtUnixMs: time.Now().UnixMilli(),
			Disks:            []*schedulerv1.DiskMetric{disk("/workspace", 900)},
		}
		if _, err := svc.Heartbeat(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if registry.SchedulingSnapshot("a").DiskPressure {
			t.Error("incomplete disk policy applied")
		}
	}
}

func TestDiskPressurePlacement(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	registry := NewAtomicNodeRegistry(nil, time.Minute)
	registry.SetWithLabels([]Node{{ID: "a"}, {ID: "b"}}, nil, map[string]map[string]string{"a": {"pool": "gpu"}})
	svc := NewService(nil, registry, NewStrategy("round_robin"), NewInMemoryBindingStore(time.Minute),
		WithAffinityLabelKeys([]string{"pool"}), WithNodeResourceLimit(diskLimits()), WithClock(func() time.Time { return now }))
	create := affinityScheduleRequest(map[string]string{"pool": "gpu"}, false)
	place := func(req *schedulerv1.ScheduleRequest, want string) {
		t.Helper()
		resp, err := svc.Schedule(ctx, req)
		if want == "" {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Schedule = %v, %v, want Unavailable", resp, err)
			}
		} else if err != nil || resp.GetNode().GetNodeId() != want {
			t.Fatalf("Schedule = %v, %v, want %s", resp, err, want)
		}
	}
	place(create, "a") // preserve existing behavior before the first heartbeat
	for _, id := range []string{"a", "b"} {
		req := heartbeatFor(id, "inst", "existing-"+id)
		req.Snapshot = &schedulerv1.NodeSnapshot{ReportedAtUnixMs: now.UnixMilli(), Disks: []*schedulerv1.DiskMetric{disk("/workspace", 800)}}
		if _, err := svc.Heartbeat(ctx, req); err != nil {
			t.Fatal(err)
		}
		if id == "a" {
			place(create, "b")
			svc.affinityStrict = true
			place(create, "")
			svc.affinityStrict = false
		}
	}
	place(create, "")
	place(&schedulerv1.ScheduleRequest{}, "")
	if _, err := svc.Schedule(ctx, &schedulerv1.ScheduleRequest{SandboxAgnostic: true}); err != nil {
		t.Fatal(err)
	}
	bound, err := svc.LookupNode(ctx, &schedulerv1.LookupNodeRequest{SandboxId: "existing-a"})
	if err != nil || bound.GetNode().GetNodeId() != "a" {
		t.Fatalf("lookup under pressure: %v, %v", bound, err)
	}
}

func TestDiskPressureAndDrainAreIndependent(t *testing.T) {
	svc, _, _ := newTestService(t, []string{"a"})
	WithNodeResourceLimit(diskLimits())(svc)
	now := time.Now()
	svc.now = func() time.Time { return now }
	for _, step := range []struct {
		state schedulerv1.NodeStatus
		used  uint64
		want  codes.Code
	}{
		{schedulerv1.NodeStatus_NODE_STATUS_LINGERING, 850, codes.Unavailable},
		{schedulerv1.NodeStatus_NODE_STATUS_READY, 750, codes.Unavailable},     // pressure remains
		{schedulerv1.NodeStatus_NODE_STATUS_LINGERING, 700, codes.Unavailable}, // drain remains
		{schedulerv1.NodeStatus_NODE_STATUS_READY, 750, codes.OK},
	} {
		now = now.Add(time.Second)
		req := heartbeatFor("a", "inst")
		req.Snapshot = &schedulerv1.NodeSnapshot{
			Status: step.state, ReportedAtUnixMs: now.UnixMilli(),
			Disks: []*schedulerv1.DiskMetric{disk("/workspace", step.used)},
		}
		if _, err := svc.Heartbeat(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		_, err := svc.Schedule(t.Context(), &schedulerv1.ScheduleRequest{})
		if status.Code(err) != step.want {
			t.Fatalf("status %v used %d: Schedule error = %v, want %v", step.state, step.used, err, step.want)
		}
	}
}

func TestDiskPressureAdminPull(t *testing.T) {
	// The admin fixture reports 25% on /. A new leader must apply the same
	// thresholds as it does to pushed reports.
	server := adminTestServer(t, "secret", adminNodeFixture, adminSandboxesFixture)
	node := Node{ID: "node-a", Endpoint: server.URL}
	registry := NewAtomicNodeRegistry([]Node{node}, time.Minute)
	req, fetchedAt, err := NewAdminSnapshotFetcher("secret", registry)(t.Context(), node)
	if err != nil {
		t.Fatal(err)
	}
	limit := &config.NodeResourceLimit{
		DiskMountPoints:    []string{"/"},
		MaxDiskUsedPercent: uint32Ptr(25), ResumeDiskUsedPercent: uint32Ptr(20),
	}
	svc := NewService(nil, registry, NewRandomStrategy(), NewInMemoryBindingStore(time.Minute), WithNodeResourceLimit(limit))
	if _, err := svc.ingestNodeReport(req, fetchedAt, time.Now()); err != nil {
		t.Fatal(err)
	}
	if !registry.SchedulingSnapshot(node.ID).DiskPressure {
		t.Fatal("fresh pull at the high watermark must block placement")
	}
	registry.Set(nil, nil)
	registry.Set([]Node{node}, nil)
	req.Snapshot.Disks[0].UsedBytes = 950 // 23%, between the watermarks
	next := fetchedAt.Add(time.Second)
	if _, err := svc.ingestNodeReport(req, next, next); err != nil {
		t.Fatal(err)
	}
	if registry.SchedulingSnapshot(node.ID).DiskPressure {
		t.Fatal("a removed node must not leave pressure state behind")
	}
}

func TestDiskUsageLargeCounters(t *testing.T) {
	if compareDiskUsage(math.MaxUint64-1, math.MaxUint64, 80) <= 0 ||
		compareDiskUsage(math.MaxUint64-1, math.MaxUint64, 100) >= 0 ||
		compareDiskUsage(math.MaxUint64, math.MaxUint64, 100) != 0 {
		t.Fatal("incorrect comparison near uint64 limit")
	}
}
