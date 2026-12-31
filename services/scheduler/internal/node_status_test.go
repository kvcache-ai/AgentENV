package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	statusReady    = schedulerv1.NodeStatus_NODE_STATUS_READY
	statusDraining = schedulerv1.NodeStatus_NODE_STATUS_LINGERING
)

func statusContext() context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-api-key", "caller-key"))
}

func statusService(t *testing.T, handler http.HandlerFunc) (*Service, *AtomicNodeRegistry) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	nodes := []Node{{ID: "node-a", Endpoint: server.URL}}
	registry := NewAtomicNodeRegistry(nodes, time.Minute)
	svc := NewService(nil, registry, NewRandomStrategy(), NewInMemoryBindingStore(time.Minute))
	registerObservedNodeForTest(t, svc, "node-a", "instance")
	return svc, registry
}

func checkAdmission(t *testing.T, svc *Service, want schedulerv1.NodeStatus) {
	t.Helper()
	ctx := context.Background()
	detail, err := svc.GetNode(ctx, &schedulerv1.GetNodeRequest{NodeId: "node-a"})
	if err != nil || detail.GetNode().GetSnapshot().GetStatus() != want {
		t.Fatalf("GetNode: %v, %v, want %v", detail, err, want)
	}
	list, err := svc.ListObservedNodes(ctx, &schedulerv1.ListObservedNodesRequest{})
	if err != nil || len(list.GetNodes()) != 1 || list.GetNodes()[0].GetSnapshot().GetStatus() != want {
		t.Fatalf("ListObservedNodes: %v, %v, want %v", list, err, want)
	}
	_, err = svc.Schedule(ctx, &schedulerv1.ScheduleRequest{})
	if (want == statusDraining && status.Code(err) != codes.Unavailable) || (want == statusReady && err != nil) {
		t.Fatalf("Schedule with status %v: %v", want, err)
	}
}

func statusHeartbeat(t *testing.T, svc *Service, state schedulerv1.NodeStatus, token string) string {
	t.Helper()
	req := heartbeatFor("node-a", "instance", "sandbox")
	req.ClusterId = "cluster-1"
	req.StatusSyncToken = token
	req.Snapshot = &schedulerv1.NodeSnapshot{Status: state, SandboxCount: 1}
	resp, err := svc.Heartbeat(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetStatusSyncToken()
}

func TestSetNodeStatusRequiresCaller(t *testing.T) {
	svc, registry := statusService(t, func(http.ResponseWriter, *http.Request) {
		t.Error("invalid credentials reached the runtime")
	})
	for _, md := range []metadata.MD{
		nil,
		metadata.Pairs("x-api-key", ""),
		metadata.Pairs("x-api-key", "a", "x-api-key", "b"),
		metadata.Pairs("x-api-key", "a", "x-admin-token", "b"),
		metadata.Pairs("x-api-key", "a", "x-team-id", "1", "x-team-id", "2"),
	} {
		ctx := metadata.NewIncomingContext(context.Background(), md)
		_, err := svc.SetNodeStatus(ctx, &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
		if status.Code(err) != codes.Unauthenticated || registry.statusSync("node-a").token != "" {
			t.Fatalf("expected rejection before admission change, got %v", err)
		}
		checkAdmission(t, svc, statusReady)
	}
}

func TestSetNodeStatusForwardsOnlyCallerHeaders(t *testing.T) {
	for _, name := range []string{"X-API-Key", "X-Admin-Token"} {
		t.Run(name, func(t *testing.T) {
			svc, _ := statusService(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get(name) != "caller-key" || r.Header.Get("X-Team-ID") != "42" ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("unexpected credential or team headers")
				}
				w.WriteHeader(http.StatusNoContent)
			})
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
				name, "caller-key", "x-team-id", "42", "authorization", "unrelated", "cookie", "unrelated",
			))
			if _, err := svc.SetNodeStatus(ctx, &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSetNodeStatusAuthRefusalRestoresAdmission(t *testing.T) {
	for _, tc := range []struct {
		httpCode int
		want     codes.Code
	}{
		{http.StatusUnauthorized, codes.Unauthenticated},
		{http.StatusForbidden, codes.PermissionDenied},
	} {
		for _, target := range []schedulerv1.NodeStatus{statusDraining, statusReady} {
			svc, _ := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.httpCode)
			})
			previous := statusReady
			if target == statusReady {
				previous = statusDraining
				statusHeartbeat(t, svc, previous, "")
			}
			_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: target})
			if status.Code(err) != tc.want {
				t.Fatalf("runtime returned %d, got %v", tc.httpCode, err)
			}
			checkAdmission(t, svc, previous)
		}
	}
}

func TestSetNodeStatusChangedAt(t *testing.T) {
	svc, registry := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	now := time.Now().Add(time.Second)
	svc.now = func() time.Time { return now }
	since := now
	for _, target := range []schedulerv1.NodeStatus{statusDraining, statusDraining, statusReady} {
		if target == statusReady {
			since = now
		}
		_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: target})
		if err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
		token := statusHeartbeat(t, svc, statusReady, "")
		now = now.Add(time.Second)
		statusHeartbeat(t, svc, target, token)
		snap := registry.ListObserved("", now)[0].GetSnapshot()
		if snap.GetStatus() != target || snap.GetStatusChangedAtUnixMs() != since.UnixMilli() {
			t.Fatalf("got %v, want %v since %v", snap, target, since)
		}
	}
}

func TestSetNodeStatusOrdersAdmissionAndFencesOldHeartbeats(t *testing.T) {
	started := make(chan string, 1)
	resume := make(chan struct{}, 1)
	svc, registry := statusService(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if r.Method != http.MethodPost || r.URL.Path != "/nodes/node-a" || r.Header.Get("X-API-Key") != "caller-key" ||
			json.NewDecoder(r.Body).Decode(&body) != nil || body["clusterID"] != "cluster-1" {
			t.Errorf("unexpected request: %s %s %v", r.Method, r.URL.Path, body)
		}
		started <- body["status"]
		select {
		case <-resume:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	})
	defer close(resume)
	token := ""
	for _, step := range []struct {
		name        string
		target, old schedulerv1.NodeStatus
	}{
		{"draining", statusDraining, statusReady},
		{"ready", statusReady, statusDraining},
	} {
		req := &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: step.target}
		done := make(chan error, 1)
		go func() {
			_, err := svc.SetNodeStatus(statusContext(), req)
			done <- err
		}()
		select {
		case got := <-started:
			if got != step.name {
				t.Fatalf("node received %q, want %q", got, step.name)
			}
		case err := <-done:
			t.Fatalf("request completed before node replied: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("node never received status request")
		}
		checkAdmission(t, svc, statusDraining)
		if _, err := svc.SetNodeStatus(statusContext(), req); status.Code(err) != codes.Aborted {
			t.Fatalf("overlapping change: %v", err)
		}
		statusHeartbeat(t, svc, statusReady, token)
		checkAdmission(t, svc, statusDraining)
		resume <- struct{}{}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		checkAdmission(t, svc, step.target)
		next := statusHeartbeat(t, svc, step.old, token)
		if next == "" || next == token {
			t.Fatal("expected new sync token after write")
		}
		checkAdmission(t, svc, step.target)
		statusHeartbeat(t, svc, step.target, next)
		statusHeartbeat(t, svc, step.old, token)
		checkAdmission(t, svc, step.target)
		token = next
	}
	nodes := registry.Snapshot(true)
	registry.Set(nil, nodes)
	statusHeartbeat(t, svc, statusReady, token)
	checkAdmission(t, svc, statusDraining)
}

func TestGetAuthNodeDuringDrain(t *testing.T) {
	svc, registry := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	now := time.Now()
	svc.now = func() time.Time { return now }
	ctx := context.Background()
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range []*schedulerv1.ScheduleRequest{{}, {SandboxAgnostic: true}} {
		if _, err := svc.Schedule(ctx, req); status.Code(err) != codes.Unavailable {
			t.Fatalf("drained node should be excluded for %v: %v", req, err)
		}
	}
	auth := &schedulerv1.GetAuthNodeRequest{}
	check := func(want string) {
		t.Helper()
		resp, err := svc.GetAuthNode(ctx, auth)
		if err != nil || resp.GetNode().GetNodeId() != want {
			t.Fatalf("auth lookup: got %v, %v, want %s", resp, err, want)
		}
	}
	check("node-a")
	nodes := registry.Snapshot(true)
	other := Node{ID: "node-b", Endpoint: "http://node-b"}
	registry.Set(append(nodes, other), nil)
	check("node-b")
	// An unobserved terminating node is not an auth fallback.
	registry.Set(nodes, []Node{other})
	check("node-a")
	now = now.Add(2 * time.Minute)
	if _, err := svc.GetAuthNode(ctx, auth); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected unavailable after heartbeat timeout, got %v", err)
	}
}

func TestGetAuthNodeSkipsExpiredActiveNode(t *testing.T) {
	now := time.Unix(1000, 0)
	for _, active := range []string{"a", "z"} {
		// Exercise the stale node both before and after the draining sample.
		svc, registry, _ := newTestService(t, []string{active, "m"})
		svc.now = func() time.Time { return now }
		report := func(id string, state schedulerv1.NodeStatus, at time.Time) {
			t.Helper()
			req := heartbeatFor(id, "instance")
			req.Snapshot = &schedulerv1.NodeSnapshot{Status: state}
			if _, _, err := registry.Heartbeat(req, at); err != nil {
				t.Fatal(err)
			}
		}
		report(active, statusReady, now.Add(-time.Minute))
		report("m", statusDraining, now)
		ctx := context.Background()
		if _, err := svc.Schedule(ctx, &schedulerv1.ScheduleRequest{SandboxAgnostic: true}); status.Code(err) != codes.Unavailable {
			t.Fatalf("expected no healthy active node, got %v", err)
		}
		auth := &schedulerv1.GetAuthNodeRequest{}
		if resp, err := svc.GetAuthNode(ctx, auth); err != nil || resp.GetNode().GetNodeId() != "m" {
			t.Fatalf("expected healthy draining node, got %v, %v", resp, err)
		}
		report(active, statusReady, now)
		if resp, err := svc.GetAuthNode(ctx, auth); err != nil || resp.GetNode().GetNodeId() != active {
			t.Fatalf("expected recovered node %q, got %v, %v", active, resp, err)
		}
	}
}

func TestSetNodeStatusReadyRespectsDiscovery(t *testing.T) {
	svc, registry := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	nodes := registry.Snapshot(true)
	registry.Set(nil, nodes)
	for _, state := range []schedulerv1.NodeStatus{statusDraining, statusReady} {
		_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: state})
		if err != nil {
			t.Fatal(err)
		}
		checkAdmission(t, svc, statusDraining)
	}
	registry.Set(nodes, nil)
	checkAdmission(t, svc, statusReady)
}

func TestSetNodeStatusDoesNotChangeReplacementInstance(t *testing.T) {
	var svc *Service
	svc, _ = statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		hb := heartbeatFor("node-a", "replacement")
		hb.Snapshot = &schedulerv1.NodeSnapshot{Status: statusReady}
		if _, err := svc.Heartbeat(context.Background(), hb); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("late reply: %v", err)
	}
	checkAdmission(t, svc, statusReady)
}

func TestSetNodeStatusLostResponseRequiresFreshHeartbeat(t *testing.T) {
	svc, _ := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		panic(http.ErrAbortHandler)
	})
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("lost response: %v", err)
	}
	checkAdmission(t, svc, statusDraining)
	token := statusHeartbeat(t, svc, statusReady, "")
	checkAdmission(t, svc, statusDraining)
	statusHeartbeat(t, svc, statusReady, token)
	checkAdmission(t, svc, statusReady)
}

func TestUnconfirmedDrainEndsAtConfirmingHeartbeat(t *testing.T) {
	svc, registry := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestTimeout)
	})
	now := time.Now()
	svc.now = func() time.Time { return now }
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("timeout: %v", err)
	}
	now = now.Add(time.Second)
	token := statusHeartbeat(t, svc, statusReady, "")
	checkAdmission(t, svc, statusDraining)
	now = now.Add(time.Second)
	confirmedAt := now
	req := heartbeatFor("node-a", "instance")
	req.ClusterId = "cluster-1"
	req.StatusSyncToken = token
	req.Snapshot = &schedulerv1.NodeSnapshot{
		Status:                statusReady,
		StatusChangedAtUnixMs: now.Add(-24 * time.Hour).UnixMilli(),
	}
	for range 2 {
		if _, err := svc.Heartbeat(context.Background(), req); err != nil {
			t.Fatal(err)
		}
		snap := registry.ListObserved("", now)[0].GetSnapshot()
		if snap.GetStatus() != statusReady || snap.GetStatusChangedAtUnixMs() != confirmedAt.UnixMilli() {
			t.Fatalf("got %v, want ready since %v", snap, confirmedAt)
		}
		now = now.Add(time.Second)
	}
}

func TestSetNodeStatusTimeoutKeepsDrainUntilConfirmed(t *testing.T) {
	svc, _ := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestTimeout)
	})
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("timeout: %v", err)
	}
	checkAdmission(t, svc, statusDraining)
	token := statusHeartbeat(t, svc, statusReady, "")
	checkAdmission(t, svc, statusDraining)
	statusHeartbeat(t, svc, statusDraining, token)
	checkAdmission(t, svc, statusDraining)
}

func TestSetNodeStatusRefusalAndInvalidRequests(t *testing.T) {
	svc, _ := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	for _, tc := range []struct {
		request *schedulerv1.SetNodeStatusRequest
		want    codes.Code
	}{
		{&schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: schedulerv1.NodeStatus_NODE_STATUS_UNHEALTHY}, codes.InvalidArgument},
		{&schedulerv1.SetNodeStatusRequest{NodeId: "node-a", ClusterId: "other", Status: statusDraining}, codes.NotFound},
		{&schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining}, codes.NotFound},
	} {
		if _, err := svc.SetNodeStatus(statusContext(), tc.request); status.Code(err) != tc.want {
			t.Fatalf("SetNodeStatus(%v): %v, want %v", tc.request, err, tc.want)
		}
		checkAdmission(t, svc, statusReady)
	}
}

func TestSetNodeStatusRuntimeConflict(t *testing.T) {
	svc, _ := statusService(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
	})
	_, err := svc.SetNodeStatus(statusContext(), &schedulerv1.SetNodeStatusRequest{NodeId: "node-a", Status: statusDraining})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("expected status conflict, got %v", err)
	}
	checkAdmission(t, svc, statusReady)
}
