package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type fakeServingLease struct {
	resourcelock.Interface
	create func() error
	update func() error
}

func (l fakeServingLease) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return l.create()
}

func (l fakeServingLease) Update(context.Context, resourcelock.LeaderElectionRecord) error {
	return l.update()
}

func TestGateClosesAtLocalLeaseDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		manager := newTestManager()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		defer manager.serving.close()
		lock := servingLeaseLock{
			Interface: fakeServingLease{create: func() error { time.Sleep(time.Second); return nil }},
			window:    &manager.serving,
			budget:    5 * time.Second,
			expire:    cancel,
		}
		if err := lock.Create(ctx, resourcelock.LeaderElectionRecord{}); err != nil {
			t.Fatal(err)
		}
		manager.state.Store(acquiredLeadershipSnapshot(time.Minute, time.Now()))
		gate := manager.GateInterceptor()
		info := &grpc.UnaryServerInfo{FullMethod: "/scheduler.v1.Scheduler/Schedule"}
		handler := func(context.Context, any) (any, error) { return "served", nil }

		time.Sleep(4*time.Second - time.Nanosecond)
		if _, err := gate(ctx, nil, info, handler); err != nil {
			t.Fatalf("request just before the deadline was rejected: %v", err)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if !manager.state.Load().IsLeader() {
			t.Fatal("test must keep the acquisition flag set to model a delayed loss callback")
		}
		if _, err := gate(ctx, nil, info, handler); status.Code(err) != codes.Unavailable {
			t.Fatalf("request at the deadline: got %v, want Unavailable", err)
		}
		checkInfo := &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}
		check := &grpc_health_v1.HealthCheckRequest{Service: LeaderHealthService}
		resp, err := gate(ctx, check, checkInfo, handler)
		health, ok := resp.(*grpc_health_v1.HealthCheckResponse)
		if err != nil || !ok || health.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("readiness at the deadline: got %v, %v; want NOT_SERVING", resp, err)
		}
		if ctx.Err() == nil {
			t.Fatal("expiry did not stop the election")
		}
	})
}

func TestServingLeaseSuccessfulRenewalReplacesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		window := &leaseServingWindow{}
		defer window.close()
		ok := func() error { return nil }
		lock := servingLeaseLock{
			Interface: fakeServingLease{create: ok, update: ok},
			window:    window,
			budget:    5 * time.Second,
			expire:    cancel,
		}
		if err := lock.Create(ctx, resourcelock.LeaderElectionRecord{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{}); err != nil {
			t.Fatal(err)
		}

		time.Sleep(2 * time.Second)
		synctest.Wait()
		if !window.canServe() || ctx.Err() != nil {
			t.Fatal("the old deadline stopped a renewed lease")
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if window.canServe() || ctx.Err() == nil {
			t.Fatal("the renewed window did not expire")
		}
	})
}

func TestServingLeaseFailedOrLateRenewalCannotExtendDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		window := &leaseServingWindow{}
		defer window.close()
		unavailable := errors.New("lease API temporarily unavailable")
		lock := servingLeaseLock{
			Interface: fakeServingLease{create: func() error { return nil }, update: func() error { return unavailable }},
			window:    window,
			budget:    5 * time.Second,
			expire:    cancel,
		}
		if err := lock.Create(ctx, resourcelock.LeaderElectionRecord{}); err != nil {
			t.Fatal(err)
		}

		time.Sleep(3 * time.Second)
		if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{}); !errors.Is(err, unavailable) {
			t.Fatalf("failed renewal: got %v, want %v", err, unavailable)
		}
		if !window.canServe() {
			t.Fatal("a failed renewal closed the gate before the deadline")
		}

		// The API can commit a write whose response arrives after local expiry.
		// This fake deliberately ignores context cancellation while returning it.
		lock.Interface = fakeServingLease{update: func() error { time.Sleep(3 * time.Second); return nil }}
		if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("late renewal: got %v, want DeadlineExceeded", err)
		}
		if window.canServe() || ctx.Err() == nil {
			t.Fatal("an unsuccessful or late renewal reopened the serving window")
		}
	})
}
