package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	scheduler "agentenv/services/scheduler/internal"
	"agentenv/services/shared/config"

	"go.uber.org/zap"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestDiscoveryRetryMarksUnhealthyBeforeConstruction(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var statuses []bool
	runKubernetesDiscoveryWithRetry(
		ctx,
		zap.NewNop(),
		config.SchedulerDiscoveryKubernetesConfig{},
		nil,
		scheduler.NewAtomicNodeRegistry(nil, time.Second),
		nil,
		func(serving bool) {
			statuses = append(statuses, serving)
		},
	)
	if len(statuses) == 0 {
		t.Fatal("constructor failure left the overall health status unchanged")
	}
	if statuses[0] {
		t.Fatal("constructor failure initially reported discovery as healthy")
	}
}

func TestKubernetesDiscoveryStartsNotServingBeforeRun(t *testing.T) {
	leadership := scheduler.NewLeadership(zap.NewNop(), config.SchedulerConfig{
		ReportTTL:      time.Minute,
		LeaderElection: config.SchedulerLeaderElectionConfig{Enabled: true},
	})
	hs := health.NewServer()
	leadership.RegisterHealth(hs)
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	hs.SetServingStatus(scheduler.LeaderHealthService, grpc_health_v1.HealthCheckResponse_SERVING)
	var discoveryLive atomic.Bool
	discoveryLive.Store(true)

	markDiscoveryStarting(hs, &discoveryLive, leadership)

	if discoveryLive.Load() {
		t.Fatal("discovery reported live before its goroutine started")
	}
	for _, service := range []string{"", scheduler.LeaderHealthService} {
		resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: service})
		if err != nil {
			t.Fatalf("health check %q failed: %v", service, err)
		}
		if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("gRPC health %q before discovery starts = %v; want NOT_SERVING", service, resp.GetStatus())
		}
	}
	rec := httptest.NewRecorder()
	newMetricsHandler(context.Background(), discoveryLive.Load).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /livez before discovery starts = %d; want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestShutdownHealthIsTerminalForLateDiscoveryReport(t *testing.T) {
	leadership := scheduler.NewLeadership(zap.NewNop(), config.SchedulerConfig{
		ReportTTL:      time.Minute,
		LeaderElection: config.SchedulerLeaderElectionConfig{Enabled: true},
	})
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	hs.SetServingStatus(schedulerv1.Scheduler_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	leadership.RegisterHealth(hs)
	hs.SetServingStatus(scheduler.LeaderHealthService, grpc_health_v1.HealthCheckResponse_SERVING)
	var discoveryLive atomic.Bool
	discoveryLive.Store(true)
	report := newDiscoveryHealthCallback(hs, &discoveryLive)

	scheduler.ShutdownHealth(hs, leadership)

	// A discovery report that was already in flight can run after main has
	// withdrawn health; it must not restore SERVING.
	report(true)
	for _, service := range []string{"", schedulerv1.Scheduler_ServiceDesc.ServiceName, scheduler.LeaderHealthService} {
		resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: service})
		if err != nil {
			t.Fatalf("health check %q failed: %v", service, err)
		}
		if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("gRPC health %q after shutdown and late discovery report = %v; want NOT_SERVING", service, resp.GetStatus())
		}
	}
}

func TestDiscoveryHealthCallbackUpdatesGRPCHealthAndLivez(t *testing.T) {
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	var discoveryLive atomic.Bool
	discoveryLive.Store(true)
	report := newDiscoveryHealthCallback(hs, &discoveryLive)
	h := newMetricsHandler(context.Background(), discoveryLive.Load)

	report(false)
	resp, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("gRPC health after stale discovery = %v; want NOT_SERVING", resp.GetStatus())
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /livez after stale discovery = %d; want %d", rec.Code, http.StatusServiceUnavailable)
	}

	report(true)
	resp, err = hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("gRPC health after fresh discovery = %v; want SERVING", resp.GetStatus())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /livez after fresh discovery = %d; want %d", rec.Code, http.StatusOK)
	}
}
