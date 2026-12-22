package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	scheduler "agentenv/services/scheduler/internal"
	"agentenv/services/shared/config"
	"agentenv/services/shared/logging"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"k8s.io/client-go/rest"
)

func main() {
	configPath := flag.String("config", "", "path to JSON config file")
	queryOnly := flag.Bool("query-only", false, "run a query-only scheduler that supports only LookupNode; requires scheduler.redis_addr")
	flag.Parse()

	cfg, err := config.LoadScheduler(*configPath, *queryOnly)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	logger, err := logging.New(cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		log.Fatalf("init logger failed: %v", err)
	}
	defer logger.Sync()

	// Startup and lifecycle map (#341 wrap-up):
	//
	//  1. Shutdown plumbing: rootCancel + leadershipLossStop. An unexpected
	//     leadership loss force-stops the process (no dual-writer overlap);
	//     SIGTERM drains gracefully (bottom of this function).
	//  2. Store + discovery: the binding store, then the node registry via
	//     kubernetes discovery or the static node list. With election on
	//     kubernetes discovery, election waits for the first informer sync.
	//  3. Service + gate: the gRPC server chains metrics, then the
	//     leader-only gate; a dedicated leader health service keeps Service
	//     endpoints to the leader only. The metrics HTTP server also serves
	//     GET /livez from startup on every replica.
	//  4. Election: the elector runs with the service and registry for the
	//     post-acquisition rebuild (sync-node-snapshots) — acquisition
	//     rebuilds observations and opens the gRPC listener, loss drives
	//     step 1.

	// rootCancel lets a leadership loss drive the shutdown path as a signal,
	// but with an important difference (#341 review): on leadership loss the
	// process force-stops instead of draining, so in-flight writes cannot
	// overlap the next leader (no dual-writer window). leadershipLost tells
	// the shutdown path which case it is in.
	var leadershipLost atomic.Bool
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	sigCtx, stop := signal.NotifyContext(rootCtx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	leadershipLossStop := makeLeadershipLossStop(sigCtx, &leadershipLost, rootCancel)

	store, closeStore := createBindingStore(logger, cfg)
	defer closeStore()

	// Leadership facade (#259): the factory picks the election manager (election
	// on) or a no-op (election off); all wiring below is unconditional.
	leadership := scheduler.NewLeadership(logger, cfg.Scheduler)

	interceptors := []grpc.UnaryServerInterceptor{
		scheduler.MetricsUnaryInterceptor(),
		leadership.GateInterceptor(),
	}
	g := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	hs.SetServingStatus(schedulerv1.Scheduler_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	leadership.RegisterHealth(hs)
	grpc_health_v1.RegisterHealthServer(g, hs)

	// Kubernetes discovery freshness also gates HTTP /livez, the liveness probe
	// in the Kubernetes manifests. Other discovery modes keep the process-only
	// check.
	var discoveryLive atomic.Bool
	discoveryLive.Store(true)

	var registry *scheduler.AtomicNodeRegistry
	var svc *scheduler.Service
	// Election on kubernetes discovery must not start before the first
	// informer sync, or an early acquisition would capture an empty registry
	// and recover nothing (#341 review). The ready channel exists only in
	// that mode: discovery owns the close, and a caller-side close would
	// panic as "close of closed channel" (#341 review, guozy18).
	waitForDiscoverySync := cfg.Scheduler.LeaderElection.Enabled && !*queryOnly &&
		strings.EqualFold(strings.TrimSpace(cfg.Scheduler.Discovery.Mode), "kubernetes")
	var discoveryReady chan struct{}
	if waitForDiscoverySync {
		discoveryReady = make(chan struct{})
	}
	if *queryOnly {
		qo := scheduler.NewQueryOnlyService(logger, store)
		schedulerv1.RegisterSchedulerServer(g, qo)
		logger.Info("scheduler query-only service enabled", zap.String("redis_addr", cfg.Scheduler.RedisAddr))
	} else {
		registry = scheduler.NewAtomicNodeRegistry(nil, cfg.Scheduler.ReportTTL)
		switch strings.ToLower(strings.TrimSpace(cfg.Scheduler.Discovery.Mode)) {
		case "kubernetes":
			markDiscoveryStarting(hs, &discoveryLive, leadership)
			discoveryHealth := newDiscoveryHealthCallback(hs, &discoveryLive)
			go runKubernetesDiscoveryWithRetry(
				sigCtx,
				logger,
				cfg.Scheduler.Discovery.Kubernetes,
				cfg.Scheduler.AffinityLabelKeys,
				registry,
				discoveryReady,
				func(serving bool) {
					discoveryHealth(serving)
					leadership.SetDiscoveryReady(serving)
				},
			)
		default:
			nodes := make([]scheduler.Node, 0, len(cfg.Scheduler.Nodes))
			labels := make(map[string]map[string]string)
			for _, n := range cfg.Scheduler.Nodes {
				nodes = append(nodes, scheduler.Node{ID: n.ID, Endpoint: n.Endpoint})
				if len(n.Labels) != 0 {
					labels[n.ID] = n.Labels
				} else {
					delete(labels, n.ID)
				}
			}
			registry.SetWithLabels(nodes, nil, labels)
		}

		svcOpts := []scheduler.ServiceOption{
			scheduler.WithArtifactStore(scheduler.NewInMemoryArtifactStore(
				cfg.Scheduler.ArtifactStoreCapacity,
			)),
			scheduler.WithArtifactLookupNodeLimit(cfg.Scheduler.ArtifactLookupNodeLimit),
			scheduler.WithNodeResourceLimit(cfg.Scheduler.NodeResourceLimit),
			scheduler.WithAffinityLabelKeys(cfg.Scheduler.AffinityLabelKeys),
			scheduler.WithAffinityStrict(cfg.Scheduler.AffinityStrict),
		}
		svcOpts = append(svcOpts, leadership.ServiceOption())
		svc = scheduler.NewService(
			logger,
			registry,
			scheduler.NewStrategy(cfg.Scheduler.Strategy),
			store,
			svcOpts...,
		)
		go svc.RunObservedNodesMetrics(sigCtx, 15*time.Second)
		schedulerv1.RegisterSchedulerServer(g, svc)
	}

	serveRPC := make(chan struct{})
	var serveOnce sync.Once
	startServing := func() {
		serveOnce.Do(func() {
			close(serveRPC)
		})
	}
	go func() {
		if waitForDiscoverySync {
			select {
			case <-discoveryReady:
			case <-time.After(30 * time.Second):
				logger.Fatal("kubernetes discovery initial sync timed out before leader election")
			case <-sigCtx.Done():
				return
			}
		}
		if err := leadership.Run(sigCtx, svc, registry, startServing, leadershipLossStop); err != nil {
			logger.Fatal("leader election failed", zap.Error(err))
		}
	}()

	metricsServer := &http.Server{
		Addr:              cfg.Scheduler.MetricsListenAddr,
		Handler:           newMetricsHandler(sigCtx, discoveryLive.Load),
		ReadHeaderTimeout: config.DefaultHTTPReadHeaderTimeout,
		IdleTimeout:       config.DefaultHTTPIdleTimeout,
	}
	go func() {
		logger.Info("scheduler metrics server listening", zap.String("addr", metricsServer.Addr))
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal("scheduler metrics serve failed", zap.Error(err))
		}
	}()

	serveErrCh := make(chan error, 1)
	go func() {
		defer close(serveErrCh)
		// A standby serves probes on the metrics port, but must never accept a
		// scheduler connection while the Service endpoints are converging.
		select {
		case <-serveRPC:
		case <-sigCtx.Done():
			serveErrCh <- nil
			return
		}
		if sigCtx.Err() != nil {
			serveErrCh <- nil
			return
		}
		lis, err := net.Listen("tcp", cfg.Scheduler.GRPCListenAddr)
		if err != nil {
			serveErrCh <- err
			return
		}
		logger.Info("scheduler gRPC server listening",
			zap.String("addr", cfg.Scheduler.GRPCListenAddr),
			zap.String("strategy", cfg.Scheduler.Strategy),
			zap.String("binding_store", bindingStoreName(cfg)),
			zap.Bool("query_only", *queryOnly),
		)
		err = g.Serve(lis)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serveErrCh <- err
			return
		}
		serveErrCh <- nil
	}()

	select {
	case err := <-serveErrCh:
		if err != nil {
			logger.Fatal("serve failed", zap.Error(err))
		}
		if sigCtx.Err() == nil {
			return
		}
	case <-sigCtx.Done():
	}

	logger.Info("scheduler shutdown signal received")
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	hs.SetServingStatus(schedulerv1.Scheduler_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	leadership.MarkNotServing()

	if leadershipLost.Load() {
		// Leadership loss: stop immediately. In-flight RPCs fail and clients
		// retry onto the new leader — better than a dual-writer overlap
		// (#341 review).
		//
		// Accepted residual (#341 review, yingdi-shan): g.Stop() closes
		// transports, but a handler that already passed the gate
		// (RecordAssignment, Heartbeat reconcile) can still commit its Redis
		// write after the new leader takes over — there is no store-level
		// fencing token. Accepted, not fixed: the window is bounded by the
		// process exit right below, every binding write is idempotent and
		// TTL-bound, and the next heartbeat roster re-reconciles any wrongly
		// deleted binding within one report interval. A store-level fencing
		// token (epoch-checked conditional writes) is the tracked follow-up
		// if this ever becomes observable; see services/README.md.
		logger.Warn("leadership lost; forcing immediate stop to avoid dual-writer overlap")
		g.Stop()
	} else {
		releaseAfterDrain := func() {
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for {
				err := leadership.ReleaseAfterDrain(releaseCtx)
				if err == nil {
					return
				}
				select {
				case <-releaseCtx.Done():
					logger.Warn("release leader lease after RPC drain failed", zap.Error(err))
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		gracefulStopDone := make(chan struct{})
		go func() {
			g.GracefulStop()
			close(gracefulStopDone)
		}()

		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()

		select {
		case <-gracefulStopDone:
			logger.Info("scheduler stopped gracefully")
			releaseAfterDrain()
		case <-timer.C:
			logger.Warn("scheduler graceful shutdown timed out; forcing stop")
			// g.Stop() does not wait for handlers; let the lease expire before failover.
			g.Stop()
			<-gracefulStopDone
		}
	}

	metricsShutdownCtx, cancelMetricsShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelMetricsShutdown()
	if err := metricsServer.Shutdown(metricsShutdownCtx); err != nil {
		logger.Warn("scheduler metrics graceful shutdown failed", zap.Error(err))
	}

	if err := <-serveErrCh; err != nil {
		logger.Fatal("serve failed", zap.Error(err))
	}
}

func newMetricsHandler(ctx context.Context, discoveryLive func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", promhttp.Handler())
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		if ctx.Err() != nil || !discoveryLive() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func markDiscoveryStarting(hs *health.Server, discoveryLive *atomic.Bool, leadership scheduler.Leadership) {
	discoveryLive.Store(false)
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	leadership.SetDiscoveryReady(false)
}

func newDiscoveryHealthCallback(hs *health.Server, discoveryLive *atomic.Bool) func(bool) {
	return func(serving bool) {
		discoveryLive.Store(serving)
		status := grpc_health_v1.HealthCheckResponse_NOT_SERVING
		if serving {
			status = grpc_health_v1.HealthCheckResponse_SERVING
		}
		hs.SetServingStatus("", status)
	}
}

func createBindingStore(logger *zap.Logger, cfg config.Config) (scheduler.BindingStore, func()) {
	ttl := cfg.Scheduler.EffectiveBindingTTL()
	if ttl != cfg.Scheduler.BindingTTL {
		logger.Info("binding TTL raised to cover the failover budget",
			zap.Duration("configured", cfg.Scheduler.BindingTTL),
			zap.Duration("effective", ttl),
		)
	}
	if strings.TrimSpace(cfg.Scheduler.RedisAddr) == "" {
		return scheduler.NewInMemoryBindingStore(ttl), func() {}
	}

	store, err := scheduler.NewRedisBindingStore(cfg.Scheduler.RedisAddr, ttl)
	if err != nil {
		logger.Fatal("create redis binding store failed", zap.Error(err), zap.String("addr", cfg.Scheduler.RedisAddr))
	}
	return store, func() {
		if err := store.Close(); err != nil {
			logger.Warn("close redis binding store failed", zap.Error(err))
		}
	}
}

func bindingStoreName(cfg config.Config) string {
	if strings.TrimSpace(cfg.Scheduler.RedisAddr) != "" {
		return "redis"
	}
	return "memory"
}

func runKubernetesDiscoveryWithRetry(
	ctx context.Context,
	logger *zap.Logger,
	cfg config.SchedulerDiscoveryKubernetesConfig,
	affinityLabelKeys []string,
	registry *scheduler.AtomicNodeRegistry,
	ready chan<- struct{},
	healthCallback func(bool),
) {
	const (
		initialBackoff = 1 * time.Second
		maxBackoff     = 30 * time.Second
	)

	backoff := initialBackoff
	attempt := 0

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		attempt++
		if healthCallback != nil {
			healthCallback(false)
		}
		discovery, err := scheduler.NewKubernetesDiscovery(logger, cfg, affinityLabelKeys, registry, ready)
		if err != nil {
			if errors.Is(err, rest.ErrNotInCluster) {
				logger.Error("kubernetes discovery initialization failed with non-retryable error; stopping discovery loop",
					zap.Error(err),
					zap.Int("attempt", attempt),
				)
				return
			}

			logger.Warn("kubernetes discovery initialization failed; retrying",
				zap.Error(err),
				zap.Int("attempt", attempt),
				zap.Duration("retry_in", backoff),
			)
			if !sleepWithContext(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, maxBackoff)
			continue
		}

		discovery.SetHealthCallback(healthCallback)
		err = discovery.Run(ctx)
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}

		logger.Warn("kubernetes discovery stopped unexpectedly; retrying",
			zap.Error(err),
			zap.Int("attempt", attempt),
			zap.Duration("retry_in", backoff),
		)
		if !sleepWithContext(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, maxBackoff)
	}
}

func sleepWithContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current time.Duration, max time.Duration) time.Duration {
	next := current * 2
	if next > max {
		return max
	}
	return next
}
