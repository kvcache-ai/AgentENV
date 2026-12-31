package scheduler

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func TestInformerHealthTracksSuccessfulListsAndIgnoresBareWatchOpen(t *testing.T) {
	now := time.Unix(1_000, 0)
	health := newInformerHealth(func() time.Time { return now })
	var watchTimeout *int64
	var allowBookmarks bool
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
			watchTimeout = options.TimeoutSeconds
			allowBookmarks = options.AllowWatchBookmarks
			return watch.NewFake(), nil
		},
	})

	if health.Healthy() {
		t.Fatal("discovery is healthy before any informer synchronized")
	}
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("successful initial list did not make discovery healthy")
	}

	now = now.Add(kubernetesDiscoveryMaxStaleness + time.Second)
	if health.Healthy() {
		t.Fatal("an informer with no successful list or watch activity stayed healthy")
	}
	watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	watcher.Stop()
	if watchTimeout == nil || *watchTimeout != int64(kubernetesDiscoveryWatchTimeout/time.Second) {
		t.Fatalf("watch timeout = %v, want %s", watchTimeout, kubernetesDiscoveryWatchTimeout)
	}
	if !allowBookmarks {
		t.Fatal("watch did not request bookmarks")
	}
	if health.Healthy() {
		t.Fatal("a bare watch open refreshed discovery health without progress")
	}
}

func TestInformerHealthQuietWatchTimeoutsRequestRelist(t *testing.T) {
	now := time.Unix(2_500, 0)
	health := newInformerHealth(func() time.Time { return now })
	var nextWatch watch.Interface
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return nextWatch, nil
		},
	})
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("successful initial list did not make discovery healthy")
	}

	closeWatch := func(wantRelist bool) {
		t.Helper()
		inner := watch.NewFake()
		nextWatch = inner
		watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
		if err != nil {
			t.Fatalf("watch: %v", err)
		}
		now = now.Add(kubernetesDiscoveryWatchTimeout)
		inner.Stop()
		if wantRelist {
			select {
			case event, ok := <-watcher.ResultChan():
				if !ok || event.Type != watch.Error {
					t.Fatalf("quiet watch close event = (%v, %v), want watch.Error", event.Type, ok)
				}
				status, ok := event.Object.(*metav1.Status)
				if !ok || status.Reason != metav1.StatusReasonExpired {
					t.Fatalf("quiet watch relist status = %#v, want Expired", event.Object)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for relist request")
			}
		}
		if _, ok := <-watcher.ResultChan(); ok {
			t.Fatal("quiet watch emitted an unexpected event")
		}
		watcher.Stop()
	}

	// The first clean timeout leaves a minute before the freshness deadline.
	closeWatch(false)
	if !health.Healthy() {
		t.Fatal("first quiet timeout should not be stale yet")
	}
	// The second timeout is two minutes after the last list, so it asks
	// client-go to relist before the three-minute deadline.
	closeWatch(true)
	if !health.Healthy() {
		t.Fatal("discovery turned stale before its deadline")
	}
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("relist: %v", err)
	}

	// A second pair of quiet timeouts asks for another relist at the same
	// point; without that relist the cache goes stale after three minutes.
	closeWatch(false)
	closeWatch(true)
	now = now.Add(kubernetesDiscoveryMaxStaleness - kubernetesDiscoveryWatchTimeout + time.Second)
	if health.Healthy() {
		t.Fatal("quiet watch timeouts kept discovery healthy without a complete relist")
	}
}

func TestInformerHealthQuietWatchRelistsWithMarginBeforeStaleness(t *testing.T) {
	now := time.Unix(2_700, 0)
	health := newInformerHealth(func() time.Time { return now })
	var nextWatch *watch.FakeWatcher
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return nextWatch, nil
		},
	})
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}

	openWatch := func() watch.Interface {
		t.Helper()
		nextWatch = watch.NewFake()
		watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
		if err != nil {
			t.Fatalf("watch: %v", err)
		}
		return watcher
	}

	// Last evidence is a watch event at t=1s. The first quiet timeout at
	// t=60s (age 59s) is below the relist threshold. The second at t=120s
	// (age 119s) is still under maxStaleness-watchTimeout, but it must already
	// request a relist so a health-check period remains for the list.
	now = now.Add(time.Second)
	watcher := openWatch()
	go nextWatch.Add(&corev1.Pod{})
	select {
	case event, ok := <-watcher.ResultChan():
		if !ok || event.Type == watch.Error {
			t.Fatalf("watch event delivery = (%v, %v), want a non-error event", event.Type, ok)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for forwarded watch event")
	}
	now = now.Add(kubernetesDiscoveryWatchTimeout - time.Second)
	nextWatch.Stop()
	if _, ok := <-watcher.ResultChan(); ok {
		t.Fatal("quiet watch before the relist threshold emitted an unexpected event")
	}
	watcher.Stop()

	watcher = openWatch()
	now = now.Add(kubernetesDiscoveryWatchTimeout)
	nextWatch.Stop()
	select {
	case event, ok := <-watcher.ResultChan():
		if !ok || event.Type != watch.Error {
			t.Fatalf("watch close event = (%v, %v), want watch.Error", event.Type, ok)
		}
		status, ok := event.Object.(*metav1.Status)
		if !ok || status.Reason != metav1.StatusReasonExpired {
			t.Fatalf("relist status = %#v, want Expired", event.Object)
		}
	case <-time.After(time.Second):
		t.Fatal("watch closing just before the freshness threshold did not request a relist")
	}
	if _, ok := <-watcher.ResultChan(); ok {
		t.Fatal("watch emitted an unexpected event after its relist request")
	}
	watcher.Stop()
}

func TestInformerHealthRequiresCompleteList(t *testing.T) {
	now := time.Unix(2_600, 0)
	health := newInformerHealth(func() time.Time { return now })
	calls := 0
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			calls++
			switch calls {
			case 1:
				return &corev1.PodList{ListMeta: metav1.ListMeta{Continue: "next-page"}}, nil
			case 2:
				return nil, errors.New("continuation page failed")
			default:
				return &corev1.PodList{}, nil
			}
		},
	})

	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("first page: %v", err)
	}
	if health.Healthy() {
		t.Fatal("a list page with a continuation token refreshed discovery health")
	}
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err == nil {
		t.Fatal("expected continuation page failure")
	}
	if health.Healthy() {
		t.Fatal("a failed continuation page refreshed discovery health")
	}
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("complete list: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("a complete list did not restore discovery health")
	}
}

func TestInformerHealthIgnoresRepeatedShortEmptyWatches(t *testing.T) {
	now := time.Unix(3_000, 0)
	health := newInformerHealth(func() time.Time { return now })
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return watch.NewFake(), nil
		},
	})
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("successful initial list did not make discovery healthy")
	}

	for range 100 {
		now = now.Add(2 * time.Second)
		watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
		if err != nil {
			t.Fatalf("short watch: %v", err)
		}
		watcher.Stop()
	}
	if health.Healthy() {
		t.Fatal("repeated short empty watches kept discovery healthy past max staleness")
	}
}

func TestInformerHealthMarksWatchEvents(t *testing.T) {
	now := time.Unix(4_000, 0)
	health := newInformerHealth(func() time.Time { return now })
	fakeWatch := watch.NewFake()
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return fakeWatch, nil
		},
	})
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}
	now = now.Add(kubernetesDiscoveryMaxStaleness + time.Second)
	if health.Healthy() {
		t.Fatal("discovery stayed healthy without new evidence")
	}

	watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	defer watcher.Stop()
	go fakeWatch.Add(&corev1.Pod{})
	select {
	case <-watcher.ResultChan():
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for forwarded watch event")
	}
	waitForInformerHealth(t, health, true)

	now = now.Add(kubernetesDiscoveryMaxStaleness + time.Second)
	if health.Healthy() {
		t.Fatal("discovery stayed healthy without new evidence")
	}
	go fakeWatch.Action(watch.Bookmark, &corev1.Pod{})
	select {
	case <-watcher.ResultChan():
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for forwarded bookmark event")
	}
	waitForInformerHealth(t, health, true)
}

func waitForInformerHealth(t *testing.T, health *informerHealth, want bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for health.Healthy() != want {
		if time.Now().After(deadline) {
			t.Fatalf("discovery Healthy() = %v, want %v", health.Healthy(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestInformerHealthDoesNotMarkWatchError(t *testing.T) {
	now := time.Unix(5_000, 0)
	health := newInformerHealth(func() time.Time { return now })
	fakeWatch := watch.NewFake()
	wrapped := health.wrap("endpointslices", &cache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			return &corev1.PodList{}, nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			return fakeWatch, nil
		},
	})
	if _, err := wrapped.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list: %v", err)
	}
	now = now.Add(kubernetesDiscoveryMaxStaleness + time.Second)
	if health.Healthy() {
		t.Fatal("discovery stayed healthy without new evidence")
	}

	watcher, err := wrapped.WatchFunc(metav1.ListOptions{})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	defer watcher.Stop()
	go fakeWatch.Error(&metav1.Status{Status: metav1.StatusFailure, Code: http.StatusGone})
	select {
	case event := <-watcher.ResultChan():
		if event.Type != watch.Error {
			t.Fatalf("event type = %v, want %v", event.Type, watch.Error)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for forwarded watch error")
	}
	select {
	case _, ok := <-watcher.ResultChan():
		if ok {
			t.Fatal("watch wrapper emitted an event after watch error")
		}
	case <-time.After(time.Second):
		t.Fatal("watch wrapper did not close after watch error")
	}
	if health.Healthy() {
		t.Fatal("a delivered watch error refreshed discovery health")
	}
}

func TestInformerHealthUsesStalestInformerAndRejectsFailedRefresh(t *testing.T) {
	now := time.Unix(2_000, 0)
	health := newInformerHealth(func() time.Time { return now })
	list := func(metav1.ListOptions) (runtime.Object, error) { return &corev1.PodList{}, nil }
	ignoreListFails := false
	endpointSlices := health.wrap("endpointslices", &cache.ListWatch{ListFunc: list})
	ignorePods := health.wrap("ignore-pods", &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
			if ignoreListFails {
				return nil, errors.New("synthetic apiserver failure")
			}
			return list(options)
		},
	})

	if _, err := endpointSlices.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list endpointslices: %v", err)
	}
	if health.Healthy() {
		t.Fatal("one successful informer hid an informer that never synchronized")
	}
	if _, err := ignorePods.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("list ignore-pods: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("all enabled informers synchronized but discovery is unhealthy")
	}

	now = now.Add(2 * time.Minute)
	if _, err := endpointSlices.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("refresh endpointslices: %v", err)
	}
	now = now.Add(time.Minute + time.Second)
	if health.Healthy() {
		t.Fatal("a fresh endpointslices informer hid the stale pod informer")
	}
	ignoreListFails = true
	if _, err := ignorePods.ListFunc(metav1.ListOptions{}); err == nil {
		t.Fatal("expected synthetic list failure")
	}
	if health.Healthy() {
		t.Fatal("a failed list refreshed discovery health")
	}
	ignoreListFails = false
	if _, err := ignorePods.ListFunc(metav1.ListOptions{}); err != nil {
		t.Fatalf("recover ignore-pods: %v", err)
	}
	if !health.Healthy() {
		t.Fatal("successful recovery did not restore discovery health")
	}
}

func TestDiscoveryHealthCallbackReportsCurrentFreshness(t *testing.T) {
	discovery, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		defaultDiscoveryCfg,
		nil,
		NewAtomicNodeRegistry(nil, 30*time.Second),
		fake.NewSimpleClientset(),
		nil,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}
	var statuses []bool
	discovery.SetHealthCallback(func(serving bool) {
		statuses = append(statuses, serving)
	})
	discovery.reportHealth(context.Background())
	discovery.health.mark("endpointslices")
	discovery.reportHealth(context.Background())
	if len(statuses) != 2 || statuses[0] || !statuses[1] {
		t.Fatalf("health callbacks = %v, want [false true]", statuses)
	}
}

func TestDiscoveryRunReportsInitialAndSynchronizedHealth(t *testing.T) {
	discovery, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		defaultDiscoveryCfg,
		nil,
		NewAtomicNodeRegistry(nil, 30*time.Second),
		fake.NewSimpleClientset(discoveryReadyFixture()),
		nil,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}
	statuses := make(chan bool, 4)
	discovery.SetHealthCallback(func(serving bool) {
		statuses <- serving
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- discovery.Run(ctx) }()
	for _, want := range []bool{false, true} {
		select {
		case got := <-statuses:
			if got != want {
				t.Fatalf("health status = %v, want %v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for health status %v", want)
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func TestDiscoveryHealthCallbackSkipsCanceledContext(t *testing.T) {
	discovery, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		defaultDiscoveryCfg,
		nil,
		NewAtomicNodeRegistry(nil, 30*time.Second),
		fake.NewSimpleClientset(),
		nil,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}
	called := false
	discovery.SetHealthCallback(func(bool) { called = true })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	discovery.reportHealth(ctx)
	if called {
		t.Fatal("health callback ran after shutdown cancellation")
	}
}

func TestDiscoveryHealthIncludesAffinityPodInformer(t *testing.T) {
	discovery, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		defaultDiscoveryCfg,
		[]string{"pool"},
		NewAtomicNodeRegistry(nil, 30*time.Second),
		fake.NewSimpleClientset(),
		nil,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}

	discovery.health.mark("endpointslices")
	if discovery.health.Healthy() {
		t.Fatal("endpoint freshness hid the uninitialized affinity informer")
	}
	discovery.health.mark("affinity-pods")
	if !discovery.health.Healthy() {
		t.Fatal("fresh endpoint and affinity informers should be healthy")
	}

	discovery.health.mu.RLock()
	defer discovery.health.mu.RUnlock()
	if len(discovery.health.lastSuccess) != 2 {
		t.Fatalf("tracked informers = %v, want endpoint and affinity only", discovery.health.lastSuccess)
	}
}
