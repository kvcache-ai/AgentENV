package scheduler

import (
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

const (
	kubernetesDiscoveryMaxStaleness      = 3 * time.Minute
	kubernetesDiscoveryWatchTimeout      = time.Minute
	kubernetesDiscoveryHealthCheckPeriod = 30 * time.Second
)

// informerHealth tracks successful lists and delivered watch events or
// bookmarks. A watch open or close is not freshness by itself: a proxy can
// repeatedly accept and drop empty watches, and a hung watch must not refresh
// itself on a local timer or when it finally disconnects.
type informerHealth struct {
	now         func() time.Time
	mu          sync.RWMutex
	lastSuccess map[string]time.Time
}

type informerHealthWatch struct {
	inner       watch.Interface
	events      chan watch.Event
	stopCh      chan struct{}
	stopped     chan struct{}
	stopOnce    sync.Once
	mark        func()
	needsRelist func() bool
}

func newInformerHealthWatch(inner watch.Interface, mark func(), needsRelist func() bool) *informerHealthWatch {
	w := &informerHealthWatch{
		inner:       inner,
		events:      make(chan watch.Event),
		stopCh:      make(chan struct{}),
		stopped:     make(chan struct{}),
		mark:        mark,
		needsRelist: needsRelist,
	}
	go w.forward()
	return w
}

func (w *informerHealthWatch) ResultChan() <-chan watch.Event {
	return w.events
}

func (w *informerHealthWatch) Stop() {
	w.stopOnce.Do(func() {
		close(w.stopCh)
		w.inner.Stop()
		<-w.stopped
	})
}

func (w *informerHealthWatch) forward() {
	defer close(w.stopped)
	defer close(w.events)
	inner := w.inner.ResultChan()
	for {
		select {
		case event, ok := <-inner:
			if !ok {
				if w.needsRelist != nil && w.needsRelist() {
					// Force client-go to relist before freshness expires instead of
					// relying on optional bookmarks or reopening an idle watch.
					select {
					case w.events <- watch.Event{
						Type: watch.Error,
						Object: &metav1.Status{
							Status:  metav1.StatusFailure,
							Reason:  metav1.StatusReasonExpired,
							Code:    410,
							Message: "relist to refresh discovery health",
						},
					}:
					case <-w.stopCh:
					}
				}
				return
			}
			select {
			case w.events <- event:
				if event.Type == watch.Error {
					return
				}
				w.mark()
			case <-w.stopCh:
				return
			}
		case <-w.stopCh:
			return
		}
	}
}

func newInformerHealth(now func() time.Time) *informerHealth {
	return &informerHealth{now: now, lastSuccess: make(map[string]time.Time)}
}

func (h *informerHealth) wrap(name string, listWatch *cache.ListWatch) *cache.ListWatch {
	h.mu.Lock()
	h.lastSuccess[name] = time.Time{}
	h.mu.Unlock()

	wrapped := *listWatch
	wrapped.ListFunc = func(options metav1.ListOptions) (runtime.Object, error) {
		object, err := listWatch.ListFunc(options)
		if err == nil && listIsComplete(object) {
			h.mark(name)
		}
		return object, err
	}
	wrapped.WatchFunc = func(options metav1.ListOptions) (watch.Interface, error) {
		timeoutSeconds := int64(kubernetesDiscoveryWatchTimeout / time.Second)
		options.TimeoutSeconds = &timeoutSeconds
		options.AllowWatchBookmarks = true
		watcher, err := listWatch.WatchFunc(options)
		if err != nil {
			return nil, err
		}
		return newInformerHealthWatch(
			watcher,
			func() { h.mark(name) },
			func() bool { return h.needsRelist(name) },
		), nil
	}
	return &wrapped
}

func listIsComplete(object runtime.Object) bool {
	accessor, err := meta.ListAccessor(object)
	if err != nil {
		return false
	}
	return accessor.GetContinue() == ""
}

func (h *informerHealth) needsRelist(name string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	lastSuccess := h.lastSuccess[name]
	// Reserve one health-check period for the relist itself: a watch can
	// close up to a full watch timeout after the threshold, so waiting until
	// maxStaleness-watchTimeout leaves no time for reconnect backoff and the
	// LIST before the next health check reports staleness.
	return lastSuccess.IsZero() ||
		h.now().Sub(lastSuccess) >= kubernetesDiscoveryMaxStaleness-kubernetesDiscoveryWatchTimeout-kubernetesDiscoveryHealthCheckPeriod
}

func (h *informerHealth) mark(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastSuccess[name] = h.now()
}

func (h *informerHealth) Healthy() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.lastSuccess) == 0 {
		return false
	}
	now := h.now()
	for _, lastSuccess := range h.lastSuccess {
		if lastSuccess.IsZero() || now.Sub(lastSuccess) > kubernetesDiscoveryMaxStaleness {
			return false
		}
	}
	return true
}
