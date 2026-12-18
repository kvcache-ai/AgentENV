package scheduler

import (
	"sync"
	"time"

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

// informerHealth tracks successful lists, delivered watch events, and quiet
// watches that stay open until their server timeout closes them. A bare watch
// open is not freshness: a proxy can repeatedly accept and drop empty watches,
// and a hung watch must not refresh itself on a local timer.
type informerHealth struct {
	now         func() time.Time
	mu          sync.RWMutex
	lastSuccess map[string]time.Time
}

type informerHealthWatch struct {
	inner    watch.Interface
	events   chan watch.Event
	stopCh   chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once
	now      func() time.Time
	started  time.Time
	mark     func()
}

func newInformerHealthWatch(inner watch.Interface, now func() time.Time, mark func()) *informerHealthWatch {
	w := &informerHealthWatch{
		inner:   inner,
		events:  make(chan watch.Event),
		stopCh:  make(chan struct{}),
		stopped: make(chan struct{}),
		now:     now,
		started: now(),
		mark:    mark,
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
				// A server closes a quiet watch at its negotiated timeout.
				if w.now().Sub(w.started) >= kubernetesDiscoveryWatchTimeout-time.Second {
					w.mark()
				}
				return
			}
			w.mark()
			select {
			case w.events <- event:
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
		if err == nil {
			h.mark(name)
		}
		return object, err
	}
	wrapped.WatchFunc = func(options metav1.ListOptions) (watch.Interface, error) {
		timeoutSeconds := int64(kubernetesDiscoveryWatchTimeout / time.Second)
		options.TimeoutSeconds = &timeoutSeconds
		watcher, err := listWatch.WatchFunc(options)
		if err != nil {
			return nil, err
		}
		return newInformerHealthWatch(watcher, h.now, func() { h.mark(name) }), nil
	}
	return &wrapped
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
