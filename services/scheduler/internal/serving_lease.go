package scheduler

import (
	"context"
	"sync"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// leaseServingWindow bounds how long the local replica can admit RPCs after
// a confirmed Lease write. client-go still decides when a standby may acquire.
type leaseServingWindow struct {
	mu       sync.Mutex
	deadline time.Time
	timer    *time.Timer
	closed   bool
}

func (w *leaseServingWindow) canServe() bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return !w.closed && time.Now().Before(w.deadline)
}

func (w *leaseServingWindow) confirm(start time.Time, budget time.Duration, expire func()) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Count from the start of the write, since the API server may commit well
	// before we receive the response. A late response must not reopen the gate.
	next := start.Add(budget)
	now := time.Now()
	if w.closed || !now.Before(next) || (!w.deadline.IsZero() && !now.Before(w.deadline)) {
		return false
	}

	if w.timer != nil {
		w.timer.Stop()
	}
	w.deadline = next
	w.timer = time.AfterFunc(time.Until(next), func() {
		// A previous timer can race a successful renewal. Check the latest
		// deadline before canceling the election.
		if !w.canServe() {
			expire()
		}
	})
	return true
}

func (w *leaseServingWindow) close() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed = true
	if w.timer != nil {
		w.timer.Stop()
	}
}

// The election loop is the only writer to the serving deadline. Delegating
// Get and the Lease writes keeps client-go's observation and CAS behavior.
type servingLeaseLock struct {
	resourcelock.Interface
	window *leaseServingWindow
	budget time.Duration
	expire context.CancelFunc
}

func (l *servingLeaseLock) Create(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	start := time.Now()
	return l.afterWrite(start, l.Interface.Create(ctx, record))
}

func (l *servingLeaseLock) Update(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	start := time.Now()
	return l.afterWrite(start, l.Interface.Update(ctx, record))
}

func (l *servingLeaseLock) afterWrite(start time.Time, err error) error {
	if err != nil {
		return err
	}
	if !l.window.confirm(start, l.budget, l.expire) {
		l.expire()
		return context.DeadlineExceeded
	}
	return nil
}
