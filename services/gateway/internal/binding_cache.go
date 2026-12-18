package gateway

import (
	"context"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"golang.org/x/sync/singleflight"
)

const bindingCachePruneInterval = time.Minute

type bindingCacheEntry struct {
	node      *schedulerv1.Node
	expiresAt time.Time
}

type bindingCache struct {
	ttl            time.Duration
	requestTimeout time.Duration
	now            func() time.Time

	mu        sync.Mutex
	entries   map[string]bindingCacheEntry
	nextPrune time.Time
	lookups   singleflight.Group
}

func newBindingCache(ttl, requestTimeout time.Duration) *bindingCache {
	if ttl <= 0 {
		return nil
	}
	return &bindingCache{
		ttl:            ttl,
		requestTimeout: requestTimeout,
		now:            time.Now,
		entries:        make(map[string]bindingCacheEntry),
	}
}

func (c *bindingCache) lookup(ctx context.Context, sandboxID string, fetch func(context.Context) (*schedulerv1.Node, error)) (*schedulerv1.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if node := c.get(sandboxID, c.now()); node != nil {
		recordGatewayBindingCacheLookup(true)
		return node, nil
	}
	recordGatewayBindingCacheLookup(false)

	resultCh := c.lookups.DoChan(sandboxID, func() (any, error) {
		// A previous flight may have filled the entry between the first check
		// and joining this flight.
		if node := c.get(sandboxID, c.now()); node != nil {
			return node, nil
		}
		// One caller disconnecting must not cancel the RPC for every waiter.
		// Keep its metadata, and bound the detached lookup when configured.
		fetchCtx := context.WithoutCancel(ctx)
		var cancel context.CancelFunc
		if c.requestTimeout > 0 {
			fetchCtx, cancel = context.WithTimeout(fetchCtx, c.requestTimeout)
		} else {
			fetchCtx, cancel = context.WithCancel(fetchCtx)
		}
		defer cancel()
		node, err := fetch(fetchCtx)
		if err == nil && node != nil {
			c.put(sandboxID, node, c.now())
		}
		return node, err
	})

	select {
	case result := <-resultCh:
		if result.Err != nil {
			return nil, result.Err
		}
		node, _ := result.Val.(*schedulerv1.Node)
		return node, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *bindingCache) get(sandboxID string, now time.Time) *schedulerv1.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	entry, ok := c.entries[sandboxID]
	if !ok {
		return nil
	}
	if !now.Before(entry.expiresAt) {
		delete(c.entries, sandboxID)
		return nil
	}
	return entry.node
}

func (c *bindingCache) put(sandboxID string, node *schedulerv1.Node, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(now)
	c.entries[sandboxID] = bindingCacheEntry{node: node, expiresAt: now.Add(c.ttl)}
}

func (c *bindingCache) pruneExpiredLocked(now time.Time) {
	if now.Before(c.nextPrune) {
		return
	}
	for id, entry := range c.entries {
		if !now.Before(entry.expiresAt) {
			delete(c.entries, id)
		}
	}
	c.nextPrune = now.Add(bindingCachePruneInterval)
}
