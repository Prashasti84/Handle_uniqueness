// Package cache holds the "taken" caches. Only TAKEN answers are ever cached:
// a name that is free now can be claimed a millisecond later, so caching
// "available" would be wrong. The Bloom filter already acts as the
// "available" fast path.
package cache

import (
	"context"
	"errors"
	"sync"
	"time"

	"handleuniq/internal/resp"
)

// Taken is a cache of keys known to be taken.
type Taken interface {
	IsTaken(ctx context.Context, key string) (bool, error)
	MarkTaken(ctx context.Context, key string, ttl time.Duration) error
	// Forget drops a key when its handle is released (production: driven by
	// the stream's delete event in every region).
	Forget(ctx context.Context, key string) error
}

// Local is a bounded in-process TTL cache (the per-pod LRU for hot names
// like "john" or "admin"). When full it evicts an arbitrary entry, which is
// fine for a cache whose misses are cheap.
type Local struct {
	mu    sync.Mutex
	max   int
	items map[string]time.Time
	now   func() time.Time
}

func NewLocal(max int, now func() time.Time) *Local {
	if now == nil {
		now = time.Now
	}
	return &Local{max: max, items: make(map[string]time.Time, max), now: now}
}

func (l *Local) IsTaken(_ context.Context, key string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	exp, ok := l.items[key]
	if !ok {
		return false, nil
	}
	if l.now().After(exp) {
		delete(l.items, key)
		return false, nil
	}
	return true, nil
}

func (l *Local) MarkTaken(_ context.Context, key string, ttl time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.items[key]; !ok && len(l.items) >= l.max {
		for k := range l.items { // map iteration order is random: random eviction
			delete(l.items, k)
			break
		}
	}
	l.items[key] = l.now().Add(ttl)
	return nil
}

func (l *Local) Forget(_ context.Context, key string) error {
	l.mu.Lock()
	delete(l.items, key)
	l.mu.Unlock()
	return nil
}

// Redis is the shared regional taken-cache: "taken:{key}" with a TTL.
type Redis struct{ c *resp.Client }

func NewRedis(c *resp.Client) *Redis { return &Redis{c: c} }

func (r *Redis) IsTaken(ctx context.Context, key string) (bool, error) {
	_, err := r.c.Do(ctx, "GET", "taken:"+key)
	if errors.Is(err, resp.Nil) {
		return false, nil
	}
	return err == nil, err
}

func (r *Redis) MarkTaken(ctx context.Context, key string, ttl time.Duration) error {
	_, err := r.c.Do(ctx, "SET", "taken:"+key, "1", "EX", int(ttl.Seconds()))
	return err
}

func (r *Redis) Forget(ctx context.Context, key string) error {
	_, err := r.c.Do(ctx, "DEL", "taken:"+key)
	return err
}
