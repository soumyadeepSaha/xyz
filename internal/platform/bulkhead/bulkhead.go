// Package bulkhead caps concurrent work per key (e.g. per hot SKU) with a bounded wait queue,
// so one flash product cannot exhaust the DB pool; overflow is shed with 429 (backpressure).
package bulkhead

import (
	"context"
	"sync"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
)

type slot struct {
	sem     chan struct{}
	waiting int
}

type Keyed struct {
	mu          sync.Mutex
	slots       map[string]*slot
	concurrency int
	maxQueue    int
	maxWait     time.Duration
}

func New(concurrency, maxQueue int, maxWait time.Duration) *Keyed {
	return &Keyed{slots: map[string]*slot{}, concurrency: concurrency, maxQueue: maxQueue, maxWait: maxWait}
}

// Do runs fn holding one of the key's slots, or returns a 429 error if the queue is full / wait times out.
func (b *Keyed) Do(ctx context.Context, key string, fn func() error) error {
	b.mu.Lock()
	s, ok := b.slots[key]
	if !ok {
		s = &slot{sem: make(chan struct{}, b.concurrency)}
		b.slots[key] = s
	}
	select {
	case s.sem <- struct{}{}:
		b.mu.Unlock()
	default:
		if s.waiting >= b.maxQueue {
			b.mu.Unlock()
			return apperr.TooMany(1, "backpressure").WithDetails(map[string]any{"key": key})
		}
		s.waiting++
		b.mu.Unlock()
		t := time.NewTimer(b.maxWait)
		defer t.Stop()
		select {
		case s.sem <- struct{}{}:
			b.mu.Lock()
			s.waiting--
			b.mu.Unlock()
		case <-t.C:
			b.mu.Lock()
			s.waiting--
			b.mu.Unlock()
			return apperr.TooMany(1, "backpressure_timeout")
		case <-ctx.Done():
			b.mu.Lock()
			s.waiting--
			b.mu.Unlock()
			return ctx.Err()
		}
	}
	defer func() { <-s.sem }()
	return fn()
}

// Full reports whether the key's queue is full, so a caller can be refused before any other work is done for it.
func (b *Keyed) Full(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.slots[key]
	return ok && s.waiting >= b.maxQueue
}

// Queued returns the number of callers currently waiting across all keys.
func (b *Keyed) Queued() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, s := range b.slots {
		n += s.waiting
	}
	return n
}
