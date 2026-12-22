package events

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// Consumer is a partitioned, ordered, at-least-once consumer on Redis Streams:
//   - each partition is owned by exactly one instance at a time (Redis lease) => per-product ordering;
//   - messages are acked only after the (idempotent) handler succeeded;
//   - on takeover the new owner first XAUTOCLAIMs the previous owner's pending messages;
//   - poison messages are retried with backoff, then moved to dlq:<group> and acked so the partition keeps flowing.
type Consumer struct {
	Group         string
	Topic         Topic
	Partitions    int
	LeaseTTL      time.Duration
	MaxDeliveries int
	Redis         *redis.Client
	Log           *slog.Logger
	Metrics       *metrics.Registry
	Handler       func(ctx context.Context, e Envelope) error
	LogSample     float64 // share of requests whose applied events are logged
	// OnBatchRead is a chaos hook: called after a batch is read, before it is processed/acked.
	OnBatchRead func(n int) error

	id      string
	mu      sync.Mutex
	owned   map[string]bool
	reclaim map[string]bool
}

func (c *Consumer) ID() string { return c.id }

// Run blocks until ctx is cancelled. Leases are released on clean exit; a crash leaves them to expire.
func (c *Consumer) Run(ctx context.Context) error {
	c.id = c.Group + "-" + ownerID()
	c.owned, c.reclaim = map[string]bool{}, map[string]bool{}
	if c.MaxDeliveries == 0 {
		c.MaxDeliveries = 5
	}
	streams := AllStreams(c.Topic, c.Partitions)
	consumed := c.Metrics.Counter("events_consumed_total", "Events consumed", "group", "type", "result")
	e2e := c.Metrics.Histogram("event_end_to_end_seconds", "Event occurred_at -> applied", []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}, "group")
	ownedGauge := c.Metrics.Gauge("consumer_partitions_owned", "Partitions owned by this consumer", "group")

	for _, s := range streams {
		if err := c.Redis.XGroupCreateMkStream(ctx, s, c.Group, "0").Err(); err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
			return err
		}
	}
	refresh := func() {
		for _, s := range streams {
			ok := AcquireOrRenew(ctx, c.Redis, c.leaseKey(s), c.id, c.LeaseTTL)
			c.mu.Lock()
			switch {
			case ok && !c.owned[s]:
				c.owned[s], c.reclaim[s] = true, true
				c.Log.Info("partition lease acquired", "event", "partition_acquired", "group", c.Group, "stream", s)
			case !ok && c.owned[s]:
				delete(c.owned, s)
				c.Log.Warn("partition lease lost", "event", "partition_lost", "group", c.Group, "stream", s)
			}
			ownedGauge.WithLabelValues(c.Group).Set(float64(len(c.owned)))
			c.mu.Unlock()
		}
	}
	refresh()
	leaseCtx, stopLeases := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(c.LeaseTTL / 3)
		defer t.Stop()
		for {
			select {
			case <-leaseCtx.Done():
				return
			case <-t.C:
				refresh()
			}
		}
	}()
	defer func() {
		stopLeases()
		c.mu.Lock()
		for s := range c.owned {
			ReleaseLease(context.Background(), c.Redis, c.leaseKey(s), c.id)
		}
		c.mu.Unlock()
	}()

	handle := func(stream string, m redis.XMessage) {
		raw, _ := m.Values["e"].(string)
		var e Envelope
		if err := json.Unmarshal([]byte(raw), &e); err != nil {
			c.toDLQ(ctx, stream, m.ID, raw, "unparseable", nil)
			consumed.WithLabelValues(c.Group, "unknown", "dlq").Inc()
			return
		}
		hctx := reqctx.With(ctx, reqctx.Info{CorrelationID: firstNonEmpty(e.CorrelationID, e.EventID.String())})
		var lastErr error
		for attempt := 1; attempt <= c.MaxDeliveries; attempt++ {
			if lastErr = c.Handler(hctx, e); lastErr == nil {
				_ = c.Redis.XAck(ctx, stream, c.Group, m.ID).Err()
				consumed.WithLabelValues(c.Group, e.Type, "ok").Inc()
				e2e.WithLabelValues(c.Group).Observe(time.Since(e.OccurredAt).Seconds())
				if reqctx.Sampled(e.CorrelationID, c.LogSample) {
					c.Log.InfoContext(hctx, "event applied", "event", "event_applied", "group", c.Group, "type", e.Type, "event_id", e.EventID, "after_ms", time.Since(e.OccurredAt).Milliseconds())
				}
				return
			}
			if ctx.Err() != nil {
				return // shutting down: leave un-acked, the next owner reclaims it
			}
			consumed.WithLabelValues(c.Group, e.Type, "retry").Inc()
			c.Log.WarnContext(hctx, "event handler failed, retrying", "event", "consumer_retry", "group", c.Group, "type", e.Type, "event_id", e.EventID, "attempt", attempt, "err", lastErr.Error())
			sleep(ctx, min(2*time.Second, time.Duration(50<<attempt)*time.Millisecond))
		}
		c.toDLQ(hctx, stream, m.ID, raw, lastErr.Error(), &e)
		consumed.WithLabelValues(c.Group, e.Type, "dlq").Inc()
	}

	for ctx.Err() == nil {
		c.mu.Lock()
		var toReclaim, list []string
		for s := range c.reclaim {
			toReclaim = append(toReclaim, s)
		}
		c.reclaim = map[string]bool{}
		for _, s := range streams { // stable order
			if c.owned[s] {
				list = append(list, s)
			}
		}
		c.mu.Unlock()
		for _, s := range toReclaim {
			c.reclaimPending(ctx, s, handle)
		}
		if len(list) == 0 {
			sleep(ctx, 500*time.Millisecond)
			continue
		}
		args := append(append([]string{}, list...), repeat(">", len(list))...)
		res, err := c.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{Group: c.Group, Consumer: c.id, Streams: args, Count: 200, Block: 500 * time.Millisecond}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) || ctx.Err() != nil {
				continue
			}
			if strings.Contains(err.Error(), "NOGROUP") {
				for _, s := range list {
					_ = c.Redis.XGroupCreateMkStream(ctx, s, c.Group, "0").Err()
				}
			} else {
				sleep(ctx, 200*time.Millisecond)
			}
			continue
		}
		if c.OnBatchRead != nil {
			n := 0
			for _, s := range res {
				n += len(s.Messages)
			}
			if err := c.OnBatchRead(n); err != nil {
				return err // simulated crash: in-flight messages stay pending
			}
		}
		// Partitions in parallel; messages within a partition strictly in order.
		var wg sync.WaitGroup
		for _, s := range res {
			wg.Add(1)
			go func(s redis.XStream) {
				defer wg.Done()
				for _, m := range s.Messages {
					handle(s.Stream, m)
				}
			}(s)
		}
		wg.Wait()
	}
	return nil
}

func (c *Consumer) leaseKey(stream string) string { return "lease:" + c.Group + ":" + stream }

func (c *Consumer) reclaimPending(ctx context.Context, stream string, handle func(string, redis.XMessage)) {
	start := "0-0"
	for ctx.Err() == nil {
		msgs, next, err := c.Redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: stream, Group: c.Group, Consumer: c.id, MinIdle: 0, Start: start, Count: 200}).Result()
		if err != nil {
			c.Log.Error("reclaim failed", "group", c.Group, "stream", stream, "err", err.Error())
			return
		}
		if len(msgs) > 0 {
			c.Log.Info("reclaimed pending messages from previous owner", "event", "pending_reclaimed", "group", c.Group, "stream", stream, "count", len(msgs))
		}
		for _, m := range msgs {
			handle(stream, m)
		}
		if next == "0-0" || next == "" {
			return
		}
		start = next
	}
}

// toDLQ parks a message that keeps failing. It is acked only once it is safely parked; while the queue cannot take
// it (Redis full or away) this partition waits, so the message is neither lost nor overtaken.
func (c *Consumer) toDLQ(ctx context.Context, stream, id, raw, reason string, e *Envelope) {
	for {
		err := c.Redis.XAdd(ctx, &redis.XAddArgs{Stream: DLQName(c.Group), Values: map[string]any{
			"e": raw, "stream": stream, "msg_id": id, "error": reason, "failed_at": time.Now().UTC().Format(time.RFC3339Nano),
		}}).Err()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return // shutting down: still pending, the next owner retries it
		}
		c.Log.ErrorContext(ctx, "dead-letter queue unavailable, retrying", "event", "consumer_dlq_unavailable", "group", c.Group, "stream", stream, "err", err.Error())
		sleep(ctx, time.Second)
	}
	_ = c.Redis.XAck(ctx, stream, c.Group, id).Err()
	typ, eid := "", ""
	if e != nil {
		typ, eid = e.Type, e.EventID.String()
	}
	c.Log.ErrorContext(ctx, "event moved to dead-letter queue", "event", "consumer_dlq", "group", c.Group, "type", typ, "event_id", eid, "stream", stream, "err", reason)
}

func repeat(s string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = s
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
