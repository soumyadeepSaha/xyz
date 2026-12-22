package events

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
)

var renewScript = redis.NewScript(`if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) else return 0 end`)
var releaseScript = redis.NewScript(`if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end`)

// AcquireOrRenew holds a Redis lease (owner-checked renew, else SET NX PX).
func AcquireOrRenew(ctx context.Context, rdb *redis.Client, key, owner string, ttl time.Duration) bool {
	if n, err := renewScript.Run(ctx, rdb, []string{key}, owner, ttl.Milliseconds()).Int(); err == nil && n == 1 {
		return true
	}
	ok, err := rdb.SetNX(ctx, key, owner, ttl).Result()
	return err == nil && ok
}

func ReleaseLease(ctx context.Context, rdb *redis.Client, key, owner string) {
	_ = releaseScript.Run(ctx, rdb, []string{key}, owner).Err()
}

func ownerID() string {
	h, _ := os.Hostname()
	return fmt.Sprintf("%s-%d-%s", h, os.Getpid(), uuid.NewString()[:8])
}

// Relay drains <schema>.outbox in id order into the partitioned streams.
// One leader per schema (Redis lease). Rows are marked published only after XADD succeeded, so a crash
// in between yields a duplicate (consumers dedupe), never a loss. Published rows stay as the event log, so the
// leader also removes events from the streams once every consumer confirmed them, and stops publishing while a
// consumer is far behind: waiting events cost cheap disk in Postgres instead of scarce memory in Redis.
// No LISTEN/NOTIFY on purpose: NOTIFY serialises commits cluster-wide; at peak the relay never idles anyway.
type Relay struct {
	Pool       *pgxpool.Pool
	Redis      *redis.Client
	Schema     string // whitelisted: "inventory" | "checkout"
	Partitions int
	Keep       time.Duration // confirmed events stay in the stream this long (rewind, debugging)
	MaxBehind  int64         // pause publishing while the slowest consumer group is this many events behind
	Log        *slog.Logger
	Metrics    *metrics.Registry
	Batch      int
}

// topicOf: each schema's outbox feeds exactly one topic.
var topicOf = map[string]Topic{"inventory": TopicInventory, "checkout": TopicOrders}

func (r *Relay) Run(ctx context.Context) {
	if r.Schema != "inventory" && r.Schema != "checkout" {
		panic("relay: unknown schema " + r.Schema)
	}
	if r.Batch == 0 {
		r.Batch = 500
	}
	if r.Keep == 0 {
		r.Keep = time.Minute
	}
	if r.MaxBehind == 0 {
		r.MaxBehind = 100_000
	}
	owner := ownerID()
	leaseKey := "lease:outbox:" + r.Schema
	published := r.Metrics.Counter("outbox_published_total", "Events relayed from outbox to broker", "topic")
	backlog := r.Metrics.Gauge("outbox_backlog", "Unpublished outbox rows")
	delay := r.Metrics.Histogram("outbox_relay_delay_seconds", "Commit-to-publish delay", []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10})
	leader := false
	lastLease := time.Time{}
	lastBacklog := time.Time{}
	nextTidy := time.Time{}
	paused := false
	defer ReleaseLease(context.Background(), r.Redis, leaseKey, owner)
	for ctx.Err() == nil {
		if time.Since(lastLease) > time.Second {
			was := leader
			leader = AcquireOrRenew(ctx, r.Redis, leaseKey, owner, 3*time.Second)
			lastLease = time.Now()
			if leader && !was {
				r.Log.Info("outbox relay leadership acquired", "event", "relay_leader_acquired", "schema", r.Schema)
			}
		}
		if time.Since(lastBacklog) > 5*time.Second {
			var n int64
			if err := r.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s.outbox WHERE published_at IS NULL`, r.Schema)).Scan(&n); err == nil {
				backlog.WithLabelValues().Set(float64(n))
			}
			lastBacklog = time.Now()
		}
		if leader && time.Now().After(nextTidy) {
			paused = r.tidy(ctx, paused)
			nextTidy = time.Now().Add(10 * time.Second)
			if paused {
				nextTidy = time.Now().Add(time.Second) // look again soon, to resume quickly
			}
		}
		n := 0
		if leader && !paused {
			var err error
			n, err = r.DrainOnce(ctx, func(topic string, e Envelope) {
				published.WithLabelValues(topic).Inc()
				delay.WithLabelValues().Observe(time.Since(e.OccurredAt).Seconds())
			})
			if err != nil && ctx.Err() == nil {
				r.Log.Error("outbox relay failed; will retry", "event", "outbox_relay_error", "schema", r.Schema, "err", err.Error())
				sleep(ctx, 500*time.Millisecond)
			}
		}
		if n == 0 {
			if leader {
				sleep(ctx, 50*time.Millisecond)
			} else {
				sleep(ctx, time.Second)
			}
		}
	}
}

// tidy removes confirmed events and reports whether publishing should pause because a consumer is far behind.
func (r *Relay) tidy(ctx context.Context, wasPaused bool) bool {
	topic := topicOf[r.Schema]
	removed, behind, err := Tidy(ctx, r.Redis, topic, r.Partitions, r.Keep)
	if err != nil {
		if ctx.Err() == nil {
			r.Log.Warn("stream clean-up failed; will retry", "event", "stream_tidy_error", "topic", topic, "err", err.Error())
		}
		return wasPaused
	}
	r.Metrics.Counter("stream_events_removed_total", "Confirmed events removed from the streams", "topic").WithLabelValues(string(topic)).Add(float64(removed))
	r.Metrics.Gauge("stream_events_behind", "Events the slowest consumer group has not confirmed", "topic").WithLabelValues(string(topic)).Set(float64(behind))
	pause := behind > r.MaxBehind
	switch {
	case pause && !wasPaused:
		r.Log.Warn("outbox relay paused: a consumer is far behind, so new events wait in Postgres", "event", "relay_paused", "topic", topic, "behind", behind)
	case !pause && wasPaused:
		r.Log.Warn("outbox relay resumed: the consumer caught up", "event", "relay_resumed", "topic", topic, "behind", behind)
	}
	return pause
}

// DrainOnce publishes up to Batch unpublished rows; returns how many.
func (r *Relay) DrainOnce(ctx context.Context, onPublished func(topic string, e Envelope)) (int, error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT id, topic, partition_key, envelope FROM %s.outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.Schema), r.Batch)
	if err != nil {
		return 0, err
	}
	type row struct {
		id       int64
		topic    string
		key      string
		envelope []byte
	}
	var batch []row
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.id, &x.topic, &x.key, &x.envelope); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		return 0, tx.Commit(ctx)
	}
	pipe := r.Redis.Pipeline()
	ids := make([]int64, len(batch))
	for i, x := range batch {
		ids[i] = x.id
		pipe.XAdd(ctx, &redis.XAddArgs{
			Stream: StreamName(Topic(x.topic), PartitionOf(x.key, r.Partitions)), Values: map[string]any{"e": string(x.envelope)},
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s.outbox SET published_at = now() WHERE id = ANY($1)`, r.Schema), ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	if onPublished != nil {
		for _, x := range batch {
			var e Envelope
			if json.Unmarshal(x.envelope, &e) == nil {
				onPublished(x.topic, e)
			}
		}
	}
	return len(batch), nil
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
