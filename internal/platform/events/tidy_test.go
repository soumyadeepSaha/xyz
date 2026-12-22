package events

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
)

// A Redis database of its own: other packages' tests run relays on the shared one at the same time.
func tidyRedis(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/1"
	}
	o, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	o.DB = 5
	r := redis.NewClient(o)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

const allOld = -time.Hour // "older than one hour from now": every event counts as old enough

func fill(t *testing.T, r *redis.Client, stream string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		id, err := r.XAdd(context.Background(), &redis.XAddArgs{Stream: stream, Values: map[string]any{"e": fmt.Sprintf("event %d %0600d", i, i)}}).Result()
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	return ids
}

func read(t *testing.T, r *redis.Client, stream, group string, n int) []string {
	t.Helper()
	res, err := r.XReadGroup(context.Background(), &redis.XReadGroupArgs{Group: group, Consumer: "c", Streams: []string{stream, ">"}, Count: int64(n)}).Result()
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, m := range res[0].Messages {
		ids = append(ids, m.ID)
	}
	return ids
}

func TestTidyNeverRemovesAnUnconfirmedEvent(t *testing.T) {
	ctx, r := context.Background(), tidyRedis(t)
	topic := Topic("tidy-" + uuid.NewString()[:8])
	stream := StreamName(topic, 0)
	t.Cleanup(func() { r.Del(ctx, stream) })
	ids := fill(t, r, stream, 1000)
	for _, g := range []string{"fast", "slow"} {
		if err := r.XGroupCreate(ctx, stream, g, "0").Err(); err != nil {
			t.Fatal(err)
		}
	}
	r.XAck(ctx, stream, "fast", read(t, r, stream, "fast", 1000)...) // fast is done
	got := read(t, r, stream, "slow", 100)                           // slow took 100...
	r.XAck(ctx, stream, "slow", got[:60]...)                         // ...and confirmed 60

	removed, behind, err := Tidy(ctx, r, topic, 1, allOld)
	if err != nil {
		t.Fatal(err)
	}
	if removed < 40 || removed > 60 {
		t.Fatalf("removed %d, want close to the 60 events both groups confirmed and never more", removed)
	}
	if behind != 940 {
		t.Fatalf("behind = %d, want 940 (40 unconfirmed + 900 unread)", behind)
	}
	for _, id := range got[60:] { // taken but not confirmed: a crashed consumer's successor needs these
		if m, _ := r.XRange(ctx, stream, id, id).Result(); len(m) != 1 {
			t.Fatalf("unconfirmed event %s is gone", id)
		}
	}
	rest := read(t, r, stream, "slow", 1000)
	if len(rest) != 900 || rest[0] != ids[100] {
		t.Fatalf("slow consumer can read %d more events starting at %s, want 900 from %s", len(rest), rest[0], ids[100])
	}
	r.XAck(ctx, stream, "slow", append(got[60:], rest...)...)
	if _, behind, err = Tidy(ctx, r, topic, 1, allOld); err != nil || behind != 0 {
		t.Fatalf("behind = %d, err = %v after everything was confirmed", behind, err)
	}
	if n := r.XLen(ctx, stream).Val(); n > 20 {
		t.Fatalf("%d confirmed events are still in Redis", n)
	}
}

func TestTidyKeepsRecentEventsAndWaitsForTheFirstConsumer(t *testing.T) {
	ctx, r := context.Background(), tidyRedis(t)
	topic := Topic("tidy-" + uuid.NewString()[:8])
	stream := StreamName(topic, 0)
	t.Cleanup(func() { r.Del(ctx, stream) })
	fill(t, r, stream, 200)
	if removed, behind, err := Tidy(ctx, r, topic, 2, allOld); err != nil || removed != 0 || behind != 200 {
		t.Fatalf("no consumer yet: removed %d, behind %d, err %v; want 0, 200, nil", removed, behind, err)
	}
	r.XGroupCreate(ctx, stream, "g", "0")
	r.XAck(ctx, stream, "g", read(t, r, stream, "g", 200)...)
	if removed, _, err := Tidy(ctx, r, topic, 2, time.Minute); err != nil || removed != 0 {
		t.Fatalf("events younger than a minute must stay: removed %d, err %v", removed, err)
	}
}

func TestRelayPausesWhileAConsumerIsFarBehind(t *testing.T) {
	ctx, r := context.Background(), tidyRedis(t)
	stream := StreamName(TopicInventory, 0)
	r.Del(ctx, stream)
	t.Cleanup(func() { r.Del(ctx, stream) })
	relay := &Relay{Redis: r, Schema: "inventory", Partitions: 1, Keep: time.Minute, MaxBehind: 100, Log: logx.New("test"), Metrics: metrics.New("test")}
	r.XGroupCreateMkStream(ctx, stream, "g", "0")
	fill(t, r, stream, 101)
	if !relay.tidy(ctx, false) {
		t.Fatal("101 events behind, limit 100: the relay must pause")
	}
	r.XAck(ctx, stream, "g", read(t, r, stream, "g", 50)...)
	if relay.tidy(ctx, true) {
		t.Fatal("51 events behind: the relay must resume")
	}
}

func TestStreamIDOrder(t *testing.T) {
	for _, c := range []struct {
		a, b string
		less bool
	}{{"9-5", "10-0", true}, {"10-9", "10-10", true}, {"10-10", "10-9", false}, {"10-1", "10-1", false}, {"0-0", "1-0", true}} {
		if idLess(c.a, c.b) != c.less {
			t.Errorf("idLess(%s, %s) != %v", c.a, c.b, c.less)
		}
	}
	if got := afterID("10-9"); got != "10-10" {
		t.Errorf("afterID(10-9) = %s", got)
	}
}
