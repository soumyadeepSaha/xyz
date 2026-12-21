package events

import (
	"context"
	"encoding/json"

	"github.com/redis/go-redis/v9"
)

type DLQEntry struct {
	DLQID    string          `json:"dlq_id"`
	Stream   string          `json:"stream"`
	MsgID    string          `json:"msg_id"`
	Error    string          `json:"error"`
	FailedAt string          `json:"failed_at"`
	Event    json.RawMessage `json:"event"`
}

func ListDLQ(ctx context.Context, rdb *redis.Client, group string, count int64) ([]DLQEntry, error) {
	msgs, err := rdb.XRangeN(ctx, DLQName(group), "-", "+", count).Result()
	if err != nil {
		return nil, err
	}
	out := make([]DLQEntry, 0, len(msgs))
	for _, m := range msgs {
		s := func(k string) string { v, _ := m.Values[k].(string); return v }
		ev := json.RawMessage(s("e"))
		if !json.Valid(ev) {
			ev, _ = json.Marshal(s("e"))
		}
		out = append(out, DLQEntry{DLQID: m.ID, Stream: s("stream"), MsgID: s("msg_id"), Error: s("error"), FailedAt: s("failed_at"), Event: ev})
	}
	return out, nil
}

// ReplayDLQ re-appends dead-lettered events to their original partition stream (all, or only ids).
// Other groups on that stream see the event again; their idempotency makes that a no-op.
func ReplayDLQ(ctx context.Context, rdb *redis.Client, group string, ids []string, maxLen int64) (int, error) {
	entries, err := ListDLQ(ctx, rdb, group, 10_000)
	if err != nil {
		return 0, err
	}
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	n := 0
	for _, e := range entries {
		if len(ids) > 0 && !want[e.DLQID] {
			continue
		}
		raw := string(e.Event)
		var asString string
		if json.Unmarshal(e.Event, &asString) == nil {
			raw = asString
		}
		if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: e.Stream, MaxLen: maxLen, Approx: true, Values: map[string]any{"e": raw}}).Err(); err != nil {
			return n, err
		}
		rdb.XDel(ctx, DLQName(group), e.DLQID)
		n++
	}
	return n, nil
}

func DLQDepth(ctx context.Context, rdb *redis.Client, groups []string) map[string]int64 {
	out := map[string]int64{}
	for _, g := range groups {
		out[g], _ = rdb.XLen(ctx, DLQName(g)).Result()
	}
	return out
}
