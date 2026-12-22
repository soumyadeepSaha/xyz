package events

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Tidy keeps Redis small without ever losing an event. It removes the events of a topic that every consumer
// group has confirmed and that are older than keep. An event that somebody still has to process is never
// removed, however long that takes. The full history stays in the outbox tables, which is what a rebuild reads.
//
// It returns how many events it removed and how far the slowest consumer group is behind.
func Tidy(ctx context.Context, rdb *redis.Client, topic Topic, partitions int, keep time.Duration) (removed, behind int64, err error) {
	tail := fmt.Sprintf("%d-0", time.Now().Add(-keep).UnixMilli())
	for _, stream := range AllStreams(topic, partitions) {
		groups, err := rdb.XInfoGroups(ctx, stream).Result()
		if err != nil {
			if strings.Contains(err.Error(), "no such key") {
				continue
			}
			return removed, behind, err
		}
		if len(groups) == 0 { // nobody has subscribed yet: everything is still unread
			n, _ := rdb.XLen(ctx, stream).Result()
			behind += n
			continue
		}
		safe, slowest := tail, int64(0)
		for _, g := range groups {
			slowest = max(slowest, g.Lag+g.Pending)
			first := afterID(g.LastDeliveredID) // everything before this was handed to the group...
			if g.Pending > 0 {
				p, err := rdb.XPending(ctx, stream, g.Name).Result()
				if err != nil && !errors.Is(err, redis.Nil) {
					return removed, behind, err
				}
				if p != nil && p.Count > 0 { // ...but these are not confirmed yet
					first = p.Lower
				}
			}
			if idLess(first, safe) {
				safe = first
			}
		}
		behind += slowest
		n, err := rdb.XTrimMinIDApprox(ctx, stream, safe, 0).Result()
		if err != nil {
			return removed, behind, err
		}
		removed += n
	}
	return removed, behind, nil
}

// Redis stream ids are "<milliseconds>-<sequence>".
func parseID(id string) (ms, seq uint64) {
	a, b, _ := strings.Cut(id, "-")
	ms, _ = strconv.ParseUint(a, 10, 64)
	seq, _ = strconv.ParseUint(b, 10, 64)
	return ms, seq
}

func idLess(a, b string) bool {
	am, as := parseID(a)
	bm, bs := parseID(b)
	return am < bm || am == bm && as < bs
}

func afterID(id string) string {
	ms, seq := parseID(id)
	return fmt.Sprintf("%d-%d", ms, seq+1)
}
