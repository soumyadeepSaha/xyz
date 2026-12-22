package ops

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

// Diagnoses are tested on metrics written for a day in 2001, where no other test's traffic can interfere.
func diagnose(t *testing.T, question string, now time.Time, points []opsdb.InsertMetricPointsParams) *Diagnosis {
	t.Helper()
	ctx := context.Background()
	pool, rdb := testutil.Pool(t, 2), testutil.Redis(t)
	clean := func() {
		_, _ = pool.Exec(ctx, "DELETE FROM ops.metric_points WHERE ts BETWEEN $1 AND $2", now.Add(-48*time.Hour), now)
	}
	clean()
	t.Cleanup(clean)
	q := opsdb.New(pool)
	if _, err := q.InsertMetricPoints(ctx, points); err != nil {
		t.Fatal(err)
	}
	d, err := Diagnose(ctx, q, rdb, 1, "Asia/Kolkata", question, now)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func points(service, metric string, from time.Time, every time.Duration, values ...float64) (out []opsdb.InsertMetricPointsParams) {
	for i, v := range values {
		out = append(out, opsdb.InsertMetricPointsParams{Ts: from.Add(time.Duration(i) * every), Service: service, Metric: metric, Value: v})
	}
	return
}

func TestQuietMinuteNamesTheClosestFailures(t *testing.T) {
	now := time.Date(2001, 6, 2, 15, 0, 0, 0, time.UTC)
	early := time.Date(2001, 6, 2, 3, 0, 0, 0, time.UTC)  // 08:30 IST
	late := time.Date(2001, 6, 2, 13, 50, 0, 0, time.UTC) // 19:20 IST, closer to 20:03
	d := diagnose(t, "why did checkout errors spike at 20:03?", now,
		append(points("payment-mock", "err5xx_rate", early, 20*time.Second, 4, 4, 4), points("payment-mock", "err5xx_rate", late, 20*time.Second, 3, 5, 6, 6, 5, 4)...))
	if d.Headline != "Nothing failed at 20:03 IST" {
		t.Fatalf("headline %q", d.Headline)
	}
	if d.NearestSpike == nil || d.NearestSpike.At != "19:20 IST" || !strings.HasPrefix(d.NearestSpike.Cause, "Payment provider outage") {
		t.Fatalf("nearest spike %+v", d.NearestSpike)
	}
	for _, want := range []string{"2 Jun, 20:02 to 20:06 IST", "closest failures** were at 19:20 IST", "why did checkout errors spike at 19:20?"} {
		if !strings.Contains(d.Answer, want) {
			t.Errorf("answer lacks %q:\n%s", want, d.Answer)
		}
	}
	if strings.Contains(d.Answer, "Z") {
		t.Errorf("UTC time in the answer:\n%s", d.Answer)
	}
}

func TestQuietDaySaysSo(t *testing.T) {
	d := diagnose(t, "why did checkout errors spike at 20:03?", time.Date(2001, 7, 2, 15, 0, 0, 0, time.UTC), nil)
	if d.NearestSpike != nil || !strings.Contains(d.Answer, "No service failed in the last 24 hours") {
		t.Fatalf("spike %+v, answer:\n%s", d.NearestSpike, d.Answer)
	}
}

func TestFullRedisIsNamed(t *testing.T) {
	now := time.Date(2001, 8, 2, 15, 0, 0, 0, time.UTC)
	at := time.Date(2001, 8, 2, 14, 33, 0, 0, time.UTC) // 20:03 IST
	d := diagnose(t, "why did checkout errors spike at 20:03?", now, append(append(
		points("redis", "memory_used_ratio", at.Add(-5*time.Minute), time.Minute, 0.7, 0.8), points("redis", "memory_used_ratio", at, 20*time.Second, 0.99, 1, 1)...),
		points("inventory", "outbox_backlog", at, 20*time.Second, 200, 900, 1599)...))
	if !strings.HasPrefix(d.Headline, "Redis is full") {
		t.Fatalf("headline %q", d.Headline)
	}
	if ev := strings.Join(d.Findings[0].Evidence, "\n"); !strings.Contains(ev, "100% of its limit") || !strings.Contains(ev, "1599 events waiting in Postgres") {
		t.Fatalf("evidence:\n%s", ev)
	}
}

func TestClosestStart(t *testing.T) {
	m := func(hh, mm int) time.Time { return time.Date(2001, 1, 1, hh, mm, 0, 0, time.UTC) }
	minutes := []time.Time{m(9, 0), m(9, 1), m(9, 3), m(12, 0), m(12, 1), m(12, 2)}
	for _, c := range []struct{ focus, want time.Time }{
		{m(9, 2), m(9, 0)}, {m(9, 40), m(9, 0)}, {m(11, 0), m(12, 0)}, {m(12, 30), m(12, 0)}, {m(8, 0), m(9, 0)},
	} {
		if got, ok := closestStart(minutes, c.focus); !ok || !got.Equal(c.want) {
			t.Errorf("focus %s: got %s, want %s", c.focus, got, c.want)
		}
	}
	if _, ok := closestStart(nil, m(9, 0)); ok {
		t.Error("no failures, so there is no closest one")
	}
}

func TestSignatureDropsResponseBodies(t *testing.T) {
	got := normalize(`payment-provider: upstream_503xx: payment provider 503: {"error":"provider_outage","correlation_id":"x"}` + "\n")
	if got != "payment-provider: upstream_<n>xx: payment provider <n>" {
		t.Fatalf("got %q", got)
	}
}
