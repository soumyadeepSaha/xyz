package ops

import (
	"testing"
	"time"
)

func TestParseWindowClockInTeamTimezone(t *testing.T) {
	now := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC) // 20:30 IST
	w := ParseWindow("why did checkout errors spike at 20:03?", now, "Asia/Kolkata")
	if got := w.Focus.Format(time.RFC3339); got != "2026-12-21T14:33:00Z" {
		t.Fatalf("focus %s", got)
	}
	if got := w.Window.From.Format(time.RFC3339); got != "2026-12-21T14:32:00Z" {
		t.Fatalf("from %s", got)
	}
}

func TestParseWindowVariants(t *testing.T) {
	now := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
	cases := map[string]string{
		"errors at 23:10":    "2026-12-20T17:40:00Z", // future clock time -> yesterday
		"spike at 8:03 pm":   "2026-12-21T14:33:00Z",
		"spike at 14:00 UTC": "2026-12-21T14:00:00Z",
	}
	for q, want := range cases {
		if got := ParseWindow(q, now, "Asia/Kolkata").Focus.Format(time.RFC3339); got != want {
			t.Errorf("%q: got %s want %s", q, got, want)
		}
	}
	w := ParseWindow("what failed in the last 5 minutes", now, "Asia/Kolkata")
	if now.Sub(w.Window.From) != 5*time.Minute {
		t.Fatalf("last 5 minutes window: %v", now.Sub(w.Window.From))
	}
}

func TestParseProm(t *testing.T) {
	s := ParseProm("# HELP x\nhttp_requests_total{service=\"gateway\",route=\"/api/x\",status=\"500\"} 7\nup 1\n")
	if len(s) != 2 || s[0].Name != "http_requests_total" || s[0].Labels["status"] != "500" || s[0].Value != 7 {
		t.Fatalf("bad parse: %+v", s)
	}
}

func TestQuantile(t *testing.T) {
	b := map[float64]float64{0.01: 50, 0.1: 90, 1: 100}
	b[inf()] = 100
	p, ok := quantile(b, 0.95)
	if !ok || p < 0.1 || p > 1 {
		t.Fatalf("p95 %v", p)
	}
}
