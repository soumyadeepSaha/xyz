// Package ops is the AI ops copilot: it scrapes every service's /metrics into derived series (rates, p95),
// reads the shipped structured logs, and answers incident questions with evidence (rules engine), optionally
// refined by an AI model of any provider with tool use. The same tools are exposed over MCP.
package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// ------------------------------------------------------------------ prometheus text parsing

type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

var (
	lineRe  = regexp.MustCompile(`^([a-zA-Z_:][\w:]*)(\{([^}]*)\})?\s+(\S+)`)
	labelRe = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)
)

func ParseProm(text string) []Sample {
	var out []Sample
	for _, line := range strings.Split(text, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		m := lineRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		v, err := strconv.ParseFloat(m[4], 64)
		if err != nil || math.IsNaN(v) {
			continue
		}
		labels := map[string]string{}
		for _, kv := range labelRe.FindAllStringSubmatch(m[3], -1) {
			labels[kv[1]] = kv[2]
		}
		out = append(out, Sample{Name: m[1], Labels: labels, Value: v})
	}
	return out
}

func sampleKey(s Sample) string {
	keys := make([]string, 0, len(s.Labels))
	for k := range s.Labels {
		if k != "service" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(s.Name)
	for _, k := range keys {
		b.WriteString("|" + k + "=" + s.Labels[k])
	}
	return b.String()
}

func labelStr(l map[string]string) string {
	var parts []string
	for k, v := range l {
		if k != "service" {
			parts = append(parts, k+"="+v)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// ------------------------------------------------------------------ scraper

type snapshot struct {
	at      time.Time
	samples map[string]Sample
}

// Scraper turns counters into per-second rates and histograms into p50/p95, storing compact
// derived series in ops.metric_points (what the copilot and dashboard query).
type Scraper struct {
	Q        *opsdb.Queries
	Services map[string]string
	Redis    *redis.Client // its memory use is recorded too: a full Redis stops the event flow
	HC       *http.Client
	mu       sync.Mutex
	prev     map[string]snapshot
}

var gauges = map[string]bool{"outbox_backlog": true, "gateway_inflight": true, "inventory_bulkhead_queued": true, "consumer_partitions_owned": true, "catalog_projection_lag_seconds": true, "stream_events_behind": true}

func (s *Scraper) ScrapeOnce(ctx context.Context) (int, error) {
	if s.prev == nil {
		s.prev = map[string]snapshot{}
	}
	ts := time.Now()
	var mu sync.Mutex
	var rows []opsdb.InsertMetricPointsParams
	add := func(svc, metric, labels string, v float64) {
		mu.Lock()
		rows = append(rows, opsdb.InsertMetricPointsParams{Ts: ts, Service: svc, Metric: metric, Labels: labels, Value: v})
		mu.Unlock()
	}
	var wg sync.WaitGroup
	for svc, base := range s.Services {
		wg.Add(1)
		go func(svc, base string) {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, "GET", base+"/metrics", nil)
			resp, err := s.HC.Do(req)
			if err != nil {
				add(svc, "up", "", 0)
				return
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			add(svc, "up", "", 1)
			now := time.Now()
			cur := map[string]Sample{}
			for _, x := range ParseProm(string(body)) {
				cur[sampleKey(x)] = x
			}
			s.mu.Lock()
			prev, had := s.prev[svc]
			s.prev[svc] = snapshot{now, cur}
			s.mu.Unlock()
			if !had {
				return
			}
			dt := now.Sub(prev.at).Seconds()
			delta := func(x Sample) float64 { return math.Max(0, x.Value-prev.samples[sampleKey(x)].Value) }
			var req2, e5, e4, r429 float64
			routeErr := map[string]float64{}
			buckets := map[float64]float64{}
			for _, x := range cur {
				switch {
				case x.Name == "http_requests_total":
					d := delta(x)
					req2 += d
					st, _ := strconv.Atoi(x.Labels["status"])
					switch {
					case st >= 500:
						e5 += d
					case st == 429:
						r429 += d
					case st >= 400:
						e4 += d
					}
					if (st >= 500 || st == 429) && d > 0 {
						routeErr[x.Labels["method"]+" "+x.Labels["route"]+" "+x.Labels["status"]] += d
					}
				case x.Name == "http_request_duration_seconds_bucket":
					le := math.Inf(1)
					if x.Labels["le"] != "+Inf" {
						le, _ = strconv.ParseFloat(x.Labels["le"], 64)
					}
					buckets[le] += delta(x)
				case strings.HasSuffix(x.Name, "_total") && !strings.HasPrefix(x.Name, "go_") && !strings.HasPrefix(x.Name, "process_") && !strings.HasPrefix(x.Name, "promhttp_"):
					if d := delta(x); d > 0 {
						add(svc, x.Name, labelStr(x.Labels), d/dt)
					}
				case gauges[x.Name]:
					add(svc, x.Name, labelStr(x.Labels), x.Value)
				}
			}
			add(svc, "req_rate", "", req2/dt)
			add(svc, "err5xx_rate", "", e5/dt)
			add(svc, "err4xx_rate", "", e4/dt)
			add(svc, "shed429_rate", "", r429/dt)
			for k, v := range routeErr {
				add(svc, "route_error_rate", k, v/dt)
			}
			if p, ok := quantile(buckets, 0.95); ok {
				add(svc, "p95_ms", "", p*1000)
			}
			if p, ok := quantile(buckets, 0.5); ok {
				add(svc, "p50_ms", "", p*1000)
			}
		}(svc, base)
	}
	wg.Wait()
	if s.Redis != nil {
		if used, limit, err := redisMemory(ctx, s.Redis); err == nil && limit > 0 {
			add("redis", "memory_used_ratio", "", used/limit)
		}
	}
	if len(rows) == 0 {
		return 0, nil
	}
	n, err := s.Q.InsertMetricPoints(ctx, rows)
	return int(n), err
}

// redisMemory reads bytes in use and the configured limit (0 = no limit).
func redisMemory(ctx context.Context, rdb *redis.Client) (used, limit float64, err error) {
	info, err := rdb.Info(ctx, "memory").Result()
	if err != nil {
		return 0, 0, err
	}
	for _, line := range strings.Split(info, "\r\n") {
		k, v, _ := strings.Cut(line, ":")
		switch k {
		case "used_memory":
			used, _ = strconv.ParseFloat(v, 64)
		case "maxmemory":
			limit, _ = strconv.ParseFloat(v, 64)
		}
	}
	return used, limit, nil
}

func quantile(buckets map[float64]float64, q float64) (float64, bool) {
	les := make([]float64, 0, len(buckets))
	for le := range buckets {
		les = append(les, le)
	}
	sort.Float64s(les)
	if len(les) == 0 || buckets[les[len(les)-1]] == 0 {
		return 0, false
	}
	target := buckets[les[len(les)-1]] * q
	prevLe, prevCount := 0.0, 0.0
	for _, le := range les {
		c := buckets[le]
		if c >= target {
			if math.IsInf(le, 1) {
				return prevLe, true
			}
			frac := 0.0
			if c != prevCount {
				frac = (target - prevCount) / (c - prevCount)
			}
			return prevLe + (le-prevLe)*frac, true
		}
		prevLe, prevCount = le, c
	}
	return prevLe, true
}

// ------------------------------------------------------------------ logs

type LogLine map[string]any

func (l LogLine) S(k string) string {
	switch v := l[k].(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case nil:
		return ""
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func (l LogLine) Level() int {
	switch l.S("level") {
	case "ERROR":
		return 50
	case "WARN":
		return 40
	case "DEBUG":
		return 20
	}
	return 30
}

func (l LogLine) TS() string { return l.S("time") }

type Window struct{ From, To time.Time }

func LogsInWindow(ctx context.Context, rdb *redis.Client, w Window, max int64) ([]LogLine, error) {
	msgs, err := rdb.XRangeN(ctx, logx.OpsLogStream, strconv.FormatInt(w.From.UnixMilli(), 10), strconv.FormatInt(w.To.UnixMilli(), 10), max).Result()
	if err != nil {
		return nil, err
	}
	return parseLines(msgs, ""), nil
}

// parseLines reads log lines out of stream messages. Lines that don't contain the text are skipped unparsed.
func parseLines(msgs []redis.XMessage, containing string) []LogLine {
	out := make([]LogLine, 0, 64)
	for _, m := range msgs {
		s, _ := m.Values["l"].(string)
		var l LogLine
		if strings.Contains(s, containing) && json.Unmarshal([]byte(s), &l) == nil {
			out = append(out, l)
		}
	}
	return out
}

// ChangeEvents are operational changes ("what changed?"): config flips, fault injection, deploys.
var ChangeEvents = map[string]bool{"chaos_injected": true, "payment_knobs_changed": true, "payment_provider_recovered": true, "deploy": true, "config_changed": true, "relay_leader_acquired": true, "read_model_rebuilt": true}

type Change struct {
	TS      string         `json:"ts"`
	Service string         `json:"service"`
	Event   string         `json:"event"`
	Msg     string         `json:"msg"`
	Detail  map[string]any `json:"detail"`
}

// describe is the change in words, with what exactly changed when the service logged it.
func (c Change) describe() string {
	if what, _ := c.Detail["change"].(string); what != "" {
		return c.Msg + " (" + what + ")"
	}
	if len(c.Detail) == 0 {
		return c.Msg
	}
	d, _ := json.Marshal(c.Detail)
	return c.Msg + " " + string(d)
}

func Changes(lines []LogLine) []Change {
	var out []Change
	skip := map[string]bool{"time": true, "level": true, "service": true, "msg": true, "event": true, "ship": true, "correlation_id": true}
	for _, l := range lines {
		if ChangeEvents[l.S("event")] {
			d := map[string]any{}
			for k, v := range l {
				if !skip[k] {
					d[k] = v
				}
			}
			out = append(out, Change{l.TS(), l.S("service"), l.S("event"), l.S("msg"), d})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TS < out[j].TS })
	return out
}

type Signature struct {
	Service      string         `json:"service"`
	Signature    string         `json:"signature"`
	Level        string         `json:"level"`
	Count        int            `json:"count"`
	First        string         `json:"first"`
	Last         string         `json:"last"`
	Samples      []string       `json:"samples"`
	MinuteCounts map[string]int `json:"minute_counts"`
}

var (
	uuidRe = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}`)
	payRe  = regexp.MustCompile(`pay_\w+`)
	numRe  = regexp.MustCompile(`\d+`)
	jsonRe = regexp.MustCompile(`(?s):?\s*\{.*$`) // a quoted response body adds nothing to a signature
)

func normalize(s string) string {
	s = jsonRe.ReplaceAllString(s, "")
	s = numRe.ReplaceAllString(payRe.ReplaceAllString(uuidRe.ReplaceAllString(s, "<uuid>"), "<pay>"), "<n>")
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

// Signatures groups warn/error logs: what failed, where, how often, first/last seen, sample correlation ids.
func Signatures(lines []LogLine) []Signature {
	groups := map[string]*Signature{}
	for _, l := range lines {
		status, _ := strconv.Atoi(l.S("status"))
		httpErr := l.S("kind") == "http" && (status >= 500 || status == 429)
		if l.Level() < 40 && !httpErr {
			continue
		}
		if l.S("service") == "ops-copilot" || ChangeEvents[l.S("event")] {
			continue // ignore self-noise; changes are reported separately
		}
		var what string
		if l.S("kind") == "http" {
			what = fmt.Sprintf("HTTP %s %s %s", l.S("status"), l.S("method"), l.S("route"))
		} else {
			ev := l.S("event")
			if ev == "" {
				ev = "log"
			}
			text := l.S("err")
			if text == "" {
				text = l.S("reason")
			}
			if text == "" {
				text = l.S("msg")
			}
			what = ev + ": " + normalize(text)
			if t := l.S("target"); t != "" {
				what += " (target=" + t
				if op := l.S("op"); op != "" {
					what += " op=" + op
				}
				what += ")"
			}
		}
		k := l.S("service") + "|" + what
		g, ok := groups[k]
		if !ok {
			g = &Signature{Service: l.S("service"), Signature: what, Level: l.S("level"), First: l.TS(), Last: l.TS(), MinuteCounts: map[string]int{}}
			groups[k] = g
		}
		g.Count++
		if l.TS() < g.First {
			g.First = l.TS()
		}
		if l.TS() > g.Last {
			g.Last = l.TS()
		}
		if cid := l.S("correlation_id"); cid != "" && len(g.Samples) < 3 && !contains(g.Samples, cid) {
			g.Samples = append(g.Samples, cid)
		}
		if ts := l.TS(); len(ts) >= 16 {
			g.MinuteCounts[ts[:16]]++
		}
	}
	out := make([]Signature, 0, len(groups))
	for _, g := range groups {
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Count > out[j].Count })
	return out
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

func Trace(ctx context.Context, rdb *redis.Client, correlationID string) ([]LogLine, error) {
	var msgs []redis.XMessage
	var err error
	if strings.HasPrefix(correlationID, reqctx.TracePrefix) {
		msgs, err = rdb.XRange(ctx, logx.FollowedStream(correlationID), "-", "+").Result()
	} else {
		// Any other id shares the big log: look through its newest lines only, so the answer comes in time.
		msgs, err = rdb.XRevRangeN(ctx, logx.OpsLogStream, "+", "-", 50_000).Result()
	}
	if err != nil {
		return nil, err
	}
	out := []LogLine{}
	for _, l := range parseLines(msgs, correlationID) {
		if l.S("correlation_id") == correlationID {
			out = append(out, l)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TS() < out[j].TS() })
	return out, nil
}

type GroupStatus struct {
	Pending int64 `json:"pending"`
	Lag     int64 `json:"lag"`
}

type Pipeline struct {
	ConsumerGroups map[string]*GroupStatus `json:"consumer_groups"`
	DLQ            map[string]int64        `json:"dlq"`
	RedisMemoryPct *float64                `json:"redis_memory_pct,omitempty"` // of its limit, when it has one
}

func PipelineStatus(ctx context.Context, rdb *redis.Client, partitions int) Pipeline {
	p := Pipeline{ConsumerGroups: map[string]*GroupStatus{}}
	for _, topic := range []events.Topic{events.TopicInventory, events.TopicOrders} {
		for _, s := range events.AllStreams(topic, partitions) {
			groups, err := rdb.XInfoGroups(ctx, s).Result()
			if err != nil {
				continue
			}
			for _, g := range groups {
				name := string(topic) + "/" + g.Name
				if p.ConsumerGroups[name] == nil {
					p.ConsumerGroups[name] = &GroupStatus{}
				}
				p.ConsumerGroups[name].Pending += g.Pending
				p.ConsumerGroups[name].Lag += g.Lag
			}
		}
	}
	p.DLQ = events.DLQDepth(ctx, rdb, []string{"catalog", "notification"})
	if used, limit, err := redisMemory(ctx, rdb); err == nil && limit > 0 {
		pct := math.Round(used/limit*1000) / 10
		p.RedisMemoryPct = &pct
	}
	return p
}

// MetricSeries and Compare wrap the sqlc queries for the analyzer and tools.
func MetricSeries(ctx context.Context, q *opsdb.Queries, w Window, metric, service string, bucketSec int32) ([]opsdb.MetricSeriesRow, error) {
	var svc *string
	if service != "" {
		svc = &service
	}
	return q.MetricSeries(ctx, opsdb.MetricSeriesParams{BucketSec: bucketSec, Metric: metric, FromTs: w.From, ToTs: w.To, Service: svc})
}

func Compare(ctx context.Context, q *opsdb.Queries, w, baseline Window) ([]opsdb.CompareWindowsRow, error) {
	return q.CompareWindows(ctx, opsdb.CompareWindowsParams{WinFrom: w.From, WinTo: w.To, BaseFrom: baseline.From, BaseTo: baseline.To})
}
