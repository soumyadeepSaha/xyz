package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
)

// ------------------------------------------------------------------ time parsing

var (
	isoRe   = regexp.MustCompile(`(?i)(\d{4}-\d{2}-\d{2}t\d{2}:\d{2}(:\d{2})?(\.\d+)?(z|[+-]\d{2}:?\d{2})?)`)
	lastRe  = regexp.MustCompile(`last\s+(\d+)\s*(min|minute|minutes|m|hour|hours|h)\b`)
	clockRe = regexp.MustCompile(`\b(\d{1,2}):(\d{2})(?::(\d{2}))?\s*(am|pm)?`)
	utcRe   = regexp.MustCompile(`\butc\b`)
)

type ParsedWindow struct {
	Window   Window
	Baseline Window
	Focus    *time.Time
	Label    string
}

// ParseWindow extracts the incident window from a question: "at 20:03", "8:03 pm", "20:03:30",
// "in the last 10 minutes", ISO timestamps. Clock times are read in tz (or UTC if stated) and resolve
// to the most recent occurrence. The baseline is the 10 minutes before the window.
func ParseWindow(question string, now time.Time, tz string) ParsedWindow {
	q := strings.ToLower(question)
	var focus *time.Time
	if m := isoRe.FindString(question); m != "" {
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02T15:04"} {
			if t, err := time.Parse(layout, strings.ToUpper(m[:10])+"T"+m[11:]); err == nil {
				focus = &t
				break
			}
		}
	}
	if focus == nil {
		if m := clockRe.FindStringSubmatch(q); m != nil {
			h, _ := strconv.Atoi(m[1])
			mi, _ := strconv.Atoi(m[2])
			sec, _ := strconv.Atoi(m[3])
			if m[4] == "pm" && h < 12 {
				h += 12
			}
			if m[4] == "am" && h == 12 {
				h = 0
			}
			loc, err := time.LoadLocation(tz)
			if err != nil || utcRe.MatchString(q) {
				loc = time.UTC
			}
			ln := now.In(loc)
			cand := time.Date(ln.Year(), ln.Month(), ln.Day(), h, mi, sec, 0, loc)
			if cand.After(now.Add(time.Minute)) {
				cand = cand.AddDate(0, 0, -1) // most recent occurrence
			}
			c := cand.UTC()
			focus = &c
		}
	}
	if focus != nil {
		from, to := focus.Add(-time.Minute), focus.Add(3*time.Minute)
		return ParsedWindow{Window{from, to}, Window{from.Add(-10 * time.Minute), from}, focus, focus.Format(time.RFC3339)}
	}
	mins := 10
	if m := lastRe.FindStringSubmatch(q); m != nil {
		mins, _ = strconv.Atoi(m[1])
		if strings.HasPrefix(m[2], "h") {
			mins *= 60
		}
	}
	from := now.Add(-time.Duration(mins) * time.Minute)
	return ParsedWindow{Window{from, now}, Window{from.Add(-time.Duration(max(10, mins)) * time.Minute), from}, nil, fmt.Sprintf("last %d min", mins)}
}

// ------------------------------------------------------------------ diagnosis

type Finding struct {
	Cause       string   `json:"cause"`
	Confidence  float64  `json:"confidence"`
	Evidence    []string `json:"evidence"`
	Remediation []string `json:"remediation"`

	failures []Signature // the log lines behind it: they date the first error and the peak
}

type Anomaly struct {
	Service  string  `json:"service"`
	Metric   string  `json:"metric"`
	Labels   string  `json:"labels"`
	Avg      float64 `json:"avg"`
	Peak     float64 `json:"peak"`
	Baseline float64 `json:"baseline"`
}

type Diagnosis struct {
	Question     string            `json:"question"`
	Window       map[string]string `json:"window"`
	Headline     string            `json:"headline"`
	Answer       string            `json:"answer"`
	RulesAnswer  string            `json:"rules_answer,omitempty"`
	Findings     []Finding         `json:"findings"`
	Signatures   []Signature       `json:"top_error_signatures"`
	Anomalies    []Anomaly         `json:"metric_anomalies"`
	Changes      []Change          `json:"changes"`
	Pipeline     Pipeline          `json:"pipeline"`
	SampleTraces []string          `json:"sample_traces"`
	NearestSpike *Spike            `json:"nearest_spike,omitempty"` // set when nothing failed at the minute asked about
	Mode         string            `json:"mode"`                    // rules | ai
	Model        string            `json:"model,omitempty"`         // the AI model that worded the answer
	ToolCalls    []ToolCall        `json:"tool_calls,omitempty"`
}

func f2(n float64) string {
	switch {
	case n >= 100:
		return strconv.FormatFloat(n, 'f', 0, 64)
	case n >= 10:
		return strconv.FormatFloat(n, 'f', 1, 64)
	}
	return strconv.FormatFloat(n, 'f', 2, 64)
}

// Diagnose is the rule-based root-cause analysis: it ranks error signatures from logs, finds metric anomalies
// against a baseline, collects "what changed" events and matches known causal patterns (provider outage,
// slow inventory, DB pool exhaustion, load spike + shedding, consumer failures).
func Diagnose(ctx context.Context, q *opsdb.Queries, rdb *redis.Client, partitions int, tz, question string, now time.Time) (*Diagnosis, error) {
	pw := ParseWindow(question, now, tz)
	team := newTeamTime(tz)
	lines, err := LogsInWindow(ctx, rdb, pw.Window, 50_000)
	if err != nil {
		return nil, err
	}
	cmp, err := Compare(ctx, q, pw.Window, pw.Baseline)
	if err != nil {
		return nil, err
	}
	pipe := PipelineStatus(ctx, rdb, partitions)
	sigs := Signatures(lines)
	changes := Changes(lines)

	metric := func(svc, m, labelLike string) []opsdb.CompareWindowsRow {
		var out []opsdb.CompareWindowsRow
		for _, c := range cmp {
			if c.Service == svc && c.Metric == m && strings.Contains(c.Labels, labelLike) {
				out = append(out, c)
			}
		}
		return out
	}
	filter := func(re *regexp.Regexp) (out []Signature, n int) {
		for _, s := range sigs {
			if re.MatchString(s.Signature) {
				out = append(out, s)
				n += s.Count
			}
		}
		return
	}
	brief := func(xs []Signature, k int) string {
		var p []string
		for i, s := range xs {
			if i == k {
				break
			}
			p = append(p, fmt.Sprintf("%s %q x%d", s.Service, s.Signature, s.Count))
		}
		if len(p) == 0 {
			return "n/a"
		}
		return strings.Join(p, "; ")
	}
	// changesBy describes matching changes and how the first of these failures relates to them in time.
	changesBy := func(failures []Signature, pred func(Change) bool) (out []string) {
		first := time.Time{}
		for _, f := range failures {
			if t, err := time.Parse(time.RFC3339Nano, f.First); err == nil && (first.IsZero() || t.Before(first)) {
				first = t
			}
		}
		for _, c := range changes {
			if !pred(c) {
				continue
			}
			line := fmt.Sprintf("CHANGE at %s: %s", team.log(c.TS, "15:04:05 MST"), c.describe())
			if at, err := time.Parse(time.RFC3339Nano, c.TS); err == nil && !first.IsZero() {
				if gap := first.Sub(at); gap >= 0 {
					line += fmt.Sprintf("; the first failure came %.1f s later", gap.Seconds())
				} else {
					line += fmt.Sprintf("; failures had already started %.0f s earlier", -gap.Seconds())
				}
			}
			out = append(out, line)
		}
		return
	}
	ql := strings.ToLower(question)
	focus := ""
	switch {
	case regexp.MustCompile(`checkout|payment|order`).MatchString(ql):
		focus = "checkout"
	case regexp.MustCompile(`reserv|cart|inventory|stock`).MatchString(ql):
		focus = "inventory"
	case regexp.MustCompile(`catalog|product|browse`).MatchString(ql):
		focus = "catalog"
	}

	var findings []Finding

	// 0. Redis out of memory. Logs are shipped through Redis, so a full one is only visible in the metrics.
	if mem := metric("redis", "memory_used_ratio", ""); len(mem) > 0 && mem[0].MaxV >= 0.97 {
		ev := []string{fmt.Sprintf("Redis memory peaked at %.0f%% of its limit (%.0f%% before)", mem[0].MaxV*100, mem[0].BaseV*100)}
		for _, c := range cmp {
			if c.Metric == "outbox_backlog" && c.MaxV > 100 {
				ev = append(ev, fmt.Sprintf("%s: %s events waiting in Postgres", c.Service, f2(c.MaxV)))
			}
		}
		findings = append(findings, Finding{"Redis is full: it refuses writes, so events wait in Postgres and new payments cannot start", 0.96, ev,
			[]string{"Give Redis more memory, or lower STREAM_KEEP_SEC and OPS_LOG_MAXLEN", "No event is lost: the outbox publishes them as soon as there is room", "Stock stays correct: it is decided in Postgres"}, nil})
	}

	// 1. Payment provider outage / degradation
	paySigs, payN := filter(regexp.MustCompile(`payment-provider|provider_outage|payment_initiation_deferred|refund_failed|payment provider`))
	payChanges := changesBy(paySigs, func(c Change) bool { return c.Event == "payment_knobs_changed" })
	outage := false
	for _, c := range changes {
		outage = outage || strings.Contains(c.describe(), "outage: false -> true")
	}
	pay5xx := metric("payment-mock", "err5xx_rate", "")
	if payN > 0 || outage || (len(pay5xx) > 0 && pay5xx[0].AvgV > 0.1) {
		ev := append([]string{}, payChanges...)
		ev = append(ev, fmt.Sprintf("%d payment-provider failures logged in window (%s)", payN, brief(paySigs, 3)))
		if len(pay5xx) > 0 {
			ev = append(ev, fmt.Sprintf("payment provider 5xx rate %s/s (baseline %s/s)", f2(pay5xx[0].AvgV), f2(pay5xx[0].BaseV)))
		}
		if exp := metric("checkout", "checkout_orders_total", "status=EXPIRED"); len(exp) > 0 {
			ev = append(ev, fmt.Sprintf("orders expiring at %s/s (saga timeout compensation releasing stock)", f2(exp[0].AvgV)))
		}
		conf := 0.8
		if outage || len(payChanges) > 0 {
			conf = 0.95
		}
		findings = append(findings, Finding{"Payment provider outage: new payments and webhooks fail, so orders wait in PENDING_PAYMENT, and those still unpaid at the deadline expire and give their stock back", conf, ev,
			[]string{"Call the payment provider, or switch to a second one", "Nothing to do for the orders: checkout retries every payment, and releases the stock of orders that run out of time", "Afterwards, check how many orders ended as EXPIRED or REFUNDED"}, paySigs})
	}

	// 2. Inventory slow / unavailable
	invSigs, invN := filter(regexp.MustCompile(`target=inventory|^upstream_failure.*inventory|inventory_(hold|confirm|release)_(unavailable|failed)`))
	invChanges := changesBy(invSigs, func(c Change) bool { return c.Event == "chaos_injected" })
	invP95 := metric("inventory", "p95_ms", "")
	bpSigs, bpN := filter(regexp.MustCompile(`backpressure`))
	_ = bpSigs
	if invN > 0 || len(invChanges) > 0 || (len(invP95) > 0 && invP95[0].AvgV > 3*math.Max(5, invP95[0].BaseV) && invP95[0].AvgV > 50) {
		ev := append([]string{}, invChanges...)
		ev = append(ev, fmt.Sprintf("%d logged checkout/gateway -> inventory failures: %s", invN, brief(invSigs, 3)))
		if len(invP95) > 0 {
			ev = append(ev, fmt.Sprintf("inventory p95 %s ms vs baseline %s ms (peak %s ms)", f2(invP95[0].AvgV), f2(invP95[0].BaseV), f2(invP95[0].MaxV)))
		}
		if bpN > 0 {
			ev = append(ev, fmt.Sprintf("%d requests shed by the per-SKU bulkhead (backpressure)", bpN))
		}
		conf := 0.65
		if len(invChanges) > 0 {
			conf = 0.95
		} else if invN > 0 {
			conf = 0.85
		}
		findings = append(findings, Finding{"Inventory service slow or unavailable: checkout times out holding/confirming reservations (2 s budget) and returns 503s; the gateway/circuit breaker sheds the rest", conf, ev,
			[]string{"Check inventory DB: row-lock contention on the hot SKU, pool saturation, slow queries", "Scale inventory replicas / raise PER_SKU_CONCURRENCY only if the DB has headroom", "Browsing is unaffected: the catalog answers from its own copy"}, invSigs})
	}

	// 3. DB pool / statement timeouts
	dbSigs, dbN := filter(regexp.MustCompile(`(?i)timeout.*acquir|statement timeout|too many clients|connection refused.*5432|conn busy`))
	if dbN > 0 {
		var ev []string
		for i, s := range dbSigs {
			if i == 4 {
				break
			}
			ev = append(ev, fmt.Sprintf("%s: %s x%d (first %s)", s.Service, s.Signature, s.Count, team.log(s.First, "15:04:05 MST")))
		}
		findings = append(findings, Finding{"Database connection pool exhaustion / statement timeouts", 0.85, ev,
			[]string{"Add PgBouncer (transaction mode) or raise pool size", "Lower per-SKU concurrency so one hot row cannot monopolise connections", "Look for long transactions holding locks (pg_stat_activity)"}, dbSigs})
	}

	// 4. Load spike + deliberate shedding
	if gw := metric("gateway", "req_rate", ""); len(gw) > 0 && gw[0].AvgV > 2*math.Max(1, gw[0].BaseV) {
		shed := metric("gateway", "gateway_shed_total", "")
		if len(shed) > 0 {
			sort.Slice(shed, func(i, j int) bool { return shed[i].AvgV > shed[j].AvgV })
			ev := []string{fmt.Sprintf("gateway %s req/s vs baseline %s req/s (peak %s)", f2(gw[0].AvgV), f2(gw[0].BaseV), f2(gw[0].MaxV))}
			for i, s := range shed {
				if i == 4 {
					break
				}
				ev = append(ev, fmt.Sprintf("shed %s: %s/s", s.Labels, f2(s.AvgV)))
			}
			findings = append(findings, Finding{"Traffic spike: request rate jumped and the gateway shed load (429 + Retry-After) by design — protective rejections, not failures", 0.7, ev,
				[]string{"Raise FLASH_ADMIT_PER_SEC if inventory p95 has headroom", "Scale gateway replicas (stateless; limits live in Redis)"}, nil})
		}
	}

	// 5. Event pipeline
	dlqSigs, dlqN := filter(regexp.MustCompile(`consumer_dlq|consumer_retry|outbox_relay_error|relay_paused`))
	dlqDepth := int64(0)
	for _, n := range pipe.DLQ {
		dlqDepth += n
	}
	var backlog []string
	for _, c := range cmp {
		if c.Metric == "outbox_backlog" && c.MaxV > 100 {
			backlog = append(backlog, fmt.Sprintf("%s outbox backlog peak %s", c.Service, f2(c.MaxV)))
		}
	}
	if dlqN > 0 || len(backlog) > 0 || dlqDepth > 0 {
		dj, _ := json.Marshal(pipe.DLQ)
		ev := append([]string{brief(dlqSigs, 3)}, backlog...)
		ev = append(ev, "DLQ depth "+string(dj))
		findings = append(findings, Finding{"Event pipeline degraded: consumer retries/dead-letters or outbox backlog (read model / notifications lagging)", 0.6, ev,
			[]string{"Inspect `blinkut dlq list <group>`, fix, then `blinkut dlq replay <group>`", "Consumers are idempotent: replay is safe"}, dlqSigs})
	}

	// 6. Sold out (409s are expected business outcomes)
	if len(findings) == 0 {
		var so []string
		for _, c := range cmp {
			if c.Metric == "inventory_reservations_total" && strings.Contains(c.Labels, "sold_out") && c.AvgV > 0 {
				so = append(so, fmt.Sprintf("%s: %s/s", c.Labels, f2(c.AvgV)))
			}
		}
		if len(so) > 0 {
			findings = append(findings, Finding{"Flash stock sold out: 409s are correct business responses (no oversell), not errors", 0.5, so, []string{"Nothing to fix; see restock suggestions"}, nil})
		}
	}
	sort.SliceStable(findings, func(i, j int) bool { return findings[i].Confidence > findings[j].Confidence })

	// anomalies
	var anomalies []Anomaly
	for _, c := range cmp {
		interesting := strings.Contains(c.Metric, "err") || strings.Contains(c.Metric, "shed") || strings.Contains(c.Metric, "p95") || strings.HasSuffix(c.Metric, "_total") || c.Metric == "up" || c.Metric == "req_rate" || c.Metric == "outbox_backlog"
		if !interesting || c.MaxV <= 0 && c.Metric != "up" {
			continue
		}
		if c.Metric == "up" && c.AvgV >= 1 {
			continue
		}
		if c.Metric != "up" && !(c.BaseV > 0 && c.AvgV/c.BaseV >= 1.5) && !(c.BaseV == 0 && c.AvgV > 0.05) {
			continue
		}
		anomalies = append(anomalies, Anomaly{c.Service, c.Metric, c.Labels, c.AvgV, c.MaxV, c.BaseV})
	}
	sort.Slice(anomalies, func(i, j int) bool {
		score := func(a Anomaly) float64 {
			if a.Baseline == 0 {
				return 1e9 + a.Peak
			}
			return a.Avg / a.Baseline * (a.Peak + 1)
		}
		return score(anomalies[i]) > score(anomalies[j])
	})
	if len(anomalies) > 25 {
		anomalies = anomalies[:25]
	}

	top := sigs
	if len(top) > 8 {
		top = top[:8]
	}
	// Date the incident by the leading cause's own log lines: other noise in the window would mislead.
	dated := top
	if len(findings) > 0 && len(findings[0].failures) > 0 {
		dated = findings[0].failures
	}
	minutes := map[string]int{}
	first := ""
	for _, s := range dated {
		for m, c := range s.MinuteCounts {
			minutes[m] += c
		}
		if first == "" || s.First < first {
			first = s.First
		}
	}
	peak, peakN := "", 0
	for m, c := range minutes {
		if c > peakN || (c == peakN && m < peak) {
			peak, peakN = m, c
		}
	}

	headline := "No significant errors in that window"
	if pw.Focus != nil {
		headline = "Nothing failed at " + team.at(*pw.Focus, "15:04 MST")
	}
	if len(findings) > 0 {
		headline = findings[0].Cause
	} else if len(top) > 0 {
		headline = "Errors present but no known pattern matched; dominant signature: " + top[0].Service + " " + top[0].Signature
	}
	var b strings.Builder
	fmt.Fprintf(&b, "**Window:** %s, compared with the %d minutes before.\n\n", team.span(pw.Window), int(pw.Baseline.To.Sub(pw.Baseline.From).Minutes()))
	if focus != "" {
		for _, c := range cmp {
			if c.Service != focus || c.Metric != "err5xx_rate" {
				continue
			}
			fmt.Fprintf(&b, "**5xx errors from %s:** %s/s on average, %s/s at the peak, %s/s before.\n\n", focus, f2(c.AvgV), f2(c.MaxV), f2(c.BaseV))
			if focus == "checkout" && c.MaxV < 0.05 && len(findings) > 0 {
				b.WriteString("**So checkout itself stayed up:** it accepted the orders. What failed is a later step.\n\n")
			}
		}
	}
	if first != "" {
		fmt.Fprintf(&b, "**First error:** %s", team.log(first, "15:04:05 MST"))
		if peak != "" {
			fmt.Fprintf(&b, "; **peak minute:** %s (%d error lines)", team.log(peak+":00Z", "15:04"), peakN)
		}
		b.WriteString("\n\n")
	}
	fmt.Fprintf(&b, "**Most likely cause:** %s", headline)
	if len(findings) > 0 {
		fmt.Fprintf(&b, " (confidence %.0f%%)", findings[0].Confidence*100)
		b.WriteString("\n\n**Evidence:**\n")
		for _, e := range findings[0].Evidence {
			b.WriteString("- " + e + "\n")
		}
	}
	b.WriteString("\n")
	if len(changes) > 0 {
		b.WriteString("**What changed in the window:**\n")
		for i, c := range changes {
			if i == 5 {
				break
			}
			fmt.Fprintf(&b, "- %s, %s: %s\n", team.log(c.TS, "15:04:05"), c.Service, c.describe())
		}
		b.WriteString("\n")
	}
	if len(findings) > 1 {
		b.WriteString("**Contributing factors:**\n")
		for _, f := range findings[1:] {
			b.WriteString("- " + f.Cause + "\n")
		}
		b.WriteString("\n")
	}
	if len(top) > 0 {
		b.WriteString("**Top error signatures:**\n")
		for i, s := range top {
			if i == 5 {
				break
			}
			fmt.Fprintf(&b, "- %s: %s ×%d (%s–%s)\n", s.Service, s.Signature, s.Count, team.log(s.First, "15:04:05"), team.log(s.Last, "15:04:05"))
		}
		b.WriteString("\n")
	}
	if len(findings) > 0 {
		b.WriteString("**Suggested actions:**\n")
		for _, r := range findings[0].Remediation {
			b.WriteString("- " + r + "\n")
		}
		b.WriteString("\n")
	}
	var samples []string
	for _, s := range top {
		for _, c := range s.Samples {
			if !contains(samples, c) && len(samples) < 5 {
				samples = append(samples, c)
			}
		}
	}
	if len(samples) > 0 {
		b.WriteString("**Trace a failing request:** `" + strings.Join(samples, "`, `") + "` (open /api/ops/trace/<id>)\n")
	}
	var nearest *Spike
	if len(findings) == 0 && len(top) == 0 && pw.Focus != nil {
		if nearest, err = nearestSpike(ctx, q, *pw.Focus, now, team); err != nil {
			return nil, err
		}
		if nearest != nil {
			d, err := Diagnose(ctx, q, rdb, partitions, tz, nearest.Question, now)
			if err != nil {
				return nil, err
			}
			nearest.Cause = d.Headline
			fmt.Fprintf(&b, "\n**The closest failures** were at %s: %s.\n\nAsk \"%s\" for the evidence.\n", nearest.At, nearest.Cause, nearest.Question)
		} else {
			b.WriteString("\nNo service failed in the last 24 hours, which is as far back as the metrics go.\n")
		}
	}
	return &Diagnosis{
		NearestSpike: nearest,
		Question:     question, Headline: headline, Answer: strings.TrimSpace(b.String()), Findings: findings, Signatures: top,
		Anomalies: anomalies, Changes: changes, Pipeline: pipe, SampleTraces: samples, Mode: "rules",
		Window: map[string]string{"from": pw.Window.From.Format(time.RFC3339), "to": pw.Window.To.Format(time.RFC3339), "baseline_from": pw.Baseline.From.Format(time.RFC3339), "label": pw.Label, "local": team.span(pw.Window)},
	}, nil
}

// Spike points at the failures closest to a quiet minute somebody asked about.
type Spike struct {
	At       string `json:"at"`
	Cause    string `json:"cause"`
	Question string `json:"question"`
}

// nearestSpike finds the start of the failure period closest to focus within the metrics' 24 hours.
func nearestSpike(ctx context.Context, q *opsdb.Queries, focus, now time.Time, team teamTime) (*Spike, error) {
	minutes, err := q.FailureMinutes(ctx, opsdb.FailureMinutesParams{FromTs: now.Add(-24 * time.Hour), ToTs: now, MinPerSec: 0.2})
	if err != nil {
		return nil, err
	}
	at, ok := closestStart(minutes, focus)
	if !ok {
		return nil, nil
	}
	hhmm := team.at(at, "15:04")
	return &Spike{At: team.at(at, "15:04 MST"), Question: "why did checkout errors spike at " + hhmm + "?"}, nil
}

// closestStart groups minutes (oldest first) into periods without a gap of more than two minutes and returns the
// first minute of the period closest to focus.
func closestStart(minutes []time.Time, focus time.Time) (best time.Time, ok bool) {
	bestGap := time.Duration(math.MaxInt64)
	for i := 0; i < len(minutes); {
		j := i
		for j+1 < len(minutes) && minutes[j+1].Sub(minutes[j]) <= 2*time.Minute {
			j++
		}
		if gap := max(minutes[i].Sub(focus), focus.Sub(minutes[j]), 0); gap < bestGap {
			best, bestGap, ok = minutes[i], gap, true
		}
		i = j + 1
	}
	return best, ok
}
