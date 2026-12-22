// Package payment is a mock payment provider that behaves like a real one, badly:
// webhooks are delayed, signed, sometimes dropped (then retried), sometimes duplicated; some payments are
// declined; admin knobs inject an outage or latency for chaos drills and AI-ops demos.
// State lives in Redis so restarts don't lose in-flight payments.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
	"github.com/soumyadeepSaha/xyz/internal/platform/webhook"
)

type Payment struct {
	ID            string `json:"id"`
	OrderID       string `json:"order_id"`
	AmountPaise   int    `json:"amount_paise"`
	Currency      string `json:"currency"`
	Status        string `json:"status"` // pending | succeeded | failed | cancelled | refunded
	Outcome       string `json:"outcome"`
	FailureReason string `json:"failure_reason,omitempty"`
	CallbackURL   string `json:"callback_url"`
	Simulate      string `json:"simulate,omitempty"` // "decline" | "lost_webhook": like a real provider's test cards
	CreatedAt     string `json:"created_at"`
	CorrelationID string `json:"correlation_id,omitempty"`
}

func (p Payment) public() map[string]any {
	m := map[string]any{"id": p.ID, "order_id": p.OrderID, "amount_paise": p.AmountPaise, "currency": p.Currency, "status": p.Status, "created_at": p.CreatedAt}
	if p.Status == "failed" {
		m["failure_reason"] = p.FailureReason
	}
	return m
}

type delivery struct {
	EventID   string `json:"event_id"`
	PaymentID string `json:"payment_id"`
	Type      string `json:"type"`
	Attempt   int    `json:"attempt"`
	Copy      int    `json:"copy,omitempty"` // keeps a duplicate a separate member of the schedule (a sorted set)
}

type Knobs struct {
	DeclineRate   float64 `json:"declineRate"`
	DropRate      float64 `json:"dropRate"`
	DuplicateRate float64 `json:"duplicateRate"`
	Outage        bool    `json:"outage"`
	LatencyMs     int     `json:"latencyMs"`
}

type Mock struct {
	cfg    config.Config
	rdb    *redis.Client
	server *httpx.Server
	log    *slog.Logger
	m      *metrics.Registry
	hc     *http.Client
	mu     sync.Mutex
	knobs  Knobs
}

func New(cfg config.Config, rdb *redis.Client, a *auth.Authority) *Mock {
	log := logx.New("payment-mock")
	m := metrics.New("payment-mock")
	p := &Mock{cfg: cfg, rdb: rdb, log: log, m: m, server: httpx.NewServer("payment-mock", log, m, a, false),
		hc:    &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128}},
		knobs: Knobs{DeclineRate: cfg.DeclineRate, DropRate: cfg.DropRate, DuplicateRate: cfg.DuplicateRate}}
	p.server.LogSample = cfg.HTTPLogSample
	p.server.Before = append(p.server.Before, p.authenticate)
	h := p.server.Handle
	h("POST /v1/payments", p.create)
	h("GET /v1/payments/{id}", p.get)
	h("POST /v1/payments/{id}/cancel", p.cancel)
	h("POST /v1/payments/{id}/refund", p.refund)
	h("POST /v1/admin/config", p.configure)
	return p
}

func (p *Mock) Run(ctx context.Context) error {
	go p.worker(ctx)
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.server.Shutdown(c)
	}()
	return p.server.Listen(p.cfg.Ports.Payment)
}

func (p *Mock) authenticate(r *http.Request) error {
	if strings.HasPrefix(r.URL.Path, "/v1/") && r.Header.Get("Authorization") != "Bearer "+p.cfg.PaymentAPIKey {
		return apperr.Unauthorized("invalid api key")
	}
	return nil
}

func (p *Mock) gate() error {
	p.mu.Lock()
	k := p.knobs
	p.mu.Unlock()
	if k.LatencyMs > 0 {
		time.Sleep(time.Duration(k.LatencyMs) * time.Millisecond)
	}
	if k.Outage {
		return apperr.New(503, "provider_outage", "payment provider unavailable")
	}
	return nil
}

func (p *Mock) load(ctx context.Context, id string) (*Payment, error) {
	b, err := p.rdb.Get(ctx, "pay:"+id).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var x Payment
	return &x, json.Unmarshal(b, &x)
}

// remember is how long the provider keeps a payment: far longer than an order can stay open (minutes), short
// enough that finished payments do not pile up in Redis.
const remember = 24 * time.Hour

func (p *Mock) save(ctx context.Context, x *Payment) error {
	b, _ := json.Marshal(x)
	return p.rdb.Set(ctx, "pay:"+x.ID, b, remember).Err()
}

func (p *Mock) schedule(ctx context.Context, d delivery, after time.Duration) {
	b, _ := json.Marshal(d)
	p.rdb.ZAdd(ctx, "pay:schedule", redis.Z{Score: float64(time.Now().Add(after).UnixMilli()), Member: string(b)})
}

func newID(prefix string) string { return prefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:24] }

func (p *Mock) create(w http.ResponseWriter, r *http.Request) error {
	if err := p.gate(); err != nil {
		return err
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return apperr.BadRequest("Idempotency-Key required")
	}
	var in struct {
		OrderID     string `json:"order_id"`
		AmountPaise *int   `json:"amount_paise"`
		Currency    string `json:"currency"`
		CallbackURL string `json:"callback_url"`
		Simulate    string `json:"simulate"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	if in.OrderID == "" || in.AmountPaise == nil {
		return apperr.BadRequest("order_id and integer amount_paise required")
	}
	ctx := r.Context()
	if id, err := p.rdb.Get(ctx, "pay:idem:"+key).Result(); err == nil {
		if x, _ := p.load(ctx, id); x != nil {
			return httpx.JSON(w, 200, x.public())
		}
	}
	p.mu.Lock()
	k := p.knobs
	p.mu.Unlock()
	x := &Payment{ID: newID("pay_"), OrderID: in.OrderID, AmountPaise: *in.AmountPaise, Currency: in.Currency, Status: "pending",
		Outcome: "succeeded", CallbackURL: in.CallbackURL, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano), CorrelationID: reqctx.CorrelationID(ctx), Simulate: in.Simulate}
	if x.Currency == "" {
		x.Currency = "INR"
	}
	if x.CallbackURL == "" {
		x.CallbackURL = p.cfg.URLs.PublicWebhook
	}
	if (rand.Float64() < k.DeclineRate && x.Simulate == "") || x.Simulate == "decline" || x.AmountPaise <= 0 {
		x.Outcome, x.FailureReason = "failed", "card_declined"
	}
	// SET NX: two concurrent creates with the same key => exactly one payment.
	won, err := p.rdb.SetNX(ctx, "pay:idem:"+key, x.ID, remember).Result()
	if err != nil {
		return err
	}
	if !won {
		id, _ := p.rdb.Get(ctx, "pay:idem:"+key).Result()
		if prev, _ := p.load(ctx, id); prev != nil {
			return httpx.JSON(w, 200, prev.public())
		}
	}
	if err := p.save(ctx, x); err != nil {
		return err
	}
	p.m.Counter("payment_created_total", "Payments created", "outcome").WithLabelValues(x.Outcome).Inc()
	delay := p.cfg.PaymentMinDelay + time.Duration(rand.Float64()*float64(p.cfg.PaymentMaxDelay-p.cfg.PaymentMinDelay))
	d := delivery{EventID: newID("evt_"), PaymentID: x.ID, Type: "payment." + x.Outcome, Attempt: 1}
	p.schedule(ctx, d, delay)
	if rand.Float64() < k.DuplicateRate {
		d.Copy = 1 // same event id, so the receiver must recognise it as a duplicate
		p.schedule(ctx, d, delay+500*time.Millisecond+time.Duration(rand.IntN(3000))*time.Millisecond)
	}
	return httpx.JSON(w, 201, x.public())
}

func (p *Mock) find(w http.ResponseWriter, r *http.Request) (*Payment, error) {
	if err := p.gate(); err != nil {
		return nil, err
	}
	x, err := p.load(r.Context(), r.PathValue("id"))
	if err != nil {
		return nil, err
	}
	if x == nil {
		return nil, apperr.NotFound("payment not found")
	}
	return x, nil
}

func (p *Mock) get(w http.ResponseWriter, r *http.Request) error {
	x, err := p.find(w, r)
	if err != nil {
		return err
	}
	return httpx.JSON(w, 200, x.public())
}

func (p *Mock) cancel(w http.ResponseWriter, r *http.Request) error {
	x, err := p.find(w, r)
	if err != nil {
		return err
	}
	switch x.Status {
	case "cancelled", "failed":
		return httpx.JSON(w, 200, x.public())
	case "pending":
		x.Status = "cancelled"
		if err := p.save(r.Context(), x); err != nil {
			return err
		}
		return httpx.JSON(w, 200, x.public())
	}
	return apperr.Conflict("payment_not_cancellable", "payment is "+x.Status).WithDetails(x.public())
}

func (p *Mock) refund(w http.ResponseWriter, r *http.Request) error {
	x, err := p.find(w, r)
	if err != nil {
		return err
	}
	if x.Status == "refunded" {
		return httpx.JSON(w, 200, x.public())
	}
	if x.Status != "succeeded" {
		return apperr.Conflict("payment_not_refundable", "payment is "+x.Status).WithDetails(x.public())
	}
	x.Status = "refunded"
	if err := p.save(r.Context(), x); err != nil {
		return err
	}
	p.schedule(r.Context(), delivery{EventID: newID("evt_"), PaymentID: x.ID, Type: "payment.refunded", Attempt: 1}, 100*time.Millisecond)
	p.log.InfoContext(r.Context(), "payment refunded", "event", "payment_refunded", "payment_id", x.ID, "order_id", x.OrderID)
	return httpx.JSON(w, 200, x.public())
}

func (p *Mock) configure(w http.ResponseWriter, r *http.Request) error {
	var in map[string]json.RawMessage
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	p.mu.Lock()
	before := p.knobs
	cur, _ := json.Marshal(p.knobs)
	merged := map[string]json.RawMessage{}
	_ = json.Unmarshal(cur, &merged)
	for k, v := range in {
		merged[k] = v
	}
	b, _ := json.Marshal(merged)
	var next Knobs
	err := json.Unmarshal(b, &next)
	if err == nil {
		p.knobs = next
	}
	k := p.knobs
	if err == nil && k.Outage && in["outageSec"] != nil { // self-ending outage, so a demo cannot leave the provider down
		var secs float64
		if json.Unmarshal(in["outageSec"], &secs) == nil && secs > 0 {
			time.AfterFunc(time.Duration(secs*float64(time.Second)), func() {
				p.mu.Lock()
				p.knobs.Outage = false
				p.mu.Unlock()
				p.log.Warn("payment provider recovered", "event", "payment_provider_recovered", "ship", true)
			})
		}
	}
	p.mu.Unlock()
	if err != nil {
		return apperr.BadRequest("invalid knobs")
	}
	p.log.WarnContext(r.Context(), "payment provider behaviour changed", "event", "payment_knobs_changed", "change", before.diff(k), "ship", true)
	return httpx.JSON(w, 200, k)
}

// diff says what changed, for the "what changed?" part of an incident: "outage: false -> true".
func (k Knobs) diff(next Knobs) string {
	var out []string
	add := func(name string, a, b any) {
		if a != b {
			out = append(out, fmt.Sprintf("%s: %v -> %v", name, a, b))
		}
	}
	add("outage", k.Outage, next.Outage)
	add("latency ms", k.LatencyMs, next.LatencyMs)
	add("decline rate", k.DeclineRate, next.DeclineRate)
	add("dropped webhooks", k.DropRate, next.DropRate)
	add("duplicate webhooks", k.DuplicateRate, next.DuplicateRate)
	if len(out) == 0 {
		return "no change"
	}
	return strings.Join(out, ", ")
}

// ---------------------------------------------------------------- webhook delivery

func (p *Mock) worker(ctx context.Context) {
	for ctx.Err() == nil {
		due, err := p.rdb.ZRangeByScore(ctx, "pay:schedule", &redis.ZRangeBy{Min: "0", Max: formatMs(time.Now()), Count: 200}).Result()
		if err == nil {
			for _, m := range due {
				if n, _ := p.rdb.ZRem(ctx, "pay:schedule", m).Result(); n == 1 { // ZREM = claim
					var d delivery
					if json.Unmarshal([]byte(m), &d) == nil {
						go p.deliver(ctx, d)
					}
				}
			}
			if len(due) > 0 {
				continue
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func formatMs(t time.Time) string { return strconvI(t.UnixMilli()) }

func (p *Mock) deliver(ctx context.Context, d delivery) {
	x, err := p.load(ctx, d.PaymentID)
	if err != nil || x == nil {
		return
	}
	delivered := p.m.Counter("payment_webhooks_total", "Webhook delivery attempts", "type", "result")
	if d.Type != "payment.refunded" {
		if x.Status == "cancelled" {
			delivered.WithLabelValues(d.Type, "skipped_cancelled").Inc()
			return
		}
		if x.Status == "pending" { // the provider "settles" the payment at first delivery time
			x.Status = x.Outcome
			_ = p.save(ctx, x)
		}
	}
	if x.Simulate == "lost_webhook" { // settled at the provider, but the merchant is never told
		delivered.WithLabelValues(d.Type, "lost").Inc()
		return
	}
	p.mu.Lock()
	k := p.knobs
	p.mu.Unlock()
	if k.Outage || rand.Float64() < k.DropRate {
		delivered.WithLabelValues(d.Type, "dropped").Inc()
		p.retry(ctx, d, "dropped")
		return
	}
	data := map[string]any{"payment_id": x.ID, "order_id": x.OrderID, "amount_paise": x.AmountPaise, "currency": x.Currency, "status": x.Status}
	if x.FailureReason != "" {
		data["failure_reason"] = x.FailureReason
	}
	body, _ := json.Marshal(map[string]any{"id": d.EventID, "type": d.Type, "created": time.Now().Unix(), "data": data})
	req, _ := http.NewRequestWithContext(ctx, "POST", x.CallbackURL, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", webhook.Sign(p.cfg.WebhookSecret, body, time.Now()))
	cid := x.CorrelationID
	if cid == "" {
		cid = d.EventID
	}
	req.Header.Set("X-Correlation-Id", cid)
	resp, err := p.hc.Do(req)
	if err != nil {
		delivered.WithLabelValues(d.Type, "error").Inc()
		p.retry(ctx, d, err.Error())
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		delivered.WithLabelValues(d.Type, "ok").Inc()
		return
	}
	delivered.WithLabelValues(d.Type, "http_"+strconvI(int64(resp.StatusCode))).Inc()
	p.retry(ctx, d, resp.Status)
}

func (p *Mock) retry(ctx context.Context, d delivery, why string) {
	if d.Attempt >= 10 {
		p.log.Error("webhook delivery abandoned", "event", "webhook_gave_up", "payment_id", d.PaymentID, "type", d.Type, "why", why)
		return
	}
	backoff := min(30*time.Second, 500*time.Millisecond*time.Duration(1<<(d.Attempt-1)))
	d.Attempt++
	p.schedule(ctx, d, time.Duration(float64(backoff)*(0.5+rand.Float64())))
}
