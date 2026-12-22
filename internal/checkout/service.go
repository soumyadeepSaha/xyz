package checkout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/soumyadeepSaha/xyz/internal/checkout/checkoutdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/bulkhead"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
	"github.com/soumyadeepSaha/xyz/internal/platform/webhook"
)

// Service is the checkout HTTP API. Idempotency:
//   - POST /checkout requires Idempotency-Key; (user, key) -> stored response. Same key + same body => original
//     response replayed; same key + different body => 422; concurrent duplicate => waits, then replays.
//   - one order per reservation (UNIQUE), regardless of keys;
//   - webhooks deduped by provider event id; transitions serialised by the order row lock.
type Service struct {
	cfg    config.Config
	saga   *Saga
	q      *checkoutdb.Queries
	server *httpx.Server
	relay  *events.Relay
	log    *slog.Logger
	m      *metrics.Registry

	slots    *bulkhead.Keyed    // new checkouts: only a few run at once, so settling paid orders is never crowded out
	settling singleflight.Group // webhook events being settled right now, by event id
}

func New(cfg config.Config, pool, settle *pgxpool.Pool, rdb *redis.Client, a *auth.Authority) *Service {
	log := logx.New("checkout")
	m := metrics.New("checkout")
	inv := httpx.NewClient("checkout", a, map[string]string{"inventory": cfg.URLs.Inventory}, log)
	pay := &PayClient{BaseURL: cfg.URLs.Payment, APIKey: cfg.PaymentAPIKey, HC: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 256}}, Breaker: httpx.NewBreaker()}
	s := &Service{
		cfg: cfg, saga: NewSaga(cfg, pool, settle, inv, pay, log, m), q: checkoutdb.New(pool), log: log, m: m,
		server: httpx.NewServer("checkout", log, m, a, true),
		relay:  &events.Relay{Pool: pool, Redis: rdb, Schema: "checkout", Partitions: cfg.Partitions, Keep: cfg.StreamKeep, MaxBehind: cfg.StreamMaxBehind, Log: log, Metrics: m},
	}
	s.slots = bulkhead.New(cfg.CheckoutConcurrency, cfg.CheckoutQueue, 5*time.Second)
	s.server.LogSample = cfg.HTTPLogSample
	s.server.Handle("POST /internal/checkout", s.checkout)
	s.server.Handle("GET /internal/orders/{id}", s.getOrder)
	s.server.Handle("POST /internal/payments/webhook", s.webhook)
	return s
}

func (s *Service) Saga() *Saga { return s.saga }

func (s *Service) Run(ctx context.Context) error {
	go s.relay.Run(ctx)
	go func() {
		for ctx.Err() == nil {
			if n := s.saga.RecoverOnce(ctx); n > 0 {
				s.log.Info("saga recovery progressed orders", "event", "saga_recovered", "count", n)
			}
			select {
			case <-ctx.Done():
			case <-time.After(s.cfg.RecoveryInterval):
			}
		}
	}()
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.server.Shutdown(c)
	}()
	return s.server.Listen(s.cfg.Ports.Checkout)
}

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F-]{36}$`)

func (s *Service) idem(result string) {
	s.m.Counter("idempotency_total", "Idempotency-Key outcomes", "result").WithLabelValues(result).Inc()
}

func (s *Service) checkout(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	userID := reqctx.UserID(ctx)
	if userID == "" {
		return apperr.BadRequest("user context missing")
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		return apperr.BadRequest("Idempotency-Key header is required")
	}
	if len(key) > 200 {
		return apperr.BadRequest("Idempotency-Key too long")
	}
	var in struct {
		ReservationID string `json:"reservation_id"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	rid, err := uuid.Parse(in.ReservationID)
	if err != nil || !uuidRe.MatchString(in.ReservationID) {
		return apperr.BadRequest("reservation_id must be a UUID")
	}
	hash := RequestHash(rid.String())
	if s.slots.Full("checkout") { // refuse before doing any work: turning someone away must stay cheap
		s.idem("refused_busy")
		return apperr.TooMany(2, "checkout_busy")
	}
	// Two rounds: when a twin request takes the key first, or gives it up again, look once more.
	for range 2 {
		if answered, err := s.replay(ctx, w, userID, key, hash); answered || err != nil {
			return err
		}
		claimed := false
		err := s.slots.Do(ctx, "checkout", func() error {
			n, err := s.q.ClaimIdempotencyKey(ctx, checkoutdb.ClaimIdempotencyKeyParams{UserID: userID, IdemKey: key, RequestHash: hash})
			if claimed = n == 1; err != nil || !claimed {
				return err
			}
			return s.start(ctx, w, userID, key, rid, r.Header.Get("X-Simulate-Payment"))
		})
		if claimed || err != nil {
			return err
		}
	}
	return s.inProgress()
}

func (s *Service) inProgress() error {
	s.idem("in_progress")
	e := apperr.Conflict("request_in_progress", "a request with this Idempotency-Key is still in progress")
	e.Headers = map[string]string{"Retry-After": "1"}
	return e
}

// replay answers a request whose key is known with the first request's result, waiting for it if that request is
// still running. It returns false when the key is free.
func (s *Service) replay(ctx context.Context, w http.ResponseWriter, userID, key, hash string) (bool, error) {
	for range 40 {
		row, err := s.q.GetIdempotencyKey(ctx, checkoutdb.GetIdempotencyKeyParams{UserID: userID, IdemKey: key})
		if store.IsNoRows(err) {
			return false, nil
		}
		if err != nil {
			return true, err
		}
		if row.RequestHash != hash {
			s.idem("mismatch")
			return true, apperr.New(422, "idempotency_key_reused", "Idempotency-Key was already used with a different request")
		}
		if row.StatusCode != nil {
			s.idem("replayed")
			w.Header().Set("Idempotent-Replayed", "true")
			var prev struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(row.Response, &prev) == nil {
				if oid, err := uuid.Parse(prev.ID); err == nil {
					if o, _ := s.saga.GetOrder(ctx, oid, userID); o != nil {
						return true, httpx.JSON(w, int(*row.StatusCode), View(*o)) // refreshed status
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(int(*row.StatusCode))
			_, err := w.Write(row.Response)
			return true, err
		}
	}
	return true, s.inProgress()
}

// start runs the saga for a freshly claimed key and stores the answer under it.
func (s *Service) start(ctx context.Context, w http.ResponseWriter, userID, key string, rid uuid.UUID, simulate string) error {
	s.idem("new")
	status, order, err := s.saga.Start(ctx, userID, rid, simulate)
	if err != nil {
		var ae *apperr.Error
		if errors.As(err, &ae) && ae.Status >= 400 && ae.Status < 500 && ae.Status != 429 {
			// Deterministic client errors are remembered (replaying them is correct).
			b, _ := json.Marshal(map[string]any{"error": ae.Code, "message": ae.Message})
			sc := int32(ae.Status)
			_ = s.q.CompleteIdempotencyKey(ctx, checkoutdb.CompleteIdempotencyKeyParams{StatusCode: &sc, Response: b, UserID: userID, IdemKey: key})
		} else {
			// Transient failure: release the key so the client can safely retry with the same key.
			_ = s.q.ReleaseIdempotencyKey(ctx, checkoutdb.ReleaseIdempotencyKeyParams{UserID: userID, IdemKey: key})
			if ae == nil || ae.Status >= 500 {
				s.log.ErrorContext(ctx, "checkout failed", "event", "checkout_failed", "reservation_id", rid, "err", err.Error())
			}
		}
		return err
	}
	view := View(order)
	b, _ := json.Marshal(view)
	sc := int32(status)
	if err := s.q.CompleteIdempotencyKey(ctx, checkoutdb.CompleteIdempotencyKeyParams{StatusCode: &sc, Response: b, UserID: userID, IdemKey: key}); err != nil {
		return err
	}
	s.log.InfoContext(ctx, "checkout accepted", "event", "checkout_started", "order_id", order.ID, "reservation_id", rid, "status", order.Status)
	return httpx.JSON(w, status, view)
}

func (s *Service) getOrder(w http.ResponseWriter, r *http.Request) error {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return apperr.NotFound("order not found")
	}
	info := reqctx.From(r.Context())
	owner := info.UserID
	if info.Caller == "eval" || info.Caller == "ops-copilot" {
		owner = ""
	}
	o, err := s.saga.GetOrder(r.Context(), id, owner)
	if err != nil {
		return err
	}
	if o == nil {
		return apperr.NotFound("order not found")
	}
	v := View(*o)
	if r.URL.Query().Get("include") == "saga" {
		steps, err := s.saga.Steps(r.Context(), id)
		if err != nil {
			return err
		}
		v.Saga = steps
	}
	return httpx.JSON(w, 200, v)
}

// webhook verifies the signature over the raw body (forwarded verbatim by the gateway) and settles the saga.
func (s *Service) webhook(w http.ResponseWriter, r *http.Request) error {
	raw := httpx.Body(r)
	counter := s.m.Counter("payment_webhooks_received_total", "Payment webhooks received", "result")
	if ok, reason := webhook.Verify(s.cfg.WebhookSecret, raw, r.Header.Get("X-Signature"), 5*time.Minute, time.Now()); !ok {
		counter.WithLabelValues("rejected_" + reason).Inc()
		s.log.WarnContext(r.Context(), "payment webhook signature rejected", "event", "webhook_rejected", "reason", reason)
		return apperr.New(400, "invalid_signature", reason)
	}
	ev, err := ParseWebhook(raw)
	if err != nil {
		return apperr.BadRequest("unparseable webhook")
	}
	// The provider may hang up while we work. Finish anyway: its next delivery then finds the event done, instead of
	// starting the same work again, which is how a busy minute turns into a storm of repeats. A delivery that
	// arrives in the meantime shares this one's result.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 20*time.Second)
	defer cancel()
	res, err, _ := s.settling.Do(ev.EventID, func() (any, error) { return s.saga.OnWebhook(ctx, ev) })
	if err != nil {
		return err
	}
	out := res.(Outcome)
	counter.WithLabelValues(out.Outcome).Inc()
	s.log.InfoContext(r.Context(), "payment webhook processed", "event", "webhook_processed", "type", ev.Type, "event_id", ev.EventID, "order_id", ev.OrderID, "outcome", out.Outcome)
	return httpx.JSON(w, 200, map[string]any{"received": true, "outcome": out.Outcome, "order": out.Order})
}

// ParseWebhook is tolerant of common provider shapes: {id,type,data:{…}}, data.object, status instead of type,
// order_id at top level or in metadata. Without an id, the event id is the body's SHA-256.
func ParseWebhook(raw []byte) (WebhookEvent, error) {
	var b map[string]any
	if err := json.Unmarshal(raw, &b); err != nil {
		return WebhookEvent{}, err
	}
	data := b
	if d, ok := b["data"].(map[string]any); ok {
		data = d
		if obj, ok := d["object"].(map[string]any); ok {
			data = obj
		}
	}
	str := func(m map[string]any, k string) string {
		if v, ok := m[k].(string); ok {
			return v
		}
		return ""
	}
	typ := str(b, "type")
	if typ == "" {
		st := strings.ToLower(firstOf(str(data, "status"), str(b, "status")))
		switch st {
		case "succeeded", "success", "paid", "captured":
			typ = "payment.succeeded"
		case "failed", "declined", "failure":
			typ = "payment.failed"
		case "":
		default:
			typ = "payment." + st
		}
	}
	switch typ {
	case "payment.success", "payment.captured", "payment_intent.succeeded":
		typ = "payment.succeeded"
	case "payment_intent.payment_failed":
		typ = "payment.failed"
	}
	ev := WebhookEvent{
		EventID: firstOf(str(b, "id"), str(b, "event_id")),
		Type:    typ,
		OrderID: firstOf(str(data, "order_id"), str(b, "order_id")),
		PaymentID: firstOf(str(data, "payment_id"), func() string {
			if id := str(data, "id"); strings.HasPrefix(id, "pay_") {
				return id
			}
			return ""
		}()),
		FailureReason: str(data, "failure_reason"),
	}
	if md, ok := data["metadata"].(map[string]any); ok && ev.OrderID == "" {
		ev.OrderID = str(md, "order_id")
	}
	if a, ok := data["amount_paise"].(float64); ok {
		v := int32(a)
		ev.AmountPaise = &v
	}
	if ev.EventID == "" {
		h := sha256.Sum256(raw)
		ev.EventID = hex.EncodeToString(h[:])
	}
	return ev, nil
}

func firstOf(xs ...string) string {
	for _, x := range xs {
		if x != "" {
			return x
		}
	}
	return ""
}
