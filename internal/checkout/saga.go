// Package checkout owns orders and orchestrates the payment saga:
//
//	reserve (inventory, before checkout)
//	  -> HOLD reservation for this order          (compensation: release)
//	  -> create order PENDING_PAYMENT             (+ outbox order.created)
//	  -> create payment at provider               (idempotency key = order id; async, retried by recovery)
//	  -> webhook payment.succeeded -> CONFIRM reservation -> CONFIRMED  (+ outbox order.confirmed)
//	                                  confirm refused (reservation lost) -> REFUND -> REFUNDED
//	     webhook payment.failed    -> RELEASE reservation -> FAILED
//	     no webhook by deadline    -> query provider; cancel if pending -> RELEASE -> EXPIRED
//	     success after we gave up  -> REFUND -> REFUNDED (never charge without delivering)
//
// Every step is idempotent and every terminal transition happens under SELECT … FOR UPDATE on the order,
// so a duplicated/late webhook racing the timeout worker cannot double-confirm or double-refund.
package checkout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soumyadeepSaha/xyz/internal/checkout/checkoutdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

type Order = checkoutdb.CheckoutOrder

// OrderView is the public JSON shape of an order.
type OrderView struct {
	ID              uuid.UUID `json:"id"`
	Status          string    `json:"status"`
	ReservationID   uuid.UUID `json:"reservation_id"`
	StoreID         string    `json:"store_id"`
	ProductID       string    `json:"product_id"`
	Qty             int32     `json:"qty"`
	AmountPaise     int32     `json:"amount_paise"`
	Currency        string    `json:"currency"`
	PaymentID       *string   `json:"payment_id"`
	FailureReason   *string   `json:"failure_reason"`
	PaymentDeadline time.Time `json:"payment_deadline"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
	Saga            any       `json:"saga,omitempty"`
}

func View(o Order) OrderView {
	return OrderView{o.ID, o.Status, o.ReservationID, o.StoreID, o.ProductID, o.Qty, o.AmountPaise, o.Currency, o.PaymentID, o.FailureReason, o.PaymentDeadline, o.CreatedAt, o.UpdatedAt, nil}
}

type Outcome struct {
	Outcome string     `json:"outcome"`
	Order   *OrderView `json:"order,omitempty"`
}

type Saga struct {
	cfg    config.Config
	pool   *pgxpool.Pool // API pool: POST /checkout and reads
	settle *pgxpool.Pool // settlement pool: webhooks + recovery (bulkhead: neither side can take the other's connections)
	q      *checkoutdb.Queries
	inv    *httpx.Client
	pay    *PayClient
	log    *slog.Logger
	m      *metrics.Registry
}

func NewSaga(cfg config.Config, pool, settle *pgxpool.Pool, inv *httpx.Client, pay *PayClient, log *slog.Logger, m *metrics.Registry) *Saga {
	return &Saga{cfg: cfg, pool: pool, settle: settle, q: checkoutdb.New(pool), inv: inv, pay: pay, log: log, m: m}
}

func (s *Saga) stepTimer(step string) func() {
	h := s.m.Histogram("saga_step_seconds", "Latency of each saga step", nil, "step")
	start := time.Now()
	return func() { h.WithLabelValues(step).Observe(time.Since(start).Seconds()) }
}

func (s *Saga) outcome(status string) {
	s.m.Counter("checkout_orders_total", "Orders reaching a status", "status").WithLabelValues(status).Inc()
}

func (s *Saga) compensation(kind string) {
	s.m.Counter("saga_compensations_total", "Saga compensations executed", "kind").WithLabelValues(kind).Inc()
}

func detail(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	b, _ := json.Marshal(v)
	return b
}

func step(ctx context.Context, q *checkoutdb.Queries, orderID uuid.UUID, name, outcome string, d any) error {
	return q.InsertSagaStep(ctx, checkoutdb.InsertSagaStepParams{OrderID: orderID, Step: name, Outcome: outcome, Detail: detail(d)})
}

func emit(ctx context.Context, q *checkoutdb.Queries, o Order, typ string) error {
	e, err := events.New(ctx, typ, "checkout", "order", o.ID.String(), o.ID.String(), int64(o.Version), map[string]any{
		"order_id": o.ID, "user_id": o.UserID, "reservation_id": o.ReservationID, "store_id": o.StoreID, "product_id": o.ProductID,
		"qty": o.Qty, "amount_paise": o.AmountPaise, "status": o.Status, "failure_reason": o.FailureReason, "payment_id": o.PaymentID,
	})
	if err != nil {
		return err
	}
	b, _ := json.Marshal(e)
	return q.InsertOutbox(ctx, checkoutdb.InsertOutboxParams{EventID: e.EventID, Topic: string(events.TopicOrders), PartitionKey: o.ID.String(), Envelope: b})
}

func (s *Saga) transition(ctx context.Context, q *checkoutdb.Queries, o Order, status string, reason *string, paymentID *string) (Order, error) {
	n, err := q.TransitionOrder(ctx, checkoutdb.TransitionOrderParams{Status: status, FailureReason: reason, PaymentID: paymentID, ID: o.ID})
	if err != nil {
		return n, err
	}
	if err := emit(ctx, q, n, "checkout.order."+strings.ToLower(status)); err != nil {
		return n, err
	}
	s.outcome(status)
	return n, nil
}

func (s *Saga) GetOrder(ctx context.Context, id uuid.UUID, userID string) (*Order, error) {
	o, err := s.q.GetOrder(ctx, checkoutdb.GetOrderParams{ID: id})
	if store.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if userID != "" && o.UserID != userID {
		return nil, nil
	}
	return &o, nil
}

func (s *Saga) Steps(ctx context.Context, id uuid.UUID) ([]checkoutdb.ListSagaStepsRow, error) {
	return s.q.ListSagaSteps(ctx, checkoutdb.ListSagaStepsParams{OrderID: id})
}

// ------------------------------------------------------------------ start (POST /checkout)

type heldReservation struct {
	StoreID    string `json:"store_id"`
	ProductID  string `json:"product_id"`
	Qty        int32  `json:"qty"`
	PricePaise int32  `json:"price_paise"`
}

// Start runs the synchronous half of the saga. simulate is a demo knob ("decline", "lost_webhook") forwarded to
// the mock payment provider for this one order; it is empty in normal operation.
func (s *Saga) Start(ctx context.Context, userID string, reservationID uuid.UUID, simulate string) (int, Order, error) {
	if o, err := s.q.GetOrderByReservation(ctx, checkoutdb.GetOrderByReservationParams{ReservationID: reservationID}); err == nil {
		if o.UserID != userID {
			return 0, o, apperr.NotFound("reservation not found")
		}
		return 200, o, nil
	} else if !store.IsNoRows(err) {
		return 0, Order{}, err
	}

	orderID := uuid.New()
	holdFor := s.cfg.PaymentTimeout + s.cfg.HoldGrace
	done := s.stepTimer("hold")
	res, err := s.inv.Call(ctx, "inventory", "POST", "/internal/reservations/"+reservationID.String()+"/hold",
		map[string]any{"order_id": orderID, "hold_sec": int(holdFor.Seconds())}, httpx.CallOpts{UserID: userID, Timeout: 2 * time.Second})
	done()
	if err != nil {
		var ue *httpx.UpstreamError
		if errors.As(err, &ue) {
			s.log.WarnContext(ctx, "inventory hold "+ue.Reason, "event", "upstream_failure", "target", "inventory", "op", "hold", "reason", ue.Reason, "reservation_id", reservationID)
			return 0, Order{}, apperr.Unavailable("inventory_unavailable", 1)
		}
		return 0, Order{}, err
	}
	switch {
	case res.Status == 404:
		return 0, Order{}, apperr.NotFound("reservation not found")
	case res.Status == 409:
		// Another checkout (different key) won the race for this reservation: return its order. The hold comes just
		// before the order is written, so give the winner a moment.
		for range 10 {
			if o, err := s.q.GetOrderByReservation(ctx, checkoutdb.GetOrderByReservationParams{ReservationID: reservationID}); err == nil && o.UserID == userID {
				return 200, o, nil
			}
			if !strings.Contains(string(res.Body), "held_by_other_order") {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		var e apperr.Error
		_ = json.Unmarshal(res.Body, &e)
		if e.Code == "" {
			e.Code = "reservation_unavailable"
		}
		return 0, Order{}, apperr.Conflict(e.Code, "reservation can no longer be checked out").WithDetails(e.Details)
	case res.Status >= 500:
		return 0, Order{}, apperr.Unavailable("inventory_error", 1)
	case res.Status >= 400:
		return 0, Order{}, apperr.New(res.Status, "inventory_error", string(res.Body))
	}
	var held heldReservation
	if err := res.Decode(&held); err != nil {
		return 0, Order{}, err
	}

	done = s.stepTimer("create_order")
	var order Order
	created := false
	err = store.Tx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		o, err := q.InsertOrder(ctx, checkoutdb.InsertOrderParams{
			ID: orderID, UserID: userID, ReservationID: reservationID, StoreID: held.StoreID, ProductID: held.ProductID,
			Qty: held.Qty, AmountPaise: held.PricePaise * held.Qty, TimeoutMs: s.cfg.PaymentTimeout.Milliseconds(),
		})
		if store.IsNoRows(err) {
			return nil // ON CONFLICT (reservation_id): someone else created it
		}
		if err != nil {
			return err
		}
		order, created = o, true
		if err := emit(ctx, q, o, "checkout.order.created"); err != nil {
			return err
		}
		return step(ctx, q, orderID, "hold_reservation", "ok", map[string]any{"reservation_id": reservationID, "hold_sec": int(holdFor.Seconds())})
	})
	done()
	if err != nil {
		return 0, Order{}, err
	}
	if !created {
		o, err := s.q.GetOrderByReservation(ctx, checkoutdb.GetOrderByReservationParams{ReservationID: reservationID})
		return 200, o, err
	}
	s.outcome("PENDING_PAYMENT")
	// Payment initiation is asynchronous: the client polls the order anyway, so it doesn't wait for the
	// provider round-trip. If this attempt fails (or the process dies), the recovery worker retries it.
	go func(o Order) {
		bg := context.WithoutCancel(ctx)
		if _, err := s.InitiatePayment(bg, o, simulate); err != nil {
			s.log.WarnContext(bg, "payment initiation failed; recovery worker will retry", "event", "payment_initiation_deferred", "order_id", o.ID, "err", err.Error())
		}
	}(order)
	return 201, order, nil
}

func (s *Saga) InitiatePayment(ctx context.Context, o Order, simulate string) (Order, error) {
	done := s.stepTimer("create_payment")
	defer done()
	r, err := s.pay.do(ctx, "POST", "/v1/payments", map[string]any{"order_id": o.ID, "amount_paise": o.AmountPaise, "currency": o.Currency, "callback_url": s.cfg.URLs.PublicWebhook, "simulate": simulate}, "order-"+o.ID.String())
	if err != nil {
		return o, err
	}
	if r.Status >= 400 {
		return o, errors.New("payment create rejected: " + string(r.Body))
	}
	var p ProviderPayment
	if err := json.Unmarshal(r.Body, &p); err != nil {
		return o, err
	}
	n, err := s.q.SetOrderPayment(ctx, checkoutdb.SetOrderPaymentParams{PaymentID: &p.ID, ID: o.ID})
	if err != nil && !store.IsNoRows(err) {
		return o, err
	}
	_ = step(ctx, s.q, o.ID, "create_payment", "ok", map[string]any{"payment_id": p.ID})
	if err == nil {
		return n, nil
	}
	return o, nil
}

// ------------------------------------------------------------------ webhook

type WebhookEvent struct {
	EventID       string
	Type          string
	OrderID       string
	PaymentID     string
	AmountPaise   *int32
	FailureReason string
}

func (s *Saga) OnWebhook(ctx context.Context, ev WebhookEvent) (Outcome, error) {
	var out Outcome
	err := store.Tx(ctx, s.settle, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		var oid *uuid.UUID
		if u, err := uuid.Parse(ev.OrderID); err == nil {
			oid = &u
		}
		n, err := q.InsertWebhookEvent(ctx, checkoutdb.InsertWebhookEventParams{EventID: ev.EventID, OrderID: oid, Type: ev.Type})
		if err != nil {
			return err
		}
		if n == 0 {
			out = Outcome{Outcome: "duplicate"}
			return nil
		}
		var o Order
		if oid != nil {
			o, err = q.LockOrder(ctx, checkoutdb.LockOrderParams{ID: *oid})
		} else {
			pid := ev.PaymentID
			o, err = q.LockOrderByPayment(ctx, checkoutdb.LockOrderByPaymentParams{PaymentID: &pid})
		}
		if store.IsNoRows(err) {
			s.log.WarnContext(ctx, "webhook for unknown order ignored", "event", "webhook_unknown_order", "type", ev.Type, "order_id", ev.OrderID, "payment_id", ev.PaymentID)
			out = Outcome{Outcome: "unknown_order"}
			return nil
		}
		if err != nil {
			return err
		}
		pid := ev.PaymentID
		var pidp *string
		if pid != "" {
			pidp = &pid
		} else {
			pidp = o.PaymentID
		}
		switch ev.Type {
		case "payment.succeeded":
			out, err = s.settleSuccess(ctx, q, o, pidp, "webhook", ev.AmountPaise)
		case "payment.failed":
			reason := ev.FailureReason
			if reason == "" {
				reason = "payment_failed"
			}
			out, err = s.settleFailure(ctx, q, o, reason, "FAILED", "webhook")
		default:
			v := View(o)
			out, err = Outcome{Outcome: "noted", Order: &v}, step(ctx, q, o.ID, "webhook_"+ev.Type, "noted", nil)
		}
		return err
	})
	return out, err
}

func ptr[T any](v T) *T { return &v }

// settleSuccess: payment captured. Confirm the stock, or refund if the reservation was lost. Never double-confirms.
func (s *Saga) settleSuccess(ctx context.Context, q *checkoutdb.Queries, o Order, paymentID *string, source string, amount *int32) (Outcome, error) {
	if o.Status == "CONFIRMED" || o.Status == "REFUNDED" {
		v := View(o)
		return Outcome{"already_terminal", &v}, step(ctx, q, o.ID, "payment_succeeded_"+source, "ignored_terminal", map[string]any{"status": o.Status})
	}
	if amount != nil && *amount != o.AmountPaise {
		s.log.ErrorContext(ctx, "payment amount mismatch; refunding", "event", "payment_amount_mismatch", "order_id", o.ID, "expected", o.AmountPaise, "got", *amount)
		return s.refund(ctx, q, o, paymentID, "amount_mismatch")
	}
	if o.Status == "PENDING_PAYMENT" {
		r, err := s.inventory(ctx, "confirm", o, "")
		if err != nil {
			return Outcome{}, err
		}
		if r == "ok" {
			if err := step(ctx, q, o.ID, "confirm_reservation", "ok", map[string]any{"source": source}); err != nil {
				return Outcome{}, err
			}
			n, err := s.transition(ctx, q, o, "CONFIRMED", nil, paymentID)
			v := View(n)
			return Outcome{"confirmed", &v}, err
		}
		if err := step(ctx, q, o.ID, "confirm_reservation", "refused", map[string]any{"source": source, "reason": r}); err != nil {
			return Outcome{}, err
		}
		return s.refund(ctx, q, o, paymentID, "reservation_lost")
	}
	// FAILED / EXPIRED: we already released the stock, but the money arrived — give it back.
	return s.refund(ctx, q, o, paymentID, "paid_after_"+strings.ToLower(o.Status))
}

func (s *Saga) refund(ctx context.Context, q *checkoutdb.Queries, o Order, paymentID *string, reason string) (Outcome, error) {
	pid := paymentID
	if pid == nil {
		pid = o.PaymentID
	}
	if pid != nil {
		r, err := s.pay.do(ctx, "POST", "/v1/payments/"+*pid+"/refund", map[string]any{}, "refund-"+o.ID.String())
		if err != nil {
			return Outcome{}, apperr.Unavailable("refund_failed", 2) // rollback => webhook retried => refund retried
		}
		if r.Status >= 400 && !strings.Contains(string(r.Body), "payment_not_refundable") {
			return Outcome{}, apperr.Unavailable("refund_rejected", 2)
		}
	}
	if o.Status == "PENDING_PAYMENT" {
		_, _ = s.inventory(ctx, "release", o, reason)
	}
	s.compensation("refund")
	if err := step(ctx, q, o.ID, "refund_payment", "ok", map[string]any{"reason": reason, "payment_id": pid}); err != nil {
		return Outcome{}, err
	}
	n, err := s.transition(ctx, q, o, "REFUNDED", &reason, pid)
	s.log.WarnContext(ctx, "payment refunded (compensation)", "event", "order_refunded", "order_id", o.ID, "reason", reason)
	v := View(n)
	return Outcome{"refunded", &v}, err
}

// settleFailure: payment failed / timed out. Release the reservation (compensation).
func (s *Saga) settleFailure(ctx context.Context, q *checkoutdb.Queries, o Order, reason, status, source string) (Outcome, error) {
	if o.Status != "PENDING_PAYMENT" {
		v := View(o)
		return Outcome{"already_terminal", &v}, step(ctx, q, o.ID, "payment_failed_"+source, "ignored_terminal", map[string]any{"status": o.Status})
	}
	r, err := s.inventory(ctx, "release", o, reason)
	if err != nil {
		return Outcome{}, err
	}
	if r != "ok" {
		s.log.WarnContext(ctx, "reservation release refused", "event", "release_refused", "order_id", o.ID, "reason", r)
	}
	s.compensation("release")
	outcome := "ok"
	if r != "ok" {
		outcome = "refused:" + r
	}
	if err := step(ctx, q, o.ID, "release_reservation", outcome, map[string]any{"reason": reason, "source": source}); err != nil {
		return Outcome{}, err
	}
	n, err := s.transition(ctx, q, o, status, &reason, nil)
	v := View(n)
	return Outcome{strings.ToLower(status), &v}, err
}

// inventory calls confirm/release; returns "ok" or a conflict code; a 503 error (=> tx rollback => retry later)
// when inventory is unreachable.
func (s *Saga) inventory(ctx context.Context, op string, o Order, reason string) (string, error) {
	body := map[string]any{"order_id": o.ID}
	if reason != "" {
		body["reason"] = reason
	}
	r, err := s.inv.Call(ctx, "inventory", "POST", "/internal/reservations/"+o.ReservationID.String()+"/"+op, body, httpx.CallOpts{UserID: o.UserID, Timeout: 2500 * time.Millisecond})
	if err != nil {
		var ue *httpx.UpstreamError
		if errors.As(err, &ue) {
			s.log.WarnContext(ctx, "inventory "+op+" "+ue.Reason, "event", "upstream_failure", "target", "inventory", "op", op, "reason", ue.Reason, "order_id", o.ID)
			return "", apperr.Unavailable("inventory_"+op+"_unavailable", 1)
		}
		return "", err
	}
	switch {
	case r.Status == 200:
		return "ok", nil
	case r.Status == 404 || r.Status == 409:
		var e apperr.Error
		_ = json.Unmarshal(r.Body, &e)
		if e.Code == "" {
			e.Code = "http_" + strconv.Itoa(r.Status)
		}
		return e.Code, nil
	}
	return "", apperr.Unavailable("inventory_"+op+"_failed", 1)
}

// ------------------------------------------------------------------ recovery worker

var errUnresolved = errors.New("could not resolve timed-out payment")

// RecoverOnce drives stuck sagas: retries payment creation, resolves orders past their payment deadline and
// re-checks payments whose webhook has not arrived.
func (s *Saga) RecoverOnce(ctx context.Context) int {
	handled := 0
	unpaid, err := s.q.ListUnpaidOrders(ctx, checkoutdb.ListUnpaidOrdersParams{Lim: 100})
	if err == nil {
		for _, o := range unpaid {
			if _, err := s.InitiatePayment(ctx, o, ""); err == nil {
				handled++
			}
		}
	}
	var cursor checkoutdb.LockNextTimedOutOrderParams
	for ctx.Err() == nil {
		found := false
		err := store.Tx(ctx, s.settle, func(tx pgx.Tx) error {
			q := s.q.WithTx(tx)
			o, err := q.LockNextTimedOutOrder(ctx, cursor)
			if store.IsNoRows(err) {
				return nil
			}
			if err != nil {
				return err
			}
			found = true
			cursor = checkoutdb.LockNextTimedOutOrderParams{AfterDeadline: o.PaymentDeadline, AfterID: o.ID}
			return s.resolveTimedOut(ctx, q, o)
		})
		if err != nil {
			s.log.ErrorContext(ctx, "saga recovery step failed; will retry", "event", "saga_recovery_error", "order_id", cursor.AfterID, "err", err.Error())
			if errors.Is(err, errUnresolved) {
				continue // only this order is stuck: the ones behind it must not wait for it
			}
			break // provider, inventory or database unreachable: stop and retry on the next pass
		}
		if !found {
			break
		}
		handled++
	}
	return handled + s.recheckPayments(ctx)
}

// recheckPayments asks the provider about payments that have had no webhook for PaymentRecheck. A webhook that
// is lost for good then delays an order by seconds instead of until its deadline. It reads first and locks
// second: the order row is locked only when there is something to settle, and only acts if still PENDING_PAYMENT,
// so it cannot race the webhook, the timeout worker or another replica.
func (s *Saga) recheckPayments(ctx context.Context) int {
	waiting, err := s.q.ListUnconfirmedPayments(ctx, checkoutdb.ListUnconfirmedPaymentsParams{OlderMs: s.cfg.PaymentRecheck.Milliseconds(), Lim: 50})
	if err != nil {
		return 0
	}
	settled, failures := 0, 0
	for _, w := range waiting {
		r, err := s.pay.do(ctx, "GET", "/v1/payments/"+*w.PaymentID, nil, "")
		if err != nil {
			return settled // provider unreachable: the next pass retries
		}
		var p ProviderPayment
		if r.Status != 200 || json.Unmarshal(r.Body, &p) != nil || (p.Status != "succeeded" && p.Status != "failed") {
			continue // still pending: keep waiting for the webhook or the deadline
		}
		err = store.Tx(ctx, s.settle, func(tx pgx.Tx) error {
			q := s.q.WithTx(tx)
			o, err := q.LockOrder(ctx, checkoutdb.LockOrderParams{ID: w.ID})
			if err != nil || o.Status != "PENDING_PAYMENT" {
				return err
			}
			if p.Status == "succeeded" {
				_, err = s.settleSuccess(ctx, q, o, ptr(p.ID), "recheck", ptr(int32(p.AmountPaise)))
				return err
			}
			reason := p.FailureReason
			if reason == "" {
				reason = "payment_failed"
			}
			_, err = s.settleFailure(ctx, q, o, reason, "FAILED", "recheck")
			return err
		})
		if err != nil {
			s.log.WarnContext(ctx, "payment recheck failed; will retry", "event", "payment_recheck_failed", "order_id", w.ID, "err", err.Error())
			if failures++; failures == 3 {
				return settled // inventory is struggling: do not hold up the rest of the recovery loop
			}
			continue
		}
		settled++
	}
	return settled
}

func (s *Saga) resolveTimedOut(ctx context.Context, q *checkoutdb.Queries, o Order) error {
	if err := step(ctx, q, o.ID, "payment_timeout", "detected", map[string]any{"deadline": o.PaymentDeadline}); err != nil {
		return err
	}
	if o.PaymentID == nil {
		_, err := s.settleFailure(ctx, q, o, "payment_not_initiated", "EXPIRED", "timeout")
		return err
	}
	r, err := s.pay.do(ctx, "GET", "/v1/payments/"+*o.PaymentID, nil, "")
	if err != nil {
		return err
	}
	if r.Status == 404 { // the provider has no such payment, so no money was taken
		_, err = s.settleFailure(ctx, q, o, "payment_unknown_to_provider", "EXPIRED", "timeout_query")
		return err
	}
	var p ProviderPayment
	_ = json.Unmarshal(r.Body, &p)
	switch p.Status {
	case "refunded": // an earlier refund reached the provider but our commit was lost: finish it (same refund key)
		_, err = s.refund(ctx, q, o, ptr(p.ID), "refund_recovered")
		return err
	case "succeeded":
		_, err = s.settleSuccess(ctx, q, o, ptr(p.ID), "timeout_query", nil)
		return err
	case "failed", "cancelled":
		reason := p.FailureReason
		if reason == "" {
			reason = "payment_" + p.Status
		}
		_, err = s.settleFailure(ctx, q, o, reason, "FAILED", "timeout_query")
		return err
	}
	// Still pending: cancel at the provider; if it slipped to succeeded meanwhile, take the success path.
	c, err := s.pay.do(ctx, "POST", "/v1/payments/"+*o.PaymentID+"/cancel", map[string]any{}, "cancel-"+o.ID.String())
	if err != nil {
		return err
	}
	if c.Status == 200 {
		_, err = s.settleFailure(ctx, q, o, "payment_timeout", "EXPIRED", "timeout_cancel")
		return err
	}
	if strings.Contains(string(c.Body), `"status":"succeeded"`) {
		_, err = s.settleSuccess(ctx, q, o, o.PaymentID, "timeout_race", nil)
		return err
	}
	return fmt.Errorf("%w %s", errUnresolved, *o.PaymentID)
}

// RequestHash fingerprints a checkout request for Idempotency-Key reuse detection.
func RequestHash(reservationID string) string {
	h := sha256.Sum256([]byte(`{"reservation_id":"` + reservationID + `"}`))
	return hex.EncodeToString(h[:])
}
