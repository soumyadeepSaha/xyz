// Package notification sends exactly one notification per order event: processed_events + UNIQUE(event_id)
// in the same transaction make it idempotent under redelivery.
package notification

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/notification/notificationdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

type orderPayload struct {
	OrderID       uuid.UUID `json:"order_id"`
	UserID        string    `json:"user_id"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int       `json:"qty"`
	FailureReason *string   `json:"failure_reason"`
}

type message struct{ channel, template, body string }

func render(typ string, p orderPayload) *message {
	short := p.OrderID.String()[:8]
	reason := ""
	if p.FailureReason != nil {
		reason = *p.FailureReason
	}
	switch typ {
	case "checkout.order.confirmed":
		return &message{"push", "order_confirmed", fmt.Sprintf("Your order %s is confirmed — %d x %s from store %s. Arriving in minutes!", short, p.Qty, p.ProductID, p.StoreID)}
	case "checkout.order.failed":
		return &message{"push", "payment_failed", fmt.Sprintf("Payment for order %s failed (%s). Your items were released.", short, reason)}
	case "checkout.order.expired":
		return &message{"push", "order_expired", fmt.Sprintf("Order %s timed out waiting for payment. No money was taken.", short)}
	case "checkout.order.refunded":
		return &message{"sms", "order_refunded", fmt.Sprintf("Sorry! Order %s could not be fulfilled; a full refund is on its way.", short)}
	}
	return nil
}

type Worker struct {
	cfg      config.Config
	pool     *pgxpool.Pool
	log      *slog.Logger
	m        *metrics.Registry
	server   *httpx.Server
	consumer *events.Consumer
}

func New(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, a *auth.Authority) *Worker {
	log := logx.New("notification")
	m := metrics.New("notification")
	w := &Worker{cfg: cfg, pool: pool, log: log, m: m, server: httpx.NewServer("notification", log, m, a, false)}
	w.consumer = &events.Consumer{Group: "notification", Topic: events.TopicOrders, LogSample: cfg.HTTPLogSample, Partitions: cfg.Partitions, LeaseTTL: cfg.LeaseTTL,
		MaxDeliveries: cfg.MaxDeliveries, Redis: rdb, Log: log, Metrics: m, Handler: w.handle}
	return w
}

func (w *Worker) handle(ctx context.Context, e events.Envelope) error {
	var p orderPayload
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return err
	}
	msg := render(e.Type, p)
	if msg == nil {
		return nil
	}
	sent := false
	err := store.Tx(ctx, w.pool, func(tx pgx.Tx) error {
		q := notificationdb.New(tx)
		n, err := q.MarkProcessed(ctx, notificationdb.MarkProcessedParams{Consumer: "notification", EventID: e.EventID})
		if err != nil || n == 0 {
			return err
		}
		sent = true
		oid := p.OrderID
		return q.InsertNotification(ctx, notificationdb.InsertNotificationParams{EventID: e.EventID, UserID: p.UserID, OrderID: &oid, Channel: msg.channel, Template: msg.template, Body: msg.body})
	})
	if err != nil {
		return err
	}
	if sent {
		w.m.Counter("notifications_sent_total", "Notifications sent", "template").WithLabelValues(msg.template).Inc()
		w.log.InfoContext(ctx, msg.body, "event", "notification_sent", "template", msg.template, "channel", msg.channel, "order_id", p.OrderID)
	}
	return nil
}

func (w *Worker) Run(ctx context.Context) error {
	go func() {
		if err := w.consumer.Run(ctx); err != nil && ctx.Err() == nil {
			w.log.Error("consumer stopped", "err", err.Error())
		}
	}()
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.server.Shutdown(c)
	}()
	return w.server.Listen(w.cfg.Ports.Notification)
}
