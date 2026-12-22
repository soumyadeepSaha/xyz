package inventory

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/inventory/inventorydb"
	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/bulkhead"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// Service is the inventory HTTP API (internal only: every route needs an internal JWT).
type Service struct {
	cfg     config.Config
	repo    *Repo
	server  *httpx.Server
	log     *slog.Logger
	bulk    *bulkhead.Keyed // reserves, per product: one hot product cannot crowd out the others
	total   *bulkhead.Keyed // reserves, all products: they cannot crowd out holding, confirming and releasing
	inside  atomic.Int64    // reserves running or waiting here, all products together
	soldOut sync.Map        // sku -> time.Time (short negative cache under a sold-out stampede)
	chaosMu sync.Mutex
	chaos   struct {
		latency   time.Duration
		errorRate float64
		until     time.Time
	}
	relay *events.Relay
	m     *metrics.Registry
}

func New(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, a *auth.Authority) *Service {
	log := logx.New("inventory")
	m := metrics.New("inventory")
	s := &Service{
		cfg: cfg, repo: NewRepo(pool), log: log, m: m,
		// Both waits together are half of the gateway's 3 s timeout: a line that is too slow answers 429, not 503.
		bulk:   bulkhead.New(cfg.PerSKUConcurrency, cfg.PerSKUQueue, time.Second),
		total:  bulkhead.New(cfg.ReserveConcurrency, 2000, 500*time.Millisecond),
		server: httpx.NewServer("inventory", log, m, a, true),
		relay:  &events.Relay{Pool: pool, Redis: rdb, Schema: "inventory", Partitions: cfg.Partitions, Keep: cfg.StreamKeep, MaxBehind: cfg.StreamMaxBehind, Log: log, Metrics: m},
	}
	s.server.LogSample = cfg.HTTPLogSample
	s.routes()
	return s
}

func (s *Service) Repo() *Repo { return s.repo }

func (s *Service) routes() {
	h := s.server.Handle
	h("POST /internal/reservations", s.reserve)
	h("POST /internal/reservations/nearest", s.reserveNearest)
	h("POST /internal/reservations/{id}/hold", s.hold)
	h("POST /internal/reservations/{id}/confirm", s.confirm)
	h("POST /internal/reservations/{id}/release", s.release)
	h("GET /internal/reservations/{id}", s.get)
	h("POST /internal/seed", s.seed)
	h("GET /internal/stock/{storeId}/{productId}", s.audit)
	h("GET /internal/events", s.eventLog)
	h("POST /internal/admin/chaos", s.setChaos)
}

// Run serves HTTP and runs the TTL sweeper and outbox relay until ctx is done.
func (s *Service) Run(ctx context.Context) error {
	go s.sweep(ctx)
	go s.relay.Run(ctx)
	go func() {
		<-ctx.Done()
		sctx, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		_ = s.server.Shutdown(sctx)
	}()
	return s.server.Listen(s.cfg.Ports.Inventory)
}

func (s *Service) count(result string) {
	s.m.Counter("inventory_reservations_total", "Reservation attempts", "result").WithLabelValues(result).Inc()
}

type reserveReq struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Qty       *int   `json:"qty"`
}

func (s *Service) user(r *http.Request) (string, error) {
	if u := reqctx.UserID(r.Context()); u != "" {
		return u, nil
	}
	return "", apperr.BadRequest("user context missing")
}

// admit runs a reserve inside both bulkheads, or answers 429 when they stay full. The line is limited per product
// and in total, so that everyone in it can be served before the gateway stops waiting.
func (s *Service) admit(ctx context.Context, sku string, reserve func() error) error {
	defer s.inside.Add(-1)
	if s.inside.Add(1) > int64(40*s.cfg.ReserveConcurrency) {
		return apperr.TooMany(1, "backpressure")
	}
	return s.bulk.Do(ctx, sku, func() error { return s.total.Do(ctx, "reserve", reserve) })
}

func (s *Service) reserve(w http.ResponseWriter, r *http.Request) error {
	var in reserveReq
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	qty := 1
	if in.Qty != nil {
		qty = *in.Qty
	}
	if in.StoreID == "" || in.ProductID == "" {
		return apperr.BadRequest("store_id and product_id are required")
	}
	if qty < 1 || qty > 10 {
		return apperr.BadRequest("qty must be an integer 1..10")
	}
	key := skuKey(in.StoreID, in.ProductID)
	if until, ok := s.soldOut.Load(key); ok && time.Now().Before(until.(time.Time)) {
		s.count("sold_out_cached")
		return apperr.Conflict("sold_out", "product is sold out at this store").WithDetails(map[string]any{"store_id": in.StoreID, "product_id": in.ProductID, "available": 0})
	}
	userID, err := s.user(r)
	if err != nil {
		return err
	}
	var res ReserveResult
	lat := s.m.Histogram("inventory_reserve_db_seconds", "Reserve statement latency", []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1})
	err = s.admit(r.Context(), key, func() error {
		start := time.Now()
		defer func() { lat.WithLabelValues().Observe(time.Since(start).Seconds()) }()
		var e error
		res, e = s.repo.Reserve(r.Context(), ReserveInput{StoreID: in.StoreID, ProductID: in.ProductID, UserID: userID, Qty: int32(qty), TTL: s.cfg.ReservationTTL, IdempotencyKey: r.Header.Get("Idempotency-Key")})
		return e
	})
	if err != nil {
		return err
	}
	switch res.Kind {
	case "unknown_sku":
		s.count("unknown")
		return apperr.NotFound("unknown store/product")
	case "sold_out":
		s.count("sold_out")
		if res.Available == 0 {
			s.soldOut.Store(key, time.Now().Add(s.cfg.SoldOutCache))
		}
		return apperr.Conflict("sold_out", "insufficient stock").WithDetails(map[string]any{"store_id": in.StoreID, "product_id": in.ProductID, "available": res.Available})
	}
	status := 201
	if res.Replayed {
		s.count("replayed")
		status = 200
	} else {
		s.count("ok")
	}
	return httpx.JSON(w, status, map[string]any{
		"reservation_id": res.ReservationID, "store_id": in.StoreID, "product_id": in.ProductID, "qty": qty,
		"status": "ACTIVE", "expires_at": res.ExpiresAt, "remaining": res.Remaining,
	})
}

func (s *Service) reserveNearest(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		ProductID string   `json:"product_id"`
		Qty       *int     `json:"qty"`
		Lat       *float64 `json:"lat"`
		Lng       *float64 `json:"lng"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	if in.ProductID == "" || in.Lat == nil || in.Lng == nil {
		return apperr.BadRequest("product_id, lat, lng required")
	}
	qty := 1
	if in.Qty != nil {
		qty = *in.Qty
	}
	if qty < 1 || qty > 10 {
		return apperr.BadRequest("qty must be an integer 1..10")
	}
	userID, err := s.user(r)
	if err != nil {
		return err
	}
	cands, err := s.repo.Q.NearestStoresWithStock(r.Context(), inventorydb.NearestStoresWithStockParams{Lat: *in.Lat, Lng: *in.Lng, ProductID: in.ProductID, Qty: int32(qty), Lim: 5})
	if err != nil {
		return err
	}
	// The candidate list is a hint; the conditional UPDATE is the arbiter, so try stores in distance order.
	for _, c := range cands {
		var res ReserveResult
		err := s.admit(r.Context(), skuKey(c.StoreID, in.ProductID), func() error {
			var e error
			res, e = s.repo.Reserve(r.Context(), ReserveInput{StoreID: c.StoreID, ProductID: in.ProductID, UserID: userID, Qty: int32(qty), TTL: s.cfg.ReservationTTL})
			return e
		})
		if err != nil {
			return err
		}
		if res.Kind == "ok" {
			s.count("ok_nearest")
			return httpx.JSON(w, 201, map[string]any{
				"reservation_id": res.ReservationID, "store_id": c.StoreID, "product_id": in.ProductID, "qty": qty,
				"distance_km": float64(int(c.DistanceKm*100)) / 100, "expires_at": res.ExpiresAt, "remaining": res.Remaining,
			})
		}
	}
	s.count("sold_out_nearest")
	return apperr.Conflict("sold_out", "no nearby store has stock")
}

func (s *Service) injectFault() error {
	s.chaosMu.Lock()
	c := s.chaos
	s.chaosMu.Unlock()
	if c.until.IsZero() || time.Now().After(c.until) {
		return nil
	}
	time.Sleep(c.latency)
	if rand.Float64() < c.errorRate {
		return apperr.New(500, "injected_fault", "injected fault: inventory dependency error")
	}
	return nil
}

func (s *Service) transitionReply(w http.ResponseWriter, op string, t Transition, err error) error {
	if err != nil {
		return err
	}
	result := t.Kind
	if t.Idempotent {
		result = "idempotent"
	}
	s.m.Counter("inventory_transitions_total", "Reservation state transitions", "op", "result").WithLabelValues(op, result).Inc()
	switch t.Kind {
	case "not_found":
		return apperr.NotFound("reservation not found")
	case "conflict":
		return apperr.Conflict(t.Reason, "cannot "+op+": reservation is "+t.Status).WithDetails(map[string]any{"status": t.Status})
	}
	return httpx.JSON(w, 200, map[string]any{
		"id": t.Res.ID, "store_id": t.Res.StoreID, "product_id": t.Res.ProductID, "user_id": t.Res.UserID, "qty": t.Res.Qty,
		"status": t.Res.Status, "order_id": t.Res.OrderID, "expires_at": t.Res.ExpiresAt, "price_paise": t.PricePaise, "idempotent": t.Idempotent,
	})
}

func pathUUID(r *http.Request, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(r.PathValue(name))
	if err != nil {
		return uuid.Nil, apperr.NotFound("reservation not found")
	}
	return id, nil
}

type orderReq struct {
	OrderID string `json:"order_id"`
	HoldSec *int   `json:"hold_sec"`
	Reason  string `json:"reason"`
}

func (s *Service) hold(w http.ResponseWriter, r *http.Request) error {
	if err := s.injectFault(); err != nil {
		return err
	}
	id, err := pathUUID(r, "id")
	if err != nil {
		return err
	}
	var in orderReq
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	oid, err := uuid.Parse(in.OrderID)
	if err != nil {
		return apperr.BadRequest("order_id required")
	}
	hold := s.cfg.PaymentTimeout + s.cfg.HoldGrace
	if in.HoldSec != nil {
		hold = time.Duration(*in.HoldSec) * time.Second
	}
	t, err := s.repo.Hold(r.Context(), id, oid, reqctx.UserID(r.Context()), hold)
	return s.transitionReply(w, "hold", t, err)
}

func (s *Service) confirm(w http.ResponseWriter, r *http.Request) error {
	if err := s.injectFault(); err != nil {
		return err
	}
	id, err := pathUUID(r, "id")
	if err != nil {
		return err
	}
	var in orderReq
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	oid, err := uuid.Parse(in.OrderID)
	if err != nil {
		return apperr.BadRequest("order_id required")
	}
	t, err := s.repo.Confirm(r.Context(), id, oid)
	return s.transitionReply(w, "confirm", t, err)
}

func (s *Service) release(w http.ResponseWriter, r *http.Request) error {
	id, err := pathUUID(r, "id")
	if err != nil {
		return err
	}
	var in orderReq
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	var oid *uuid.UUID
	if u, err := uuid.Parse(in.OrderID); err == nil {
		oid = &u
	}
	reason := in.Reason
	if reason == "" {
		reason = "released"
	}
	t, err := s.repo.Release(r.Context(), id, oid, reason, false)
	if err == nil && t.Kind == "ok" {
		s.soldOut.Delete(skuKey(t.Res.StoreID, t.Res.ProductID))
	}
	return s.transitionReply(w, "release", t, err)
}

func (s *Service) get(w http.ResponseWriter, r *http.Request) error {
	id, err := pathUUID(r, "id")
	if err != nil {
		return err
	}
	m, err := s.repo.Q.GetReservation(r.Context(), inventorydb.GetReservationParams{ID: id})
	if err != nil {
		return apperr.NotFound("reservation not found")
	}
	return httpx.JSON(w, 200, fromModel(m))
}

func (s *Service) seed(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		StoreID    string   `json:"store_id"`
		ProductID  string   `json:"product_id"`
		Stock      *int     `json:"stock"`
		PricePaise *int     `json:"price_paise"`
		Name       string   `json:"name"`
		IsFlash    *bool    `json:"is_flash"`
		Lat        *float64 `json:"lat"`
		Lng        *float64 `json:"lng"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	if in.StoreID == "" || in.ProductID == "" || in.Stock == nil || *in.Stock < 0 {
		return apperr.BadRequest("store_id, product_id, stock required")
	}
	si := SeedInput{StoreID: in.StoreID, ProductID: in.ProductID, Stock: int32(*in.Stock), PricePaise: 49900, Name: in.Name, IsFlash: true}
	if in.PricePaise != nil {
		si.PricePaise = int32(*in.PricePaise)
	}
	if si.Name == "" {
		si.Name = "Festival item " + in.ProductID
	}
	if in.IsFlash != nil {
		si.IsFlash = *in.IsFlash
	}
	if in.Lat != nil && in.Lng != nil {
		si.Lat, si.Lng = *in.Lat, *in.Lng
	}
	st, err := s.repo.Seed(r.Context(), si)
	if err != nil {
		return err
	}
	s.soldOut.Delete(skuKey(st.StoreID, st.ProductID))
	s.log.InfoContext(r.Context(), "stock seeded", "event", "stock_seeded", "store_id", st.StoreID, "product_id", st.ProductID, "stock", st.Total)
	return httpx.JSON(w, 200, st)
}

func (s *Service) audit(w http.ResponseWriter, r *http.Request) error {
	storeID, productID := r.PathValue("storeId"), r.PathValue("productId")
	a, err := s.repo.Audit(r.Context(), storeID, productID)
	if err != nil {
		return err
	}
	if a == nil {
		return apperr.NotFound("unknown store/product")
	}
	return httpx.JSON(w, 200, map[string]any{
		"store_id": storeID, "product_id": productID, "total": a.Total, "available": a.Available, "reserved": a.Reserved,
		"sold": a.Sold, "version": a.Version, "open_qty": a.OpenQty, "confirmed_qty": a.ConfirmedQty,
		"confirmed_reservations": a.ConfirmedReservations, "oversold": a.Oversold, "invariant_ok": a.InvariantOK,
	})
}

func (s *Service) eventLog(w http.ResponseWriter, r *http.Request) error {
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_id"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	rows, err := s.repo.Q.EventsAfter(r.Context(), inventorydb.EventsAfterParams{AfterID: after, Lim: int32(limit)})
	if err != nil {
		return err
	}
	next := after
	if len(rows) > 0 {
		next = rows[len(rows)-1].ID
	}
	evs := make([]any, len(rows))
	for i, x := range rows {
		evs[i] = x.Envelope
	}
	return httpx.JSON(w, 200, map[string]any{"events": evs, "next_after_id": next})
}

func (s *Service) setChaos(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.ChaosEnabled {
		return apperr.NotFound("not found")
	}
	var in struct {
		LatencyMs   int     `json:"latency_ms"`
		ErrorRate   float64 `json:"error_rate"`
		DurationSec *int    `json:"duration_sec"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	d := 60
	if in.DurationSec != nil {
		d = *in.DurationSec
	}
	s.chaosMu.Lock()
	s.chaos.latency, s.chaos.errorRate, s.chaos.until = time.Duration(in.LatencyMs)*time.Millisecond, in.ErrorRate, time.Now().Add(time.Duration(d)*time.Second)
	s.chaosMu.Unlock()
	s.log.WarnContext(r.Context(), "fault injection enabled on inventory saga endpoints", "event", "chaos_injected", "latency_ms", in.LatencyMs, "error_rate", in.ErrorRate, "duration_sec", d, "ship", true)
	return httpx.JSON(w, 200, map[string]any{"latency_ms": in.LatencyMs, "error_rate": in.ErrorRate, "duration_sec": d})
}

func (s *Service) sweep(ctx context.Context) {
	expired := s.m.Counter("inventory_expired_total", "Reservations expired by TTL sweeper")
	queued := s.m.Gauge("inventory_bulkhead_queued", "Reserves waiting for a bulkhead slot")
	for ctx.Err() == nil {
		n, err := s.repo.SweepExpired(ctx, 200)
		if err != nil && ctx.Err() == nil {
			s.log.Error("ttl sweeper failed", "event", "sweeper_error", "err", err.Error())
		}
		if n > 0 {
			expired.WithLabelValues().Add(float64(n))
			s.log.Info("expired reservations released", "event", "reservations_expired", "count", n)
			s.soldOut.Range(func(k, _ any) bool { s.soldOut.Delete(k); return true })
		}
		queued.WithLabelValues().Set(float64(s.bulk.Queued() + s.total.Queued()))
		if n == 200 {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(s.cfg.SweepInterval):
		}
	}
}
