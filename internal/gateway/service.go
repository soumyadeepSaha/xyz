// Package gateway is the only public entry point. Defences on the hot path, cheapest first:
// in-flight cap (local) -> JWT -> one Redis round-trip (sold-out fast path, per-user token bucket,
// FIFO waiting room) -> circuit breaker -> inventory (per-SKU bulkhead, then the DB).
// Every shed is 429 + Retry-After so well-behaved clients back off instead of hammering.
package gateway

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
)

type Service struct {
	cfg      config.Config
	rdb      *redis.Client
	auth     *auth.Authority
	limiter  *Limiter
	client   *httpx.Client
	server   *httpx.Server
	log      *slog.Logger
	m        *metrics.Registry
	inflight atomic.Int64
	busy     atomic.Int64 // until this time (unix ms) checkout said it is full: refuse here, at a tenth of the cost
	page     []byte       // the front page, rendered once

	mu          sync.Mutex
	lastCatalog map[string]*httpx.Result
	flashCache  map[string]flashEntry
}

type flashEntry struct {
	flash bool
	at    time.Time
}

func New(cfg config.Config, rdb *redis.Client, a *auth.Authority) *Service {
	log := logx.New("gateway")
	m := metrics.New("gateway")
	s := &Service{
		cfg: cfg, rdb: rdb, auth: a, limiter: &Limiter{rdb: rdb}, log: log, m: m,
		server: httpx.NewServer("gateway", log, m, a, false),
		client: httpx.NewClient("gateway", a, map[string]string{
			"inventory": cfg.URLs.Inventory, "checkout": cfg.URLs.Checkout, "catalog": cfg.URLs.Catalog, "ops-copilot": cfg.URLs.Ops,
		}, log),
		lastCatalog: map[string]*httpx.Result{}, flashCache: map[string]flashEntry{},
		page: renderPage(cfg),
	}
	s.client.Upstream = m.Histogram("upstream_request_seconds", "Service-to-service call latency (client side)", nil, "target", "code_class")
	s.server.LogSample = cfg.HTTPLogSample
	s.server.AllowTrace = s.allowTrace
	s.server.BodyLimit = 128 << 10
	s.routes()
	return s
}

func (s *Service) Run(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.server.Shutdown(c)
	}()
	return s.server.Listen(s.cfg.Ports.Gateway)
}

func (s *Service) shed(reason string) {
	s.m.Counter("gateway_shed_total", "Requests shed by the gateway", "reason").WithLabelValues(reason).Inc()
}

// guard wraps a handler with the global in-flight cap (backpressure before anything queues).
func (s *Service) guard(h httpx.Handler) httpx.Handler {
	g := s.m.Gauge("gateway_inflight", "In-flight requests")
	return func(w http.ResponseWriter, r *http.Request) error {
		if s.inflight.Add(1) > s.cfg.MaxInFlight {
			s.inflight.Add(-1)
			s.shed("inflight_cap")
			return apperr.TooMany(1, "overloaded").WithDetails(map[string]any{"reason": "gateway in-flight cap reached"})
		}
		g.WithLabelValues().Set(float64(s.inflight.Load()))
		defer s.inflight.Add(-1)
		return h(w, r)
	}
}

func (s *Service) routes() {
	h := func(p string, fn httpx.Handler) { s.server.Handle(p, s.guard(fn)) }
	h("GET /api/stores/{storeId}/products", s.products)
	h("GET /api/stores/{storeId}/restock-suggestions", s.restock)
	h("POST /api/cart/reserve", s.reserve)
	h("POST /api/cart/reserve-nearest", s.reserveNearest)
	h("GET /api/waiting-room/{storeId}/{productId}", s.waitingRoom)
	h("POST /api/checkout", s.checkout)
	h("GET /api/orders/{id}", s.order)
	h("POST /api/payments/webhook", s.webhook)
	h("POST /api/auth/token", s.token)
	h("POST /api/eval/setup", s.evalSetup)
	h("GET /api/eval/stats", s.evalStats)
	h("POST /api/eval/incident", s.evalIncident)
	h("POST /api/ops/ask", s.opsAsk)
	h("GET /api/ops/summary", s.opsSummary)
	h("GET /api/ops/trace/{id}", s.opsTrace)
	h("GET /dashboard", s.dashboard)
	s.server.Handle("GET /api/openapi.yaml", s.openapi)
	s.server.Handle("GET /docs", s.docs)
	s.server.Handle("GET /ready", s.ready, httpx.NoTelemetry())
	s.server.Handle("GET /{$}", s.home)
	s.server.Handle("GET /assets/{file}", s.asset)
}

func (s *Service) authenticate(r *http.Request) (auth.User, error) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return auth.User{}, apperr.Unauthorized("missing bearer token")
	}
	u, err := s.auth.VerifyUser(strings.TrimPrefix(h, "Bearer "))
	if err != nil {
		return auth.User{}, apperr.Unauthorized("invalid or expired token")
	}
	*r = *r.WithContext(reqctx.WithUser(r.Context(), u.ID))
	return u, nil
}

// clientIP is the address used for per-IP limits. X-Forwarded-For is never trusted, because callers can put
// anything in it; behind a proxy, CLIENT_IP_HEADER names the header that proxy always overwrites.
func (s *Service) clientIP(r *http.Request) string {
	if h := s.cfg.ClientIPHeader; h != "" {
		if ip := net.ParseIP(strings.TrimSpace(r.Header.Get(h))); ip != nil {
			return ip.String()
		}
	}
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	return host
}

// allowTrace lets a caller follow a few of its requests through every service (X-Correlation-Id: trace-...). A new
// id costs a token and works for 50 requests, so nobody can crowd other lines out of the log this way.
func (s *Service) allowTrace(r *http.Request, id string) bool {
	key := "trace:" + id
	n, err := s.rdb.Incr(r.Context(), key).Result()
	if err != nil {
		return false
	}
	if n == 1 {
		s.rdb.Expire(r.Context(), key, 10*time.Minute)
		if ok, _, _ := s.limiter.Take(r.Context(), "ip:"+s.clientIP(r)+":trace-id", 0.5, 10); !ok {
			s.rdb.Set(r.Context(), key, 1000, 10*time.Minute) // refused now, refused later
			return false
		}
	}
	return n <= 50
}

func (s *Service) rateLimit(ctx context.Context, key string, rate, burst float64, reason string) error {
	ok, retry, err := s.limiter.Take(ctx, key, rate, burst)
	if err != nil {
		s.log.WarnContext(ctx, "rate limiter fail-open", "event", "rate_limiter_unavailable", "err", err.Error())
		return nil
	}
	if !ok {
		s.shed(reason)
		return apperr.TooMany(retry, "rate_limited").WithDetails(map[string]any{"scope": reason})
	}
	return nil
}

// upstream converts transport failures into shed (429) or 503 responses with Retry-After.
func (s *Service) upstream(ctx context.Context, target string, res *httpx.Result, err error) (*httpx.Result, error) {
	if err == nil {
		return res, nil
	}
	var ue *httpx.UpstreamError
	if errors.As(err, &ue) {
		if ue.Reason == "canceled" { // the client went away; nobody is waiting for this answer
			return nil, apperr.Unavailable("client_closed_request", 1)
		}
		s.shed(target + "_" + ue.Reason)
		s.log.ErrorContext(ctx, "upstream "+target+" "+ue.Reason, "event", "upstream_failure", "target", target, "reason", ue.Reason, "err", ue.Error())
		if ue.Reason == "circuit_open" {
			return nil, apperr.TooMany(2, "shedding_load").WithDetails(map[string]any{"upstream": target})
		}
		return nil, apperr.Unavailable(target+"_unavailable", 1)
	}
	return nil, err
}

var created = map[int]int{201: 200} // contract: success is 200

// ------------------------------------------------------------ catalog (public browse)

func (s *Service) products(w http.ResponseWriter, r *http.Request) error {
	if err := s.rateLimit(r.Context(), "ip:"+s.clientIP(r), s.cfg.IPRPS, s.cfg.IPBurst, "ip"); err != nil {
		return err
	}
	storeID := r.PathValue("storeId")
	res, err := s.client.Call(r.Context(), "catalog", "GET", "/internal/stores/"+url.PathEscape(storeID)+"/products", nil, httpx.CallOpts{Timeout: 1500 * time.Millisecond})
	if err == nil && res.Status == 200 {
		s.mu.Lock()
		s.lastCatalog[storeID] = res
		s.mu.Unlock()
	}
	if err != nil || res.Status >= 500 {
		s.mu.Lock()
		stale := s.lastCatalog[storeID]
		s.mu.Unlock()
		if stale != nil { // catalog stays up even if the catalog service is down
			s.shed("catalog_stale")
			w.Header().Set("X-Cache", "gateway-stale")
			w.Header().Set("Content-Type", "application/json")
			_, werr := w.Write(stale.Body)
			return werr
		}
		if err != nil {
			return apperr.Unavailable("catalog_unavailable", 1)
		}
	}
	return httpx.Forward(w, res, nil)
}

func (s *Service) restock(w http.ResponseWriter, r *http.Request) error {
	if _, err := s.authenticate(r); err != nil {
		return err
	}
	path := "/internal/stores/" + url.PathEscape(r.PathValue("storeId")) + "/restock-suggestions"
	if q := r.URL.RawQuery; q != "" {
		path += "?" + q
	}
	res, err := s.call(r.Context(), "catalog", "GET", path, nil, httpx.CallOpts{})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

// call performs a service call and converts transport failures into shed/503 responses.
func (s *Service) call(ctx context.Context, target, method, path string, body any, o httpx.CallOpts) (*httpx.Result, error) {
	res, err := s.client.Call(ctx, target, method, path, body, o)
	return s.upstream(ctx, target, res, err)
}

// ------------------------------------------------------------ reserve

func (s *Service) isFlash(ctx context.Context, productID string) bool {
	s.mu.Lock()
	c, ok := s.flashCache[productID]
	s.mu.Unlock()
	if ok && time.Since(c.at) < 5*time.Second {
		return c.flash
	}
	flash := true // default: treat as flash (safer)
	if off, err := s.rdb.SIsMember(ctx, "flash:products:off", productID).Result(); err == nil {
		flash = !off
	}
	s.mu.Lock()
	s.flashCache[productID] = flashEntry{flash, time.Now()}
	s.mu.Unlock()
	return flash
}

type reserveIn struct {
	StoreID   any `json:"store_id"`
	ProductID any `json:"product_id"`
	Qty       any `json:"qty"`
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return ""
}

// asWhole accepts a whole number >= 0, also when it arrives as a string.
func asWhole(v any) (int, bool) {
	f, ok := v.(float64)
	if str, isText := v.(string); isText {
		n, err := strconv.ParseFloat(strings.TrimSpace(str), 64)
		f, ok = n, err == nil
	}
	if !ok || f != math.Trunc(f) || f < 0 || f > math.MaxInt32 {
		return 0, false
	}
	return int(f), true
}

func asQty(v any) (int, bool) {
	if v == nil {
		return 1, true
	}
	f, ok := v.(float64)
	if !ok || f != math.Trunc(f) || f < 1 || f > 10 {
		return 0, false
	}
	return int(f), true
}

func (s *Service) reserve(w http.ResponseWriter, r *http.Request) error {
	u, err := s.authenticate(r)
	if err != nil {
		return err
	}
	var in reserveIn
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	storeID, productID := asString(in.StoreID), asString(in.ProductID)
	qty, ok := asQty(in.Qty)
	if storeID == "" || productID == "" {
		return apperr.BadRequest("store_id and product_id are required")
	}
	if !ok {
		return apperr.BadRequest("qty must be an integer between 1 and 10")
	}
	sku := storeID + ":" + productID
	ctx := r.Context()
	d, err := s.limiter.Edge(ctx, sku, u.ID, s.isFlash(ctx, productID), s.cfg.UserRPS, s.cfg.UserBurst, s.cfg.FlashAdmitPerSec, s.cfg.FlashAdmitBurst)
	if err != nil {
		s.log.WarnContext(ctx, "edge admission fail-open (inventory bulkhead still protects the DB)", "event", "edge_admission_unavailable", "err", err.Error())
	} else {
		wr := s.m.Counter("waiting_room_total", "Waiting room decisions", "result")
		switch d.Kind {
		case "soldout":
			s.shed("sold_out_fast_path")
			return apperr.Conflict("sold_out", "product is sold out at this store").WithDetails(map[string]any{"store_id": storeID, "product_id": productID, "available": 0})
		case "rate":
			s.shed("user")
			return apperr.TooMany(d.RetryAfter, "rate_limited").WithDetails(map[string]any{"scope": "user"})
		case "queue":
			wr.WithLabelValues("queued").Inc()
			s.shed("waiting_room")
			w.Header().Set("X-Waiting-Room-Position", strconv.FormatInt(d.Position, 10))
			return apperr.TooMany(math.Max(1, d.RetryAfter), "waiting_room").WithDetails(map[string]any{"position": d.Position, "ticket": d.Ticket, "eta_sec": math.Ceil(d.RetryAfter)})
		default:
			wr.WithLabelValues("admitted").Inc()
		}
	}
	if s.client.Breaker("inventory").Open() {
		s.shed("inventory_circuit_open")
		return apperr.TooMany(2, "shedding_load").WithDetails(map[string]any{"upstream": "inventory"})
	}
	// With a key the call can be repeated if the inventory copy dies before it answers, without taking a second unit.
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = "auto-" + uuid.NewString()
	}
	hdr := map[string]string{"Idempotency-Key": key}
	res, err := s.call(ctx, "inventory", "POST", "/internal/reservations",
		map[string]any{"store_id": storeID, "product_id": productID, "qty": qty}, httpx.CallOpts{UserID: u.ID, Headers: hdr})
	if err != nil {
		return err
	}
	if res.Status == 429 {
		s.shed("inventory_busy")
	}
	return httpx.Forward(w, res, created)
}

func (s *Service) reserveNearest(w http.ResponseWriter, r *http.Request) error {
	u, err := s.authenticate(r)
	if err != nil {
		return err
	}
	if err := s.rateLimit(r.Context(), "user:"+u.ID+":reserve", s.cfg.UserRPS, s.cfg.UserBurst, "user"); err != nil {
		return err
	}
	res, err := s.call(r.Context(), "inventory", "POST", "/internal/reservations/nearest", nil, httpx.CallOpts{UserID: u.ID, RawBody: httpx.Body(r), Once: true})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, created)
}

func (s *Service) waitingRoom(w http.ResponseWriter, r *http.Request) error {
	u, err := s.authenticate(r)
	if err != nil {
		return err
	}
	storeID, productID := r.PathValue("storeId"), r.PathValue("productId")
	in, pos, eta, err := s.limiter.Peek(r.Context(), storeID+":"+productID, u.ID, s.cfg.FlashAdmitPerSec)
	if err != nil {
		return err
	}
	return httpx.JSON(w, 200, map[string]any{"store_id": storeID, "product_id": productID, "in_queue": in, "position": pos, "eta_sec": math.Ceil(eta)})
}

// ------------------------------------------------------------ checkout + orders

func (s *Service) checkout(w http.ResponseWriter, r *http.Request) error {
	u, err := s.authenticate(r)
	if err != nil {
		return err
	}
	if time.Now().UnixMilli() < s.busy.Load() {
		s.shed("checkout_busy")
		return apperr.TooMany(2, "checkout_busy")
	}
	if err := s.rateLimit(r.Context(), "user:"+u.ID+":checkout", s.cfg.UserRPS, s.cfg.UserBurst, "user"); err != nil {
		return err
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return apperr.BadRequest("Idempotency-Key header is required")
	}
	body := httpx.Body(r)
	if len(body) == 0 {
		body = []byte("{}")
	}
	hdr := map[string]string{"Idempotency-Key": key}
	if sim := r.Header.Get("X-Simulate-Payment"); sim != "" && s.cfg.EvalEnabled {
		if sim != "decline" && sim != "lost_webhook" {
			return apperr.BadRequest("X-Simulate-Payment must be decline or lost_webhook")
		}
		hdr["X-Simulate-Payment"] = sim
	}
	res, err := s.call(r.Context(), "checkout", "POST", "/internal/checkout", nil,
		httpx.CallOpts{UserID: u.ID, Timeout: 10 * time.Second, RawBody: body, Headers: hdr}) // checkout queues for up to 5 s
	if err != nil {
		return err
	}
	if res.Status == 429 {
		s.shed("checkout_busy")
		s.busy.Store(time.Now().Add(200 * time.Millisecond).UnixMilli())
	}
	return httpx.Forward(w, res, created)
}

func (s *Service) order(w http.ResponseWriter, r *http.Request) error {
	u, err := s.authenticate(r)
	if err != nil {
		return err
	}
	path := "/internal/orders/" + url.PathEscape(r.PathValue("id"))
	if r.URL.Query().Get("include") == "saga" {
		path += "?include=saga"
	}
	res, err := s.call(r.Context(), "checkout", "GET", path, nil, httpx.CallOpts{UserID: u.ID})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

// webhook forwards the provider's raw body + signature verbatim; checkout verifies it. Own connection lane.
func (s *Service) webhook(w http.ResponseWriter, r *http.Request) error {
	if err := s.rateLimit(r.Context(), "ip:"+s.clientIP(r)+":webhook", 2000, 4000, "webhook_ip"); err != nil {
		return err
	}
	sig := r.Header.Get("X-Signature")
	if sig == "" {
		return apperr.New(400, "invalid_signature", "missing X-Signature")
	}
	// Not tied to the provider's connection: if it hangs up, checkout still finishes what it started.
	res, err := s.call(context.WithoutCancel(r.Context()), "checkout", "POST", "/internal/payments/webhook", nil,
		httpx.CallOpts{RawBody: httpx.Body(r), Timeout: 10 * time.Second, Lane: "webhook", Headers: map[string]string{"X-Signature": sig}})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

// ------------------------------------------------------------ demo auth + eval hooks

func (s *Service) token(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.EvalEnabled && os.Getenv("DEMO_LOGIN") != "true" {
		return apperr.NotFound("not found")
	}
	var in struct {
		UserID string `json:"user_id"`
		Role   string `json:"role"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	if in.UserID == "" {
		in.UserID = "user_" + uuid.NewString()[:8]
	}
	role := "customer"
	if in.Role == "admin" {
		role = "admin"
	}
	tok, err := s.auth.IssueUser(in.UserID, role, 12*time.Hour)
	if err != nil {
		return err
	}
	return httpx.JSON(w, 200, map[string]string{"user_id": in.UserID, "token": tok})
}

func (s *Service) evalSetup(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.EvalEnabled {
		return apperr.NotFound("not found")
	}
	var in map[string]any
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	storeID, productID := asString(in["store_id"]), asString(in["product_id"])
	stock, ok := asWhole(in["stock"])
	if storeID == "" || productID == "" || !ok {
		return apperr.BadRequest("store_id, product_id and stock (a whole number >= 0) are required")
	}
	users, ok := evalUsers(in["users"])
	if !ok {
		return apperr.BadRequest("users must be a number of buyers or a list of user ids")
	}
	seed := map[string]any{"store_id": storeID, "product_id": productID, "stock": stock}
	for _, k := range []string{"price_paise", "name", "is_flash", "lat", "lng"} {
		if v, ok := in[k]; ok {
			seed[k] = v
		}
	}
	ctx := r.Context()
	res, err := s.client.Call(ctx, "inventory", "POST", "/internal/seed", seed, httpx.CallOpts{Timeout: 10 * time.Second})
	if err != nil {
		return apperr.Unavailable("inventory_unavailable", 1)
	}
	if res.Status != 200 {
		return apperr.New(res.Status, "seed_failed", string(res.Body))
	}
	// Fresh run: clear the sold-out hint and the SKU's waiting room.
	sku := storeID + ":" + productID
	s.rdb.Del(ctx, "soldout:"+sku, "wr:"+sku+":seq", "wr:"+sku+":served", "wr:"+sku+":ts")
	if _, named := in["users"].([]any); named { // the same people may return: their old queue tickets are void
		for chunk := range slices.Chunk(users, 1000) {
			keys := make([]string, len(chunk))
			for i, id := range chunk {
				keys[i] = "wr:" + sku + ":t:" + id
			}
			s.rdb.Del(ctx, keys...)
		}
	}
	if f, ok := in["is_flash"].(bool); ok && !f {
		s.rdb.SAdd(ctx, "flash:products:off", productID)
	} else {
		s.rdb.SRem(ctx, "flash:products:off", productID)
	}
	s.mu.Lock()
	delete(s.flashCache, productID)
	s.mu.Unlock()
	out := make([]map[string]string, len(users))
	for i, id := range users {
		tok, err := s.auth.IssueUser(id, "customer", 12*time.Hour)
		if err != nil {
			return err
		}
		out[i] = map[string]string{"id": id, "token": tok}
	}
	s.log.InfoContext(ctx, "eval setup complete", "event", "eval_setup", "store_id", storeID, "product_id", productID, "stock", stock, "users", len(users), "ship", true)
	return httpx.JSON(w, 200, map[string]any{"store_id": storeID, "product_id": productID, "stock": stock, "users": out})
}

const maxEvalUsers = 20000

// evalUsers reads "users" of the setup hook: how many buyers to create, or the ids to use
// (["a", "b"] or [{"id": "a"}]). Missing means none.
func evalUsers(v any) ([]string, bool) {
	if v == nil {
		return nil, true
	}
	if list, isList := v.([]any); isList {
		ids := make([]string, 0, len(list))
		for _, x := range list {
			if m, isObject := x.(map[string]any); isObject {
				x = m["id"]
			}
			id := asString(x)
			if id == "" || len(id) > 100 || len(ids) == maxEvalUsers {
				return nil, false
			}
			ids = append(ids, id)
		}
		return ids, true
	}
	n, ok := asWhole(v)
	if !ok {
		return nil, false
	}
	run, ids := uuid.NewString()[:8], make([]string, min(n, maxEvalUsers))
	for i := range ids {
		ids[i] = "u_" + run + "_" + strconv.Itoa(i+1)
	}
	return ids, true
}

func (s *Service) evalStats(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.EvalEnabled {
		return apperr.NotFound("not found")
	}
	q := r.URL.Query()
	if q.Get("store_id") == "" || q.Get("product_id") == "" {
		return apperr.BadRequest("store_id and product_id required")
	}
	res, err := s.client.Call(r.Context(), "inventory", "GET", "/internal/stock/"+url.PathEscape(q.Get("store_id"))+"/"+url.PathEscape(q.Get("product_id")), nil, httpx.CallOpts{})
	if err != nil {
		return apperr.Unavailable("inventory_unavailable", 1)
	}
	return httpx.Forward(w, res, nil)
}

// evalIncident injects a 45 s fault so the ops copilot has a real incident to explain. It affects every user, so
// besides EVAL_ENABLED it needs the DEMO_TOKEN, and it always ends by itself.
func (s *Service) evalIncident(w http.ResponseWriter, r *http.Request) error {
	if !s.cfg.EvalEnabled || s.cfg.DemoToken == "" {
		return apperr.NotFound("not found")
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Demo-Token")), []byte(s.cfg.DemoToken)) != 1 {
		return apperr.Forbidden("demo token required")
	}
	var in struct {
		Kind string `json:"kind"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	const seconds = 45
	switch in.Kind {
	case "inventory":
		res, err := s.call(r.Context(), "inventory", "POST", "/internal/admin/chaos", map[string]any{"latency_ms": 2500, "duration_sec": seconds}, httpx.CallOpts{})
		if err != nil {
			return err
		}
		if res.Status != 200 {
			return httpx.Forward(w, res, nil)
		}
	case "payment":
		b, _ := json.Marshal(map[string]any{"outage": true, "outageSec": seconds})
		req, err := http.NewRequestWithContext(r.Context(), "POST", s.cfg.URLs.Payment+"/v1/admin/config", bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+s.cfg.PaymentAPIKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if err != nil {
			return apperr.Unavailable("payment_unavailable", 1)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 200 {
			return apperr.Unavailable("payment_unavailable", 1)
		}
	default:
		return apperr.BadRequest("kind must be payment or inventory")
	}
	return httpx.JSON(w, 200, map[string]any{"kind": in.Kind, "duration_sec": seconds, "started_at": time.Now().UTC().Format(time.RFC3339)})
}

// ------------------------------------------------------------ ops copilot (proxied)

func (s *Service) dashboard(w http.ResponseWriter, r *http.Request) error {
	res, err := s.call(r.Context(), "ops-copilot", "GET", "/dashboard", nil, httpx.CallOpts{})
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(res.Status)
	_, err = w.Write(res.Body)
	return err
}

func (s *Service) opsTrace(w http.ResponseWriter, r *http.Request) error {
	if err := s.opsGuard(r); err != nil {
		return err
	}
	if err := s.rateLimit(r.Context(), "ip:"+s.clientIP(r)+":trace", 1, 10, "trace_ip"); err != nil { // scans 6 hours of logs
		return err
	}
	res, err := s.call(r.Context(), "ops-copilot", "GET", "/internal/trace/"+url.PathEscape(r.PathValue("id")), nil, httpx.CallOpts{})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

func (s *Service) opsGuard(r *http.Request) error {
	if t := s.cfg.OpsToken; t != "" && r.Header.Get("X-Ops-Token") != t && r.URL.Query().Get("token") != t {
		return apperr.Forbidden("ops token required")
	}
	return nil
}

func (s *Service) opsAsk(w http.ResponseWriter, r *http.Request) error {
	if err := s.opsGuard(r); err != nil {
		return err
	}
	// Each question scans the logs (and may call an AI model), so it has its own small per-IP allowance.
	if err := s.rateLimit(r.Context(), "ip:"+s.clientIP(r)+":ask", 0.5, 10, "ask_ip"); err != nil {
		return err
	}
	res, err := s.call(r.Context(), "ops-copilot", "POST", "/internal/ask", nil, httpx.CallOpts{RawBody: httpx.Body(r), Timeout: 60 * time.Second})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

func (s *Service) opsSummary(w http.ResponseWriter, r *http.Request) error {
	if err := s.opsGuard(r); err != nil {
		return err
	}
	path := "/internal/summary"
	if q := r.URL.RawQuery; q != "" {
		path += "?" + q
	}
	res, err := s.call(r.Context(), "ops-copilot", "GET", path, nil, httpx.CallOpts{})
	if err != nil {
		return err
	}
	return httpx.Forward(w, res, nil)
}

// ------------------------------------------------------------ docs

func (s *Service) openapi(w http.ResponseWriter, r *http.Request) error {
	for _, p := range []string{"contracts/openapi.yaml", "/app/contracts/openapi.yaml"} {
		if b, err := os.ReadFile(p); err == nil {
			w.Header().Set("Content-Type", "text/yaml")
			_, err = w.Write(b)
			return err
		}
	}
	return apperr.NotFound("spec not found")
}

func (s *Service) docs(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "text/html")
	_, err := w.Write([]byte(`<!doctype html><html><head><title>Blinkut API</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"></head><body><div id="ui"></div><script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script><script>SwaggerUIBundle({url:'/api/openapi.yaml',dom_id:'#ui'})</script></body></html>`))
	return err
}
