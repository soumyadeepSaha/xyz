package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/catalog/catalogdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

const (
	invalidationChannel = "catalog:invalidate"
	l2TTL               = 30 * time.Second
	staleMax            = 5 * time.Minute
)

func SoldOutKey(storeID, productID string) string { return "soldout:" + storeID + ":" + productID }
func cacheKey(storeID string) string              { return "catalog:v1:store:" + storeID }

type l1Entry struct {
	at   time.Time
	body []byte
}

type flight struct {
	done chan struct{}
	body []byte
	err  error
}

type Service struct {
	cfg    config.Config
	pool   *pgxpool.Pool
	q      *catalogdb.Queries
	rdb    *redis.Client
	server *httpx.Server
	client *httpx.Client
	log    *slog.Logger
	m      *metrics.Registry

	mu       sync.Mutex
	l1       map[string]l1Entry
	inflight map[string]*flight

	consumer *events.Consumer
	// NoConsumer disables the projector (e.g. API-only replicas).
	NoConsumer bool
}

func New(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, a *auth.Authority) *Service {
	log := logx.New("catalog")
	m := metrics.New("catalog")
	s := &Service{
		cfg: cfg, pool: pool, q: catalogdb.New(pool), rdb: rdb, log: log, m: m,
		server:   httpx.NewServer("catalog", log, m, a, true),
		client:   httpx.NewClient("catalog", a, map[string]string{"inventory": cfg.URLs.Inventory}, log),
		l1:       map[string]l1Entry{},
		inflight: map[string]*flight{},
	}
	s.server.LogSample = cfg.HTTPLogSample
	s.consumer = &events.Consumer{
		Group: Consumer, Topic: events.TopicInventory, LogSample: cfg.HTTPLogSample, Partitions: cfg.Partitions, LeaseTTL: cfg.LeaseTTL, MaxDeliveries: cfg.MaxDeliveries,
		Redis: rdb, Log: log, Metrics: m, Handler: s.handle,
	}
	s.server.Handle("GET /internal/stores/{storeId}/products", s.products)
	s.server.Handle("GET /internal/stores/{storeId}/restock-suggestions", s.restock)
	s.server.Handle("POST /internal/admin/rebuild", s.rebuild)
	s.server.Handle("POST /internal/admin/rewind", s.rewind)
	return s
}

func (s *Service) Run(ctx context.Context) error {
	sub := s.rdb.Subscribe(ctx, invalidationChannel)
	go func() {
		for msg := range sub.Channel() {
			s.mu.Lock()
			delete(s.l1, msg.Payload)
			s.mu.Unlock()
		}
	}()
	if !s.NoConsumer {
		go func() {
			if err := s.consumer.Run(ctx); err != nil && ctx.Err() == nil {
				s.log.Error("consumer stopped", "err", err.Error())
			}
		}()
	}
	go func() {
		<-ctx.Done()
		_ = sub.Close()
		sctx, c := context.WithTimeout(context.Background(), 10*time.Second)
		defer c()
		_ = s.server.Shutdown(sctx)
	}()
	return s.server.Listen(s.cfg.Ports.Catalog)
}

// ---------------------------------------------------------------- projection

func (s *Service) handle(ctx context.Context, e events.Envelope) error {
	var t *Touched
	err := store.Tx(ctx, s.pool, func(tx pgx.Tx) error {
		var e2 error
		t, e2 = Apply(ctx, tx, e)
		return e2
	})
	if err != nil {
		return err
	}
	s.m.Gauge("catalog_projection_lag_seconds", "Age of the last applied event").WithLabelValues().Set(time.Since(e.OccurredAt).Seconds())
	if t != nil {
		s.invalidate(ctx, *t)
	}
	return nil
}

// invalidate: cache invalidation is driven by the same events that change the read model.
func (s *Service) invalidate(ctx context.Context, t Touched) {
	pipe := s.rdb.Pipeline()
	pipe.Del(ctx, cacheKey(t.StoreID))
	if t.Available <= 0 {
		pipe.Set(ctx, SoldOutKey(t.StoreID, t.ProductID), "1", 2*time.Second)
	} else {
		pipe.Del(ctx, SoldOutKey(t.StoreID, t.ProductID))
	}
	pipe.Publish(ctx, invalidationChannel, t.StoreID)
	_, _ = pipe.Exec(ctx)
	s.mu.Lock()
	delete(s.l1, t.StoreID)
	s.mu.Unlock()
}

// ---------------------------------------------------------------- reads

type productOut struct {
	ProductID    string    `json:"product_id"`
	Name         string    `json:"name"`
	PricePaise   int32     `json:"price_paise"`
	IsFlash      bool      `json:"is_flash"`
	Available    int32     `json:"available"`
	InStock      bool      `json:"in_stock"`
	StockVersion int64     `json:"stock_version"`
	UpdatedAt    time.Time `json:"updated_at"`
}

func (s *Service) loadFromDB(ctx context.Context, storeID string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	rows, err := s.q.ListStoreProducts(ctx, catalogdb.ListStoreProductsParams{StoreID: storeID})
	if err != nil {
		return nil, err
	}
	out := make([]productOut, len(rows))
	for i, r := range rows {
		out[i] = productOut{r.ProductID, r.Name, r.PricePaise, r.IsFlash, r.Available, r.Available > 0, r.Version, r.UpdatedAt}
	}
	return json.Marshal(map[string]any{"store_id": storeID, "products": out, "as_of": time.Now().UTC()})
}

func (s *Service) cache(layer, result string) {
	s.m.Counter("catalog_cache_total", "Catalog cache lookups", "layer", "result").WithLabelValues(layer, result).Inc()
}

// get: L1 (250 ms, single-flight) -> L2 Redis -> read model; stale-if-error from L1 for up to 5 min.
func (s *Service) get(ctx context.Context, storeID string) ([]byte, string, error) {
	s.mu.Lock()
	hit, ok := s.l1[storeID]
	if ok && time.Since(hit.at) < s.cfg.CatalogL1TTL {
		s.mu.Unlock()
		s.cache("l1", "hit")
		return hit.body, "l1", nil
	}
	f, running := s.inflight[storeID]
	if !running {
		f = &flight{done: make(chan struct{})}
		s.inflight[storeID] = f
	}
	s.mu.Unlock()
	layer := "shared"
	if !running {
		layer = "db"
		if b, err := s.rdb.Get(ctx, cacheKey(storeID)).Bytes(); err == nil {
			s.cache("l2", "hit")
			f.body, layer = b, "l2"
		} else {
			if !errors.Is(err, redis.Nil) {
				s.cache("l2", "error")
			} else {
				s.cache("l2", "miss")
			}
			f.body, f.err = s.loadFromDB(ctx, storeID)
			if f.err == nil {
				s.rdb.Set(ctx, cacheKey(storeID), f.body, l2TTL)
			}
		}
		s.mu.Lock()
		if f.err == nil {
			s.l1[storeID] = l1Entry{time.Now(), f.body}
		}
		delete(s.inflight, storeID)
		s.mu.Unlock()
		close(f.done)
	} else {
		<-f.done
	}
	if f.err != nil {
		if ok && time.Since(hit.at) < staleMax {
			s.cache("stale", "hit")
			s.log.WarnContext(ctx, "serving stale catalog", "event", "catalog_stale_served", "store_id", storeID, "err", f.err.Error())
			return hit.body, "stale", nil
		}
		return nil, "", f.err
	}
	return f.body, layer, nil
}

func (s *Service) products(w http.ResponseWriter, r *http.Request) error {
	b, layer, err := s.get(r.Context(), r.PathValue("storeId"))
	if err != nil {
		return err
	}
	w.Header().Set("X-Cache", layer)
	w.Header().Set("Cache-Control", "public, max-age=1")
	w.Header().Set("Content-Type", "application/json")
	_, err = w.Write(b)
	return err
}

func clampInt(v string, def, lo, hi int) int {
	n, err := strconv.Atoi(v)
	if err != nil {
		n = def
	}
	return max(lo, min(hi, n))
}

func (s *Service) restock(w http.ResponseWriter, r *http.Request) error {
	storeID := r.PathValue("storeId")
	window := clampInt(r.URL.Query().Get("window_min"), 15, 1, 240)
	cover := clampInt(r.URL.Query().Get("cover_min"), 60, 5, 24*60)
	rows, err := s.q.RestockStats(r.Context(), catalogdb.RestockStatsParams{WindowMin: int32(window), StoreID: storeID})
	if err != nil {
		return err
	}
	type sugg struct {
		ProductID     string   `json:"product_id"`
		Name          string   `json:"name"`
		Available     int32    `json:"available"`
		VelocityPerMn float64  `json:"velocity_per_min"`
		MinToStockout *float64 `json:"minutes_to_stockout"`
		Restock       int      `json:"suggested_restock_qty"`
		Urgency       string   `json:"urgency"`
	}
	out := make([]sugg, 0, len(rows))
	for _, x := range rows {
		v := float64(x.SoldWindow) / float64(window)
		sg := sugg{ProductID: x.ProductID, Name: x.Name, Available: x.Available, VelocityPerMn: math.Round(v*100) / 100, Urgency: "none"}
		sg.Restock = max(0, int(math.Ceil(v*float64(cover)-float64(x.Available))))
		if v > 0 {
			m := math.Round(float64(x.Available)/v*10) / 10
			sg.MinToStockout = &m
			switch {
			case m < 10:
				sg.Urgency = "critical"
			case m < 30:
				sg.Urgency = "high"
			case m < float64(cover):
				sg.Urgency = "medium"
			default:
				sg.Urgency = "low"
			}
		}
		out = append(out, sg)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := math.Inf(1), math.Inf(1)
		if out[i].MinToStockout != nil {
			a = *out[i].MinToStockout
		}
		if out[j].MinToStockout != nil {
			b = *out[j].MinToStockout
		}
		return a < b
	})
	return httpx.JSON(w, 200, map[string]any{"store_id": storeID, "window_min": window, "cover_min": cover, "suggestions": out})
}

// rebuild replays the inventory event log into a fresh read model in ONE transaction:
// readers keep seeing the old model (MVCC) until the rebuilt one commits atomically.
func (s *Service) rebuild(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	applied := 0
	stores := map[string]bool{}
	err := store.Tx(r.Context(), s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		if err := q.ResetProductView(r.Context()); err != nil {
			return err
		}
		if err := q.ResetSalesBuckets(r.Context()); err != nil {
			return err
		}
		if err := q.ResetProcessed(r.Context(), catalogdb.ResetProcessedParams{Consumer: Consumer}); err != nil {
			return err
		}
		var after int64
		for {
			res, err := s.client.Call(r.Context(), "inventory", "GET", fmt.Sprintf("/internal/events?after_id=%d&limit=2000", after), nil, httpx.CallOpts{Timeout: 15 * time.Second})
			if err != nil {
				return err
			}
			if res.Status != 200 {
				return fmt.Errorf("event log read failed: %d", res.Status)
			}
			var page struct {
				Events []events.Envelope `json:"events"`
				Next   int64             `json:"next_after_id"`
			}
			if err := res.Decode(&page); err != nil {
				return err
			}
			for _, e := range page.Events {
				t, err := Apply(r.Context(), tx, e)
				if err != nil {
					return err
				}
				if t != nil {
					stores[t.StoreID] = true
				}
				applied++
			}
			if len(page.Events) < 2000 {
				return nil
			}
			after = page.Next
		}
	})
	if err != nil {
		return err
	}
	for st := range stores {
		s.rdb.Del(r.Context(), cacheKey(st))
	}
	s.mu.Lock()
	s.l1 = map[string]l1Entry{}
	s.mu.Unlock()
	s.log.InfoContext(r.Context(), "catalog read model rebuilt from event log", "event", "read_model_rebuilt", "applied", applied, "ms", time.Since(start).Milliseconds())
	return httpx.JSON(w, 200, map[string]any{"applied": applied, "stores": len(stores), "ms": time.Since(start).Milliseconds()})
}

// rewind replays from the broker: every partition of this consumer group back to offset 0.
func (s *Service) rewind(w http.ResponseWriter, r *http.Request) error {
	for _, st := range events.AllStreams(events.TopicInventory, s.cfg.Partitions) {
		s.rdb.XGroupSetID(r.Context(), st, Consumer, "0")
	}
	return httpx.JSON(w, 200, map[string]any{"rewound": true})
}
