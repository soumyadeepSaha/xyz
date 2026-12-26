package ops

import (
	"context"
	_ "embed"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
)

//go:embed dashboard.html
var dashboardHTML []byte

type Service struct {
	cfg     config.Config
	q       *opsdb.Queries
	rdb     *redis.Client
	server  *httpx.Server
	scraper *Scraper
	tools   *Toolbox
	ai      *AI
	log     *slog.Logger
}

func New(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, a *auth.Authority) *Service {
	log := logx.New("ops-copilot")
	m := metrics.New("ops-copilot")
	q := opsdb.New(pool)
	tools := &Toolbox{Q: q, Redis: rdb, Partitions: cfg.Partitions, TZ: cfg.OpsTimezone}
	s := &Service{
		cfg: cfg, q: q, rdb: rdb, log: log, tools: tools,
		server: httpx.NewServer("ops-copilot", log, m, a, true),
		scraper: &Scraper{Q: q, Redis: rdb, HC: &http.Client{Timeout: 2 * time.Second}, Services: map[string]string{
			"gateway": "http://127.0.0.1:" + strconv.Itoa(cfg.Ports.Gateway), "inventory": cfg.URLs.Inventory, "checkout": cfg.URLs.Checkout,
			"catalog": cfg.URLs.Catalog, "payment-mock": cfg.URLs.Payment, "notification": cfg.URLs.Notification,
		}},
		ai: &AI{Model: cfg.AIModel, TZ: cfg.OpsTimezone, Tools: tools, Redis: rdb, DailyLimit: cfg.AIDailyLimit},
	}
	var err error
	if s.ai.Provider, err = NewProvider(cfg.AIFormat, cfg.AIBaseURL, cfg.AIKey, cfg.AIModel); err != nil {
		log.Warn("AI settings ignored, answering by rules", "event", "ai_settings_invalid", "err", err.Error())
	}
	if gw := lookupEnv("GATEWAY_URL"); gw != "" {
		s.scraper.Services["gateway"] = gw
	}
	h := s.server.Handle
	h("POST /internal/ask", s.ask)
	h("GET /internal/summary", s.summary)
	h("GET /internal/trace/{id}", s.trace)
	// Same public paths as the gateway, so the dashboard works on either port.
	h("POST /api/ops/ask", s.guarded(s.ask), httpx.Public())
	h("GET /api/ops/summary", s.guarded(s.summary), httpx.Public())
	h("GET /api/ops/trace/{id}", s.guarded(s.trace), httpx.Public())
	h("POST /ask", s.guarded(s.ask), httpx.Public())
	h("GET /summary", s.guarded(s.summary), httpx.Public())
	h("GET /trace/{id}", s.guarded(s.trace), httpx.Public())
	h("GET /dashboard", func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, err := w.Write(dashboardHTML)
		return err
	}, httpx.Public())
	return s
}

func (s *Service) Run(ctx context.Context) error {
	go func() {
		t := time.NewTicker(s.cfg.ScrapeInterval)
		defer t.Stop()
		n := 0
		for {
			if _, err := s.scraper.ScrapeOnce(ctx); err != nil && ctx.Err() == nil {
				s.log.Warn("metrics scrape failed", "event", "scrape_failed", "err", err.Error())
			}
			if n++; n%720 == 0 {
				_ = s.q.PruneMetrics(ctx)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.server.Shutdown(c)
	}()
	return s.server.Listen(s.cfg.Ports.Ops)
}

func (s *Service) guarded(h httpx.Handler) httpx.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		if t := s.cfg.OpsToken; t != "" && r.Header.Get("X-Ops-Token") != t && r.URL.Query().Get("token") != t {
			return apperr.Forbidden("ops token required")
		}
		return h(w, r)
	}
}

// Ask answers an incident question: the rules engine always, then an AI model if one is set up.
func (s *Service) Ask(ctx context.Context, question string) (*Diagnosis, error) {
	if question == "" || len(question) > 500 {
		return nil, apperr.BadRequest("question (<=500 chars) required")
	}
	d, err := Diagnose(ctx, s.q, s.rdb, s.cfg.Partitions, s.cfg.OpsTimezone, question, time.Now())
	if err != nil {
		return nil, err
	}
	answer, calls, err := s.ai.Answer(ctx, question, d)
	if err != nil {
		s.log.WarnContext(ctx, "AI model unavailable, answering by rules", "event", "ai_fallback", "err", err.Error())
	} else if answer != "" {
		d.RulesAnswer, d.Answer, d.Mode, d.Model, d.ToolCalls = d.Answer, answer, "ai", s.ai.Model, calls
	}
	return d, nil
}

func (s *Service) ask(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Question string `json:"question"`
	}
	if err := httpx.Decode(r, &in); err != nil {
		return err
	}
	d, err := s.Ask(r.Context(), in.Question)
	if err != nil {
		return err
	}
	return httpx.JSON(w, 200, d)
}

func (s *Service) summary(w http.ResponseWriter, r *http.Request) error {
	mins, _ := strconv.Atoi(r.URL.Query().Get("minutes"))
	if mins <= 0 || mins > 24*60 {
		mins = 15
	}
	win := Window{time.Now().Add(-time.Duration(mins) * time.Minute), time.Now()}
	bucket := int32(10)
	if mins > 30 {
		bucket = 60
	}
	out := map[string]any{"window": win}
	for _, m := range []string{"req_rate", "err5xx_rate", "shed429_rate", "p95_ms"} {
		rows, err := MetricSeries(r.Context(), s.q, win, m, "", bucket)
		if err != nil {
			return err
		}
		out[m] = seriesJSON(rows)
	}
	orders, err := MetricSeries(r.Context(), s.q, win, "checkout_orders_total", "", bucket)
	if err != nil {
		return err
	}
	out["orders"] = seriesJSON(orders)
	out["pipeline"] = PipelineStatus(r.Context(), s.rdb, s.cfg.Partitions)
	return httpx.JSON(w, 200, out)
}

func seriesJSON(rows []opsdb.MetricSeriesRow) []map[string]any {
	out := make([]map[string]any, len(rows))
	for i, x := range rows {
		out[i] = map[string]any{"t": x.T, "service": x.Service, "labels": x.Labels, "v": x.V}
	}
	return out
}

func (s *Service) trace(w http.ResponseWriter, r *http.Request) error {
	lines, err := Trace(r.Context(), s.rdb, r.PathValue("id"))
	if err != nil {
		return err
	}
	return httpx.JSON(w, 200, map[string]any{"correlation_id": r.PathValue("id"), "lines": lines})
}
