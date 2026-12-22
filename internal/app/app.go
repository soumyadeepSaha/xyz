// Package app wires services together: one binary, SERVICE selects which ones run in this process.
package app

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/catalog"
	"github.com/soumyadeepSaha/xyz/internal/checkout"
	"github.com/soumyadeepSaha/xyz/internal/gateway"
	"github.com/soumyadeepSaha/xyz/internal/inventory"
	"github.com/soumyadeepSaha/xyz/internal/notification"
	"github.com/soumyadeepSaha/xyz/internal/ops"
	"github.com/soumyadeepSaha/xyz/internal/payment"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

var All = []string{"payment-mock", "inventory", "catalog", "checkout", "notification", "ops-copilot", "gateway"}

type runner interface{ Run(context.Context) error }

// Deps are the shared connections of one process.
type Deps struct {
	Cfg   config.Config
	Redis *redis.Client
	Auth  *auth.Authority
	pools map[string]*pgxpool.Pool
	mu    sync.Mutex
}

func NewDeps(ctx context.Context, cfg config.Config) (*Deps, error) {
	rdb, err := store.OpenRedis(cfg.RedisURL, cfg.RedisPool)
	if err != nil {
		return nil, err
	}
	return &Deps{Cfg: cfg, Redis: rdb, Auth: auth.New(cfg.JWTSecret, cfg.InternalJWTSecret), pools: map[string]*pgxpool.Pool{}}, nil
}

// Pool returns a per-service pool (application_name = service; sizes are independent bulkheads).
func (d *Deps) Pool(ctx context.Context, name string, size int32) (*pgxpool.Pool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if p, ok := d.pools[name]; ok {
		return p, nil
	}
	p, err := store.OpenPool(ctx, d.Cfg.DatabaseURL, name, size)
	if err != nil {
		return nil, fmt.Errorf("%s pool: %w", name, err)
	}
	d.pools[name] = p
	return p, nil
}

func (d *Deps) Close() {
	for _, p := range d.pools {
		p.Close()
	}
	_ = d.Redis.Close()
}

// Build constructs the named services.
func Build(ctx context.Context, d *Deps, names []string) ([]runner, error) {
	var out []runner
	for _, n := range names {
		switch n {
		case "payment-mock":
			out = append(out, payment.New(d.Cfg, d.Redis, d.Auth))
		case "inventory":
			p, err := d.Pool(ctx, "inventory", d.Cfg.InventoryDBPool)
			if err != nil {
				return nil, err
			}
			out = append(out, inventory.New(d.Cfg, p, d.Redis, d.Auth))
		case "catalog":
			p, err := d.Pool(ctx, "catalog", d.Cfg.CatalogDBPool)
			if err != nil {
				return nil, err
			}
			out = append(out, catalog.New(d.Cfg, p, d.Redis, d.Auth))
		case "checkout":
			p, err := d.Pool(ctx, "checkout", d.Cfg.CheckoutDBPool)
			if err != nil {
				return nil, err
			}
			sp, err := d.Pool(ctx, "checkout-settlement", d.Cfg.CheckoutSettleDBPool)
			if err != nil {
				return nil, err
			}
			out = append(out, checkout.New(d.Cfg, p, sp, d.Redis, d.Auth))
		case "notification":
			p, err := d.Pool(ctx, "notification", d.Cfg.NotificationDBPool)
			if err != nil {
				return nil, err
			}
			out = append(out, notification.New(d.Cfg, p, d.Redis, d.Auth))
		case "ops-copilot":
			p, err := d.Pool(ctx, "ops", d.Cfg.OpsDBPool)
			if err != nil {
				return nil, err
			}
			out = append(out, ops.New(d.Cfg, p, d.Redis, d.Auth))
		case "gateway":
			out = append(out, gateway.New(d.Cfg, d.Redis, d.Auth))
		default:
			return nil, fmt.Errorf("unknown service %q", n)
		}
	}
	return out, nil
}

// Names parses SERVICE ("all" or a comma list) into the boot order.
func Names(service string) []string {
	if service == "" || service == "all" {
		return All
	}
	want := map[string]bool{}
	for _, s := range strings.Split(service, ",") {
		want[strings.TrimSpace(s)] = true
	}
	var out []string
	for _, n := range All {
		if want[n] {
			out = append(out, n)
		}
	}
	return out
}

// prepareDB applies migrations on a short-lived pool and reports the server's max_connections.
func prepareDB(ctx context.Context, url string) (int32, error) {
	p, err := store.OpenPool(ctx, url, "migrate", 2)
	if err != nil {
		return 0, err
	}
	defer p.Close()
	if err := store.Migrate(ctx, p); err != nil {
		return 0, err
	}
	var v string
	if err := p.QueryRow(ctx, "SHOW max_connections").Scan(&v); err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(v, 10, 32)
	return int32(n), err
}

// FitPools shrinks the pools of the services running in this process, in proportion, so together they never
// ask for more than budget connections. Without it SERVICE=all wants 145 connections, more than a small hosted
// Postgres allows (typically 100), and a spike fails with "too many clients". It then sizes the bulkheads to the
// pools, so that new work never takes every connection: holding, confirming and releasing stock always find one.
// It returns the new total.
func FitPools(cfg config.Config, names []string, budget int32) (config.Config, int32) {
	var pools []*int32
	for _, n := range names {
		switch n {
		case "inventory":
			pools = append(pools, &cfg.InventoryDBPool)
		case "catalog":
			pools = append(pools, &cfg.CatalogDBPool)
		case "checkout":
			pools = append(pools, &cfg.CheckoutDBPool, &cfg.CheckoutSettleDBPool)
		case "notification":
			pools = append(pools, &cfg.NotificationDBPool)
		case "ops-copilot":
			pools = append(pools, &cfg.OpsDBPool)
		}
	}
	sum := func() (t int32) {
		for _, p := range pools {
			t += *p
		}
		return t
	}
	if want := sum(); budget > 0 && want > budget {
		for _, p := range pools {
			*p = max(2, *p*budget/want)
		}
	}
	cfg.ReserveConcurrency = min(cfg.ReserveConcurrency, max(1, int(cfg.InventoryDBPool)*3/5))
	cfg.PerSKUConcurrency = min(cfg.PerSKUConcurrency, max(1, cfg.ReserveConcurrency*2/3))
	cfg.CheckoutConcurrency = min(cfg.CheckoutConcurrency, max(1, int(cfg.CheckoutDBPool)/2))
	cfg.CheckoutQueue = min(cfg.CheckoutQueue, 25*cfg.CheckoutConcurrency) // a longer line would only time out
	return cfg, sum()
}

// Serve migrates, builds and runs services until ctx is cancelled.
func Serve(ctx context.Context, cfg config.Config, service string) error {
	log := logx.New("main")
	d, err := NewDeps(ctx, cfg)
	if err != nil {
		return err
	}
	defer d.Close()
	if cfg.ShipLogs {
		logx.EnableShipping(d.Redis, cfg.LogSampleRate, cfg.OpsLogMaxLen)
	}
	names := Names(service)
	serverMax, err := prepareDB(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	budget := cfg.DBMaxConns
	if budget <= 0 {
		budget = serverMax * 7 / 10
	}
	var total int32
	d.Cfg, total = FitPools(cfg, names, budget)
	log.Info("database connection budget", "event", "db_pools_sized", "server_max", serverMax, "budget", budget, "pools_total", total)
	svcs, err := Build(ctx, d, names)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, len(svcs))
	for _, s := range svcs {
		go func(s runner) { errc <- s.Run(ctx) }(s)
	}
	log.Info("blinkut services started", "services", names, "eval_enabled", cfg.EvalEnabled)
	var first error
	for range svcs {
		if err := <-errc; err != nil && first == nil && !errors.Is(err, context.Canceled) {
			first = err
			log.Error("service exited; shutting down", "err", err.Error())
			cancel()
		}
	}
	logx.Flush()
	return first
}
