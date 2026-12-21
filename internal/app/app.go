// Package app wires services together: one binary, SERVICE selects which ones run in this process.
package app

import (
	"context"
	"errors"
	"fmt"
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
	rdb, err := store.OpenRedis(cfg.RedisURL)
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
			p, err := d.Pool(ctx, "catalog", 20)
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
			p, err := d.Pool(ctx, "notification", 10)
			if err != nil {
				return nil, err
			}
			out = append(out, notification.New(d.Cfg, p, d.Redis, d.Auth))
		case "ops-copilot":
			p, err := d.Pool(ctx, "ops", 5)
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

// Serve migrates, builds and runs services until ctx is cancelled.
func Serve(ctx context.Context, cfg config.Config, service string) error {
	log := logx.New("main")
	d, err := NewDeps(ctx, cfg)
	if err != nil {
		return err
	}
	defer d.Close()
	if cfg.ShipLogs {
		logx.EnableShipping(d.Redis, cfg.LogSampleRate)
	}
	mp, err := d.Pool(ctx, "migrate", 2)
	if err != nil {
		return err
	}
	if err := store.Migrate(ctx, mp); err != nil {
		return err
	}
	names := Names(service)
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
