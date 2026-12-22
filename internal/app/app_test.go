package app

import (
	"testing"

	"github.com/soumyadeepSaha/xyz/internal/platform/config"
)

func pools() config.Config {
	return config.Config{InventoryDBPool: 40, CatalogDBPool: 20, CheckoutDBPool: 40, CheckoutSettleDBPool: 30, NotificationDBPool: 10, OpsDBPool: 5,
		PerSKUConcurrency: 16, ReserveConcurrency: 24, CheckoutConcurrency: 16, CheckoutQueue: 400}
}

func TestFitPoolsStaysInsideSmallDatabase(t *testing.T) {
	cfg, total := FitPools(pools(), All, 70)
	if total > 70 {
		t.Fatalf("pools total %d, budget 70", total)
	}
	for _, p := range []int32{cfg.InventoryDBPool, cfg.CatalogDBPool, cfg.CheckoutDBPool, cfg.CheckoutSettleDBPool, cfg.NotificationDBPool, cfg.OpsDBPool} {
		if p < 2 {
			t.Fatalf("a pool shrank below 2: %+v", cfg)
		}
	}
	if cfg.PerSKUConcurrency >= cfg.ReserveConcurrency || int32(cfg.ReserveConcurrency) >= cfg.InventoryDBPool {
		t.Fatalf("new reserves could take the whole inventory pool: one product %d, all products %d, pool %d", cfg.PerSKUConcurrency, cfg.ReserveConcurrency, cfg.InventoryDBPool)
	}
	if int32(cfg.CheckoutConcurrency) >= cfg.CheckoutDBPool {
		t.Fatalf("new checkouts could take the whole pool: %d of %d", cfg.CheckoutConcurrency, cfg.CheckoutDBPool)
	}
	if cfg.CheckoutQueue >= 400 {
		t.Fatalf("a smaller server needs a shorter checkout line, got %d", cfg.CheckoutQueue)
	}
}

func TestFitPoolsLeavesRoomyDatabaseAlone(t *testing.T) {
	cfg, total := FitPools(pools(), All, 280)
	if total != 145 || cfg.InventoryDBPool != 40 || cfg.PerSKUConcurrency != 16 || cfg.ReserveConcurrency != 24 || cfg.CheckoutConcurrency != 16 {
		t.Fatalf("unexpected resize: total %d %+v", total, cfg)
	}
	// One service per process only counts its own pools.
	if _, total := FitPools(pools(), []string{"catalog"}, 70); total != 20 {
		t.Fatalf("catalog alone: total %d", total)
	}
}
