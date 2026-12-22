package app

import (
	"testing"

	"github.com/soumyadeepSaha/xyz/internal/platform/config"
)

func pools() config.Config {
	return config.Config{InventoryDBPool: 40, CatalogDBPool: 20, CheckoutDBPool: 40, CheckoutSettleDBPool: 30, NotificationDBPool: 10, OpsDBPool: 5, PerSKUConcurrency: 24}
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
	if int32(cfg.PerSKUConcurrency) >= cfg.InventoryDBPool {
		t.Fatalf("one SKU could take the whole inventory pool: bulkhead %d, pool %d", cfg.PerSKUConcurrency, cfg.InventoryDBPool)
	}
}

func TestFitPoolsLeavesRoomyDatabaseAlone(t *testing.T) {
	cfg, total := FitPools(pools(), All, 280)
	if total != 145 || cfg.InventoryDBPool != 40 || cfg.PerSKUConcurrency != 24 {
		t.Fatalf("unexpected resize: total %d %+v", total, cfg)
	}
	// One service per process only counts its own pools.
	if _, total := FitPools(pools(), []string{"catalog"}, 70); total != 20 {
		t.Fatalf("catalog alone: total %d", total)
	}
}
