package catalog_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/soumyadeepSaha/xyz/internal/catalog"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

func ev(storeID string, version int64, available int32, typ string) events.Envelope {
	p, _ := json.Marshal(map[string]any{"store_id": storeID, "product_id": "p", "total": 10, "available": available, "reserved": 10 - available, "sold": 0, "version": version, "qty": 1, "name": "P", "price_paise": 10})
	return events.Envelope{EventID: uuid.New(), Type: typ, SchemaVersion: 1, OccurredAt: time.Now(), Producer: "inventory", AggregateType: "stock",
		AggregateID: storeID + ":p", PartitionKey: storeID + ":p", Sequence: version, Payload: p}
}

// Duplicates and out-of-order delivery never move the read model backwards; sales aren't double counted.
func TestProjectorIdempotentAndOrderSafe(t *testing.T) {
	pool := testutil.Pool(t, 5)
	ctx := context.Background()
	st := "s-" + uuid.NewString()[:6]
	e1, e2, e3, e4 := ev(st, 1, 10, "inventory.stock.seeded"), ev(st, 2, 9, "inventory.stock.reserved"), ev(st, 3, 8, "inventory.stock.reserved"), ev(st, 4, 7, "inventory.stock.reserved")
	for _, e := range []events.Envelope{e1, e3, e2, e2, e4, e3, e1} {
		if err := store.Tx(ctx, pool, func(tx pgx.Tx) error { _, err := catalog.Apply(ctx, tx, e); return err }); err != nil {
			t.Fatal(err)
		}
	}
	var avail int32
	var ver int64
	if err := pool.QueryRow(ctx, "SELECT available, version FROM catalog.product_view WHERE store_id = $1", st).Scan(&avail, &ver); err != nil {
		t.Fatal(err)
	}
	if avail != 7 || ver != 4 {
		t.Fatalf("available=%d version=%d, want 7/4", avail, ver)
	}

	sold := ev(st, 5, 6, "inventory.stock.sold")
	for i := 0; i < 3; i++ {
		if err := store.Tx(ctx, pool, func(tx pgx.Tx) error { _, err := catalog.Apply(ctx, tx, sold); return err }); err != nil {
			t.Fatal(err)
		}
	}
	var units int
	_ = pool.QueryRow(ctx, "SELECT COALESCE(sum(units),0)::int FROM catalog.sales_buckets WHERE store_id = $1", st).Scan(&units)
	if units != 1 {
		t.Fatalf("sales units %d, want 1", units)
	}
}
