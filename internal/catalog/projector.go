// Package catalog is the CQRS read side: it projects inventory events into catalog.product_view and serves
// store catalogs through L1 (in-process) and L2 (Redis) caches invalidated by those same events.
package catalog

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/soumyadeepSaha/xyz/internal/catalog/catalogdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
)

const Consumer = "catalog"

type stockPayload struct {
	StoreID    string `json:"store_id"`
	ProductID  string `json:"product_id"`
	Total      int32  `json:"total"`
	Available  int32  `json:"available"`
	Reserved   int32  `json:"reserved"`
	Sold       int32  `json:"sold"`
	Version    int64  `json:"version"`
	Qty        int32  `json:"qty"`
	Name       string `json:"name"`
	PricePaise int32  `json:"price_paise"`
	IsFlash    *bool  `json:"is_flash"`
}

type Touched struct {
	StoreID, ProductID string
	Available          int32
}

// Apply projects one inventory event inside tx. Safe under duplicates and reordering:
//   - processed_events dedupes by event_id (needed for non-idempotent effects like sales buckets);
//   - the view upsert is guarded by version < new_version, so older events never overwrite newer images.
//
// Returns nil when the event was a duplicate or not a stock event.
func Apply(ctx context.Context, tx pgx.Tx, e events.Envelope) (*Touched, error) {
	if !strings.HasPrefix(e.Type, "inventory.stock.") {
		return nil, nil
	}
	q := catalogdb.New(tx)
	n, err := q.MarkProcessed(ctx, catalogdb.MarkProcessedParams{Consumer: Consumer, EventID: e.EventID})
	if err != nil || n == 0 {
		return nil, err
	}
	var p stockPayload
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return nil, err
	}
	if e.Type == "inventory.stock.seeded" {
		flash := true
		if p.IsFlash != nil {
			flash = *p.IsFlash
		}
		name := p.Name
		if name == "" {
			name = p.ProductID
		}
		if err := q.UpsertProduct(ctx, catalogdb.UpsertProductParams{ProductID: p.ProductID, ProductName: name, PricePaise: p.PricePaise, IsFlash: flash}); err != nil {
			return nil, err
		}
	}
	if _, err := q.UpsertProductView(ctx, catalogdb.UpsertProductViewParams{
		StoreID: p.StoreID, ProductID: p.ProductID, Total: p.Total, Available: p.Available, Reserved: p.Reserved, Sold: p.Sold, Version: p.Version,
	}); err != nil {
		return nil, err
	}
	if e.Type == "inventory.stock.sold" {
		units := p.Qty
		if units == 0 {
			units = 1
		}
		if err := q.AddSales(ctx, catalogdb.AddSalesParams{StoreID: p.StoreID, ProductID: p.ProductID, At: e.OccurredAt, Units: units}); err != nil {
			return nil, err
		}
	}
	return &Touched{StoreID: p.StoreID, ProductID: p.ProductID, Available: p.Available}, nil
}
