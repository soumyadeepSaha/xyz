-- name: MarkProcessed :execrows
INSERT INTO catalog.processed_events (consumer, event_id) VALUES (@consumer, @event_id) ON CONFLICT DO NOTHING;

-- name: UpsertProduct :exec
INSERT INTO catalog.products (product_id, name, price_paise, is_flash) VALUES (@product_id, @product_name, @price_paise, @is_flash)
ON CONFLICT (product_id) DO UPDATE SET name = EXCLUDED.name, price_paise = EXCLUDED.price_paise, is_flash = EXCLUDED.is_flash;

-- name: UpsertProductView :execrows
-- Version-guarded: an older or duplicated event can never move the read model backwards.
INSERT INTO catalog.product_view AS v (store_id, product_id, name, price_paise, is_flash, total, available, reserved, sold, version, updated_at)
SELECT @store_id::text, @product_id::text, COALESCE(pr.name, @product_id::text), COALESCE(pr.price_paise, 0), COALESCE(pr.is_flash, true),
       @total::int, @available::int, @reserved::int, @sold::int, @version::bigint, now()
  FROM (SELECT 1) AS one
  LEFT JOIN catalog.products pr ON pr.product_id = @product_id::text
ON CONFLICT (store_id, product_id) DO UPDATE
   SET total = EXCLUDED.total, available = EXCLUDED.available, reserved = EXCLUDED.reserved, sold = EXCLUDED.sold,
       version = EXCLUDED.version, updated_at = now(), name = EXCLUDED.name, price_paise = EXCLUDED.price_paise, is_flash = EXCLUDED.is_flash
 WHERE v.version < EXCLUDED.version;

-- name: AddSales :exec
INSERT INTO catalog.sales_buckets (store_id, product_id, minute, units)
VALUES (@store_id, @product_id, date_trunc('minute', @at::timestamptz), @units)
ON CONFLICT (store_id, product_id, minute) DO UPDATE SET units = catalog.sales_buckets.units + EXCLUDED.units;

-- name: ListStoreProducts :many
SELECT product_id, name, price_paise, is_flash, total, available, reserved, sold, version, updated_at
  FROM catalog.product_view WHERE store_id = @store_id ORDER BY product_id;

-- name: RestockStats :many
SELECT v.product_id, v.name, v.available, v.total, v.sold,
       COALESCE(SUM(b.units) FILTER (WHERE b.minute >= now() - (interval '1 minute' * @window_min::int)), 0)::int AS sold_window
  FROM catalog.product_view v
  LEFT JOIN catalog.sales_buckets b ON b.store_id = v.store_id AND b.product_id = v.product_id
 WHERE v.store_id = @store_id
 GROUP BY v.product_id, v.name, v.available, v.total, v.sold;

-- name: ResetProductView :exec
DELETE FROM catalog.product_view;

-- name: ResetSalesBuckets :exec
DELETE FROM catalog.sales_buckets;

-- name: ResetProcessed :exec
DELETE FROM catalog.processed_events WHERE consumer = @consumer;

-- name: GetProductView :one
SELECT * FROM catalog.product_view WHERE store_id = @store_id AND product_id = @product_id;

-- name: SumSales :one
SELECT COALESCE(SUM(units), 0)::int FROM catalog.sales_buckets WHERE store_id = @store_id;
