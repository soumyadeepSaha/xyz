-- name: ReserveStock :one
-- THE hot path: conditional decrement + reservation + outbox event in ONE statement (one round-trip,
-- row lock held only for the statement). Zero rows => insufficient stock (or unknown SKU).
WITH s AS (
  UPDATE inventory.stock
     SET available = available - @qty::int, reserved = reserved + @qty::int, version = version + 1, updated_at = now()
   WHERE store_id = @store_id::text AND product_id = @product_id::text AND available >= @qty::int
   RETURNING store_id, product_id, total, available, reserved, sold, version, price_paise, round
), r AS (
  INSERT INTO inventory.reservations (id, store_id, product_id, user_id, qty, status, expires_at, idempotency_key, round)
  SELECT @reservation_id::uuid, s.store_id, s.product_id, @user_id::text, @qty::int, 'ACTIVE',
         now() + (interval '1 millisecond' * @ttl_ms::bigint), sqlc.narg(idempotency_key)::text, s.round
    FROM s
  RETURNING id, expires_at
), o AS (
  INSERT INTO inventory.outbox (event_id, topic, partition_key, envelope)
  SELECT @event_id::uuid, 'inventory', s.store_id || ':' || s.product_id,
         @envelope::jsonb || jsonb_build_object('sequence', s.version,
           'payload', @payload::jsonb || jsonb_build_object('total', s.total, 'available', s.available, 'reserved', s.reserved,
                                                            'sold', s.sold, 'version', s.version, 'expires_at', r.expires_at))
    FROM s, r
  RETURNING id
)
SELECT s.total, s.available, s.reserved, s.sold, s.version, s.price_paise, r.id AS reservation_id, r.expires_at
  FROM s, r, o;

-- name: GetStock :one
SELECT * FROM inventory.stock WHERE store_id = @store_id AND product_id = @product_id;

-- name: GetReservation :one
SELECT * FROM inventory.reservations WHERE id = @id;

-- name: GetReservationByIdempotencyKey :one
SELECT * FROM inventory.reservations WHERE user_id = @user_id AND idempotency_key = @idempotency_key;

-- name: HoldReservation :one
-- ACTIVE -> HELD for the payment window; extends expiry so the sweeper cannot pull stock mid-payment.
UPDATE inventory.reservations r
   SET status = 'HELD', order_id = @order_id::uuid,
       expires_at = GREATEST(r.expires_at, now() + (interval '1 millisecond' * @hold_ms::bigint)), updated_at = now()
 WHERE r.id = @id::uuid
   AND (sqlc.narg(user_id)::text IS NULL OR r.user_id = sqlc.narg(user_id)::text)
   AND ((r.status = 'ACTIVE' AND r.expires_at > now()) OR (r.status = 'HELD' AND r.order_id = @order_id::uuid))
RETURNING r.id, r.store_id, r.product_id, r.user_id, r.qty, r.status, r.order_id, r.expires_at;

-- name: TransitionReservation :one
-- ACTIVE|HELD -> CONFIRMED (reserved->sold) or RELEASED|EXPIRED (reserved->available), with its outbox event,
-- in ONE statement so the hot stock row is locked only for the statement.
WITH r AS (
  UPDATE inventory.reservations
     SET status = @to_status::text,
         order_id = CASE WHEN @to_status::text = 'CONFIRMED' THEN COALESCE(order_id, sqlc.narg(order_id)::uuid) ELSE order_id END,
         updated_at = now()
   WHERE id = @id::uuid AND status IN ('ACTIVE','HELD')
     AND (sqlc.narg(order_id)::uuid IS NULL OR order_id IS NULL OR order_id = sqlc.narg(order_id)::uuid)
   RETURNING id, store_id, product_id, qty, user_id, order_id
), s AS (
  UPDATE inventory.stock st
     SET available = st.available + CASE WHEN @to_status::text = 'CONFIRMED' THEN 0 ELSE r.qty END,
         reserved  = st.reserved - r.qty,
         sold      = st.sold + CASE WHEN @to_status::text = 'CONFIRMED' THEN r.qty ELSE 0 END,
         version   = st.version + 1, updated_at = now()
    FROM r
   WHERE st.store_id = r.store_id AND st.product_id = r.product_id
  RETURNING st.store_id, st.product_id, st.total, st.available, st.reserved, st.sold, st.version, st.price_paise
), o AS (
  INSERT INTO inventory.outbox (event_id, topic, partition_key, envelope)
  SELECT @event_id::uuid, 'inventory', s.store_id || ':' || s.product_id,
         @envelope::jsonb || jsonb_build_object(
           'aggregate_id', s.store_id || ':' || s.product_id, 'partition_key', s.store_id || ':' || s.product_id, 'sequence', s.version,
           'payload', jsonb_build_object('store_id', s.store_id, 'product_id', s.product_id, 'total', s.total, 'available', s.available,
             'reserved', s.reserved, 'sold', s.sold, 'version', s.version, 'reservation_id', r.id, 'order_id', r.order_id,
             'qty', r.qty, 'user_id', r.user_id, 'reason', sqlc.narg(reason)::text))
    FROM s, r
  RETURNING id
)
SELECT r.id, r.store_id, r.product_id, r.qty, r.user_id, r.order_id, s.price_paise, s.available
  FROM r, s, o;

-- name: LockExpiredReservations :many
SELECT id FROM inventory.reservations
 WHERE status IN ('ACTIVE','HELD') AND expires_at < now()
 ORDER BY expires_at
 LIMIT @lim::int
 FOR UPDATE SKIP LOCKED;

-- name: UpsertStore :exec
INSERT INTO inventory.stores (id, name, lat, lng) VALUES (@id, @store_name, @lat, @lng)
ON CONFLICT (id) DO UPDATE SET lat = EXCLUDED.lat, lng = EXCLUDED.lng;

-- name: ReleaseOpenReservationsForSku :exec
UPDATE inventory.reservations SET status = 'RELEASED', updated_at = now()
 WHERE store_id = @store_id AND product_id = @product_id AND status IN ('ACTIVE','HELD');

-- name: SeedStock :one
INSERT INTO inventory.stock (store_id, product_id, total, available, reserved, sold, version, price_paise, is_flash)
VALUES (@store_id, @product_id, @stock::int, @stock::int, 0, 0, 1, @price_paise, @is_flash)
ON CONFLICT (store_id, product_id) DO UPDATE
   SET total = EXCLUDED.total, available = EXCLUDED.total, reserved = 0, sold = 0, version = inventory.stock.version + 1,
       round = inventory.stock.round + 1,
       price_paise = EXCLUDED.price_paise, is_flash = EXCLUDED.is_flash, updated_at = now()
RETURNING *;

-- name: ReleaseEarlierRounds :exec
-- Reservations that slipped in between releasing the open ones and locking the stock row for the new round.
UPDATE inventory.reservations SET status = 'RELEASED', updated_at = now()
 WHERE store_id = @store_id AND product_id = @product_id AND status IN ('ACTIVE','HELD') AND round < @round::int;

-- name: InsertOutbox :exec
INSERT INTO inventory.outbox (event_id, topic, partition_key, envelope) VALUES (@event_id, @topic, @partition_key, @envelope);

-- name: AuditStock :one
SELECT s.total, s.available, s.reserved, s.sold, s.version,
       COALESCE(SUM(r.qty) FILTER (WHERE r.status IN ('ACTIVE','HELD')), 0)::int AS open_qty,
       COALESCE(SUM(r.qty) FILTER (WHERE r.status = 'CONFIRMED'), 0)::int        AS confirmed_qty,
       (COUNT(r.id) FILTER (WHERE r.status = 'CONFIRMED'))::int                  AS confirmed_reservations
  FROM inventory.stock s
  LEFT JOIN inventory.reservations r ON r.store_id = s.store_id AND r.product_id = s.product_id AND r.round = s.round
 WHERE s.store_id = @store_id AND s.product_id = @product_id
 GROUP BY s.store_id, s.product_id;

-- name: NearestStoresWithStock :many
SELECT s.store_id, s.available,
       (6371 * 2 * asin(sqrt(power(sin(radians(st.lat - @lat::float8) / 2), 2)
         + cos(radians(@lat::float8)) * cos(radians(st.lat)) * power(sin(radians(st.lng - @lng::float8) / 2), 2))))::float8 AS distance_km
  FROM inventory.stock s
  JOIN inventory.stores st ON st.id = s.store_id
 WHERE s.product_id = @product_id AND s.available >= @qty::int
 ORDER BY distance_km
 LIMIT @lim::int;

-- name: EventsAfter :many
SELECT id, envelope FROM inventory.outbox WHERE id > @after_id ORDER BY id LIMIT @lim::int;

-- name: CountOutboxForKey :one
SELECT count(*)::int FROM inventory.outbox WHERE partition_key = @partition_key;
