-- name: ClaimIdempotencyKey :execrows
INSERT INTO checkout.idempotency_keys (user_id, key, request_hash) VALUES (@user_id, @idem_key, @request_hash)
ON CONFLICT DO NOTHING;

-- name: GetIdempotencyKey :one
SELECT request_hash, status_code, response FROM checkout.idempotency_keys WHERE user_id = @user_id AND key = @idem_key;

-- name: CompleteIdempotencyKey :exec
UPDATE checkout.idempotency_keys SET status_code = @status_code, response = @response WHERE user_id = @user_id AND key = @idem_key;

-- name: ReleaseIdempotencyKey :exec
DELETE FROM checkout.idempotency_keys WHERE user_id = @user_id AND key = @idem_key AND status_code IS NULL;

-- name: GetOrder :one
SELECT * FROM checkout.orders WHERE id = @id;

-- name: GetOrderByReservation :one
SELECT * FROM checkout.orders WHERE reservation_id = @reservation_id;

-- name: LockOrder :one
SELECT * FROM checkout.orders WHERE id = @id FOR UPDATE;

-- name: LockOrderByPayment :one
SELECT * FROM checkout.orders WHERE payment_id = @payment_id FOR UPDATE;

-- name: InsertOrder :one
INSERT INTO checkout.orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, status, payment_deadline)
VALUES (@id, @user_id, @reservation_id, @store_id, @product_id, @qty, @amount_paise, 'PENDING_PAYMENT',
        now() + (interval '1 millisecond' * @timeout_ms::bigint))
ON CONFLICT (reservation_id) DO NOTHING
RETURNING *;

-- name: SetOrderPayment :one
UPDATE checkout.orders SET payment_id = @payment_id, updated_at = now()
 WHERE id = @id AND payment_id IS NULL
RETURNING *;

-- name: TransitionOrder :one
UPDATE checkout.orders
   SET status = @status, failure_reason = sqlc.narg(failure_reason), payment_id = COALESCE(sqlc.narg(payment_id), payment_id),
       version = version + 1, updated_at = now()
 WHERE id = @id
RETURNING *;

-- name: InsertSagaStep :exec
INSERT INTO checkout.saga_steps (order_id, step, outcome, detail) VALUES (@order_id, @step, @outcome, @detail);

-- name: ListSagaSteps :many
SELECT step, outcome, detail, at FROM checkout.saga_steps WHERE order_id = @order_id ORDER BY id;

-- name: InsertWebhookEvent :execrows
INSERT INTO checkout.webhook_events (event_id, order_id, type) VALUES (@event_id, sqlc.narg(order_id), @type)
ON CONFLICT DO NOTHING;

-- name: ListUnpaidOrders :many
SELECT * FROM checkout.orders
 WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL
   AND created_at < now() - interval '3 seconds' AND payment_deadline > now()
 ORDER BY created_at
 LIMIT @lim::int;

-- name: ListUnconfirmedPayments :many
-- Payments started a while ago with no webhook yet: ask the provider instead of waiting for the deadline.
SELECT * FROM checkout.orders
 WHERE status = 'PENDING_PAYMENT' AND payment_id IS NOT NULL
   AND created_at < now() - (interval '1 millisecond' * @older_ms::bigint) AND payment_deadline > now()
 ORDER BY payment_deadline
 LIMIT @lim::int;

-- name: LockNextTimedOutOrder :one
-- The (deadline, id) cursor lets a pass step over an order it could not resolve instead of blocking on it.
SELECT * FROM checkout.orders
 WHERE status = 'PENDING_PAYMENT' AND payment_deadline < now()
   AND (payment_deadline, id) > (@after_deadline::timestamptz, @after_id::uuid)
 ORDER BY payment_deadline, id
 LIMIT 1
 FOR UPDATE SKIP LOCKED;

-- name: InsertOutbox :exec
INSERT INTO checkout.outbox (event_id, topic, partition_key, envelope) VALUES (@event_id, @topic, @partition_key, @envelope);
