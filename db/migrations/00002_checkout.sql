-- +goose Up
-- Checkout: orders, idempotency, webhook dedupe and the saga audit trail.
CREATE SCHEMA IF NOT EXISTS checkout;

CREATE TABLE checkout.orders (
  id               uuid PRIMARY KEY,
  user_id          text    NOT NULL,
  reservation_id   uuid    NOT NULL UNIQUE, -- one order per reservation, whatever the idempotency key
  store_id         text    NOT NULL,
  product_id       text    NOT NULL,
  qty              integer NOT NULL,
  amount_paise     integer NOT NULL,
  currency         text    NOT NULL DEFAULT 'INR',
  status           text    NOT NULL CHECK (status IN ('PENDING_PAYMENT','CONFIRMED','FAILED','EXPIRED','REFUNDED')),
  payment_id       text,
  failure_reason   text,
  payment_deadline timestamptz NOT NULL,
  version          integer NOT NULL DEFAULT 1,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX orders_pending_idx ON checkout.orders (payment_deadline) WHERE status = 'PENDING_PAYMENT';
CREATE INDEX orders_unpaid_idx ON checkout.orders (created_at) WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL;
CREATE INDEX orders_payment_idx ON checkout.orders (payment_id);

CREATE TABLE checkout.idempotency_keys (
  user_id      text NOT NULL,
  key          text NOT NULL,
  request_hash text NOT NULL,
  status_code  integer,
  response     jsonb,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

CREATE TABLE checkout.webhook_events (
  event_id    text PRIMARY KEY,
  order_id    uuid,
  type        text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE checkout.saga_steps (
  id       bigserial PRIMARY KEY,
  order_id uuid NOT NULL,
  step     text NOT NULL,
  outcome  text NOT NULL,
  detail   jsonb,
  at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX saga_steps_order_idx ON checkout.saga_steps (order_id);

CREATE TABLE checkout.outbox (
  id            bigserial PRIMARY KEY,
  event_id      uuid  NOT NULL UNIQUE,
  topic         text  NOT NULL,
  partition_key text  NOT NULL,
  envelope      jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
CREATE INDEX checkout_outbox_unpublished_idx ON checkout.outbox (id) WHERE published_at IS NULL;

-- +goose Down
DROP SCHEMA checkout CASCADE;
