SET client_min_messages = warning;
-- Blinkut flash-sale schema. One Postgres, one schema per service (logical database-per-service):
-- a service only ever touches its own schema; cross-service data flows through APIs or events.
-- Idempotent: safe to run on every boot (guarded by an advisory lock in migrate.ts).

-------------------------------------------------------------------------------- inventory
CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE IF NOT EXISTS inventory.stores (
  id         text PRIMARY KEY,
  name       text NOT NULL,
  lat        double precision NOT NULL DEFAULT 0,
  lng        double precision NOT NULL DEFAULT 0
);

-- Source of truth. The CHECK constraints make oversell impossible at the storage layer:
-- even a buggy code path cannot commit available < 0 or sell more than total.
CREATE TABLE IF NOT EXISTS inventory.stock (
  store_id    text   NOT NULL,
  product_id  text   NOT NULL,
  total       int    NOT NULL,
  available   int    NOT NULL,
  reserved    int    NOT NULL DEFAULT 0,
  sold        int    NOT NULL DEFAULT 0,
  version     bigint NOT NULL DEFAULT 1,
  price_paise int    NOT NULL DEFAULT 0,
  is_flash    boolean NOT NULL DEFAULT true,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id),
  CONSTRAINT stock_available_nonneg CHECK (available >= 0),
  CONSTRAINT stock_reserved_nonneg  CHECK (reserved >= 0),
  CONSTRAINT stock_sold_nonneg      CHECK (sold >= 0),
  CONSTRAINT stock_conservation     CHECK (available + reserved + sold = total)
);
CREATE INDEX IF NOT EXISTS stock_product_idx ON inventory.stock (product_id) WHERE available > 0;

CREATE TABLE IF NOT EXISTS inventory.reservations (
  id              uuid PRIMARY KEY,
  store_id        text NOT NULL,
  product_id      text NOT NULL,
  user_id         text NOT NULL,
  qty             int  NOT NULL CHECK (qty > 0),
  status          text NOT NULL CHECK (status IN ('ACTIVE','HELD','CONFIRMED','RELEASED','EXPIRED')),
  order_id        uuid,
  idempotency_key text,
  expires_at      timestamptz NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS reservations_expiry_idx ON inventory.reservations (expires_at) WHERE status IN ('ACTIVE','HELD');
CREATE INDEX IF NOT EXISTS reservations_sku_idx ON inventory.reservations (store_id, product_id, status);

-------------------------------------------------------------------------------- checkout
CREATE SCHEMA IF NOT EXISTS checkout;

CREATE TABLE IF NOT EXISTS checkout.orders (
  id               uuid PRIMARY KEY,
  user_id          text NOT NULL,
  reservation_id   uuid NOT NULL UNIQUE,     -- one order per reservation, whatever the idempotency key
  store_id         text NOT NULL,
  product_id       text NOT NULL,
  qty              int  NOT NULL,
  amount_paise     int  NOT NULL,
  currency         text NOT NULL DEFAULT 'INR',
  status           text NOT NULL CHECK (status IN ('PENDING_PAYMENT','CONFIRMED','FAILED','EXPIRED','REFUNDED')),
  payment_id       text,
  failure_reason   text,
  payment_deadline timestamptz NOT NULL,
  version          int  NOT NULL DEFAULT 1,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_pending_idx ON checkout.orders (payment_deadline) WHERE status = 'PENDING_PAYMENT';
CREATE INDEX IF NOT EXISTS orders_user_idx ON checkout.orders (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS checkout.idempotency_keys (
  user_id      text NOT NULL,
  key          text NOT NULL,
  request_hash text NOT NULL,
  status_code  int,
  response     jsonb,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

CREATE TABLE IF NOT EXISTS checkout.webhook_events (
  event_id    text PRIMARY KEY,
  order_id    uuid,
  type        text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS checkout.saga_steps (
  id       bigserial PRIMARY KEY,
  order_id uuid NOT NULL,
  step     text NOT NULL,
  outcome  text NOT NULL,
  detail   jsonb,
  at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS saga_steps_order_idx ON checkout.saga_steps (order_id);

-------------------------------------------------------------------------------- catalog (read model)
CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE IF NOT EXISTS catalog.products (
  product_id  text PRIMARY KEY,
  name        text NOT NULL,
  category    text NOT NULL DEFAULT 'festival',
  price_paise int  NOT NULL DEFAULT 0,
  is_flash    boolean NOT NULL DEFAULT true
);

CREATE TABLE IF NOT EXISTS catalog.product_view (
  store_id    text NOT NULL,
  product_id  text NOT NULL,
  name        text NOT NULL,
  price_paise int  NOT NULL,
  is_flash    boolean NOT NULL,
  total       int  NOT NULL,
  available   int  NOT NULL,
  reserved    int  NOT NULL,
  sold        int  NOT NULL,
  version     bigint NOT NULL,   -- last applied inventory stock version: never moves backwards
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS catalog.sales_buckets (
  store_id   text NOT NULL,
  product_id text NOT NULL,
  minute     timestamptz NOT NULL,
  units      int NOT NULL,
  PRIMARY KEY (store_id, product_id, minute)
);

-------------------------------------------------------------------------------- notification
CREATE SCHEMA IF NOT EXISTS notification;

CREATE TABLE IF NOT EXISTS notification.notifications (
  id        bigserial PRIMARY KEY,
  event_id  uuid NOT NULL UNIQUE,
  user_id   text NOT NULL,
  order_id  uuid,
  channel   text NOT NULL,
  template  text NOT NULL,
  body      text NOT NULL,
  sent_at   timestamptz NOT NULL DEFAULT now()
);

-------------------------------------------------------------------------------- ops (copilot)
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.metric_points (
  ts      timestamptz NOT NULL,
  service text NOT NULL,
  metric  text NOT NULL,
  labels  text NOT NULL DEFAULT '',
  value   double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS metric_points_idx ON ops.metric_points (metric, ts);

-------------------------------------------------------------------------------- shared per-schema plumbing
DO $$
DECLARE s text;
BEGIN
  FOREACH s IN ARRAY ARRAY['inventory','checkout','catalog','notification'] LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.processed_events (consumer text NOT NULL, event_id uuid NOT NULL, processed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (consumer, event_id))', s);
  END LOOP;
  FOREACH s IN ARRAY ARRAY['inventory','checkout'] LOOP
    -- Transactional outbox. Published rows are kept: they are the replayable event log.
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.outbox (id bigserial PRIMARY KEY, event_id uuid NOT NULL UNIQUE, topic text NOT NULL, partition_key text NOT NULL, envelope jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz)', s);
    EXECUTE format('CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON %I.outbox (id) WHERE published_at IS NULL', s);
    EXECUTE format('CREATE INDEX IF NOT EXISTS outbox_pk_idx ON %I.outbox (partition_key, id)', s);
    EXECUTE format($f$CREATE OR REPLACE FUNCTION %I.notify_outbox() RETURNS trigger LANGUAGE plpgsql AS $b$ BEGIN PERFORM pg_notify(%L, ''); RETURN NULL; END $b$ $f$, s, s || '_outbox');
    EXECUTE format('DROP TRIGGER IF EXISTS outbox_notify ON %I.outbox', s);
    EXECUTE format('CREATE TRIGGER outbox_notify AFTER INSERT ON %I.outbox FOR EACH STATEMENT EXECUTE FUNCTION %I.notify_outbox()', s, s);
  END LOOP;
END $$;
