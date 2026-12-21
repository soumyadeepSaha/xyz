-- +goose Up
-- Inventory: the source of truth for stock per (store, product).
CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE inventory.stores (
  id   text PRIMARY KEY,
  name text NOT NULL,
  lat  double precision NOT NULL DEFAULT 0,
  lng  double precision NOT NULL DEFAULT 0
);

-- The CHECK constraints make oversell impossible at the storage layer:
-- even a buggy code path cannot commit available < 0 or sell more than total.
CREATE TABLE inventory.stock (
  store_id    text    NOT NULL,
  product_id  text    NOT NULL,
  total       integer NOT NULL,
  available   integer NOT NULL,
  reserved    integer NOT NULL DEFAULT 0,
  sold        integer NOT NULL DEFAULT 0,
  version     bigint  NOT NULL DEFAULT 1,
  price_paise integer NOT NULL DEFAULT 0,
  is_flash    boolean NOT NULL DEFAULT true,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id),
  CONSTRAINT stock_available_nonneg CHECK (available >= 0),
  CONSTRAINT stock_reserved_nonneg  CHECK (reserved >= 0),
  CONSTRAINT stock_sold_nonneg      CHECK (sold >= 0),
  CONSTRAINT stock_conservation     CHECK (available + reserved + sold = total)
);
CREATE INDEX stock_product_idx ON inventory.stock (product_id) WHERE available > 0;

CREATE TABLE inventory.reservations (
  id              uuid PRIMARY KEY,
  store_id        text    NOT NULL,
  product_id      text    NOT NULL,
  user_id         text    NOT NULL,
  qty             integer NOT NULL CHECK (qty > 0),
  status          text    NOT NULL CHECK (status IN ('ACTIVE','HELD','CONFIRMED','RELEASED','EXPIRED')),
  order_id        uuid,
  idempotency_key text,
  expires_at      timestamptz NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX reservations_expiry_idx ON inventory.reservations (expires_at) WHERE status IN ('ACTIVE','HELD');
CREATE INDEX reservations_sku_idx ON inventory.reservations (store_id, product_id, status);

-- Transactional outbox. Published rows are kept: they are the replayable event log.
CREATE TABLE inventory.outbox (
  id            bigserial PRIMARY KEY,
  event_id      uuid  NOT NULL UNIQUE,
  topic         text  NOT NULL,
  partition_key text  NOT NULL,
  envelope      jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
CREATE INDEX inventory_outbox_unpublished_idx ON inventory.outbox (id) WHERE published_at IS NULL;
CREATE INDEX inventory_outbox_pk_idx ON inventory.outbox (partition_key, id);

-- +goose Down
DROP SCHEMA inventory CASCADE;
