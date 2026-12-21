-- +goose Up
-- Catalog: the CQRS read model, rebuilt from inventory events.
CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE catalog.products (
  product_id  text PRIMARY KEY,
  name        text    NOT NULL,
  category    text    NOT NULL DEFAULT 'festival',
  price_paise integer NOT NULL DEFAULT 0,
  is_flash    boolean NOT NULL DEFAULT true
);

CREATE TABLE catalog.product_view (
  store_id    text    NOT NULL,
  product_id  text    NOT NULL,
  name        text    NOT NULL,
  price_paise integer NOT NULL,
  is_flash    boolean NOT NULL,
  total       integer NOT NULL,
  available   integer NOT NULL,
  reserved    integer NOT NULL,
  sold        integer NOT NULL,
  version     bigint  NOT NULL, -- last applied inventory stock version: never moves backwards
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE catalog.sales_buckets (
  store_id   text NOT NULL,
  product_id text NOT NULL,
  minute     timestamptz NOT NULL,
  units      integer NOT NULL,
  PRIMARY KEY (store_id, product_id, minute)
);

CREATE TABLE catalog.processed_events (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- +goose Down
DROP SCHEMA catalog CASCADE;
