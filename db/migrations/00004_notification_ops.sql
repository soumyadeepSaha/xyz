-- +goose Up
CREATE SCHEMA IF NOT EXISTS notification;

CREATE TABLE notification.notifications (
  id       bigserial PRIMARY KEY,
  event_id uuid NOT NULL UNIQUE,
  user_id  text NOT NULL,
  order_id uuid,
  channel  text NOT NULL,
  template text NOT NULL,
  body     text NOT NULL,
  sent_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE notification.processed_events (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Ops copilot: derived metric series (rates, p95) scraped from every service.
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE ops.metric_points (
  ts      timestamptz NOT NULL,
  service text NOT NULL,
  metric  text NOT NULL,
  labels  text NOT NULL DEFAULT '',
  value   double precision NOT NULL
);
CREATE INDEX metric_points_idx ON ops.metric_points (metric, ts);

-- +goose Down
DROP SCHEMA ops CASCADE;
DROP SCHEMA notification CASCADE;
