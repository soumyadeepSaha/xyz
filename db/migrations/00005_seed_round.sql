-- +goose Up
-- Seeding a product again starts a new round of its sale. A reservation belongs to the round it took stock from, so
-- the audit never mistakes sales from before a re-seed for oversold units.
ALTER TABLE inventory.stock        ADD COLUMN round integer NOT NULL DEFAULT 1;
ALTER TABLE inventory.reservations ADD COLUMN round integer NOT NULL DEFAULT 1;

-- +goose Down
ALTER TABLE inventory.reservations DROP COLUMN round;
ALTER TABLE inventory.stock        DROP COLUMN round;
