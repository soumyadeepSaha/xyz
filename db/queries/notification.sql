-- name: MarkProcessed :execrows
INSERT INTO notification.processed_events (consumer, event_id) VALUES (@consumer, @event_id) ON CONFLICT DO NOTHING;

-- name: InsertNotification :exec
INSERT INTO notification.notifications (event_id, user_id, order_id, channel, template, body)
VALUES (@event_id, @user_id, sqlc.narg(order_id), @channel, @template, @body)
ON CONFLICT (event_id) DO NOTHING;
