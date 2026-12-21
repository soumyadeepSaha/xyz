// Package events implements the event backbone: envelope, transactional-outbox relay, and the
// partitioned, ordered, at-least-once Redis Streams consumer with leases, crash recovery and a DLQ.
package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// Envelope is the documented wire format of every event (contracts/events/envelope.schema.json).
type Envelope struct {
	EventID       uuid.UUID       `json:"event_id"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Producer      string          `json:"producer"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	PartitionKey  string          `json:"partition_key"`
	Sequence      int64           `json:"sequence"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	Payload       json.RawMessage `json:"payload"`
}

type Topic string

const (
	TopicInventory Topic = "inventory"
	TopicOrders    Topic = "orders"
)

// New builds an envelope stamped with a fresh id, time and the caller's correlation id.
func New(ctx context.Context, typ, producer, aggType, aggID, partitionKey string, seq int64, payload any) (Envelope, error) {
	p, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		EventID: uuid.New(), Type: typ, SchemaVersion: 1, OccurredAt: time.Now().UTC(), Producer: producer,
		AggregateType: aggType, AggregateID: aggID, PartitionKey: partitionKey, Sequence: seq,
		CorrelationID: reqctx.CorrelationID(ctx), Payload: p,
	}, nil
}

// HeaderJSON is the envelope without payload/sequence: SQL fills those from the row it just wrote
// (used by the single-statement hot paths so the event carries the exact post-image).
func (e Envelope) HeaderJSON() (json.RawMessage, error) {
	m := map[string]any{
		"event_id": e.EventID, "type": e.Type, "schema_version": e.SchemaVersion, "occurred_at": e.OccurredAt,
		"producer": e.Producer, "aggregate_type": e.AggregateType, "aggregate_id": e.AggregateID,
		"partition_key": e.PartitionKey,
	}
	if e.CorrelationID != "" {
		m["correlation_id"] = e.CorrelationID
	}
	return json.Marshal(m)
}

// PartitionOf is FNV-1a(key) mod n: stable, so a product always maps to the same partition.
func PartitionOf(key string, n int) int {
	h := uint32(0x811c9dc5)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 0x01000193
	}
	return int(h % uint32(n))
}

func StreamName(t Topic, p int) string { return fmt.Sprintf("stream:%s:p%d", t, p) }

func AllStreams(t Topic, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = StreamName(t, i)
	}
	return out
}

func DLQName(group string) string { return "dlq:" + group }
