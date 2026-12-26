package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
)

// Tool is shared by the optional AI model (tool use) and the MCP server.
type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"input_schema"`
}

type ToolCall struct {
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

func obj(props map[string]any, required ...string) map[string]any {
	m := map[string]any{"type": "object", "properties": props}
	if len(required) > 0 {
		m["required"] = required
	}
	return m
}

var str = map[string]any{"type": "string"}

var Tools = []Tool{
	{"diagnose_incident", "Root-cause an incident from logs + metrics. Pass the natural-language question, e.g. \"why did checkout errors spike at 20:03?\"", obj(map[string]any{"question": str}, "question")},
	{"metric_series", "Time series (10s buckets) of a derived metric: req_rate, err5xx_rate, err4xx_rate, shed429_rate, p95_ms, p50_ms, route_error_rate, up, outbox_backlog, gateway_shed_total, checkout_orders_total, saga_compensations_total, inventory_reservations_total, payment_webhooks_total, events_consumed_total.", obj(map[string]any{"metric": str, "service": str, "from": str, "to": str}, "metric", "from", "to")},
	{"error_signatures", "Warn/error log lines in a window grouped into signatures with counts, first/last seen, per-minute counts and sample correlation ids.", obj(map[string]any{"from": str, "to": str, "service": str}, "from", "to")},
	{"trace", "All log lines across services for one correlation id, in time order (gateway -> checkout -> payment webhook -> inventory -> notification).", obj(map[string]any{"correlation_id": str}, "correlation_id")},
	{"pipeline_status", "Consumer group pending/lag per topic and DLQ depth.", obj(map[string]any{})},
}

type Toolbox struct {
	Q          *opsdb.Queries
	Redis      *redis.Client
	Partitions int
	TZ         string
}

func (t *Toolbox) Run(ctx context.Context, name string, input json.RawMessage) (any, error) {
	var in struct {
		Question      string `json:"question"`
		Metric        string `json:"metric"`
		Service       string `json:"service"`
		From          string `json:"from"`
		To            string `json:"to"`
		CorrelationID string `json:"correlation_id"`
	}
	if len(input) > 0 {
		if err := json.Unmarshal(input, &in); err != nil {
			return nil, err
		}
	}
	window := func() (Window, error) {
		from, err := time.Parse(time.RFC3339, in.From)
		if err != nil {
			return Window{}, fmt.Errorf("from: %w", err)
		}
		to, err := time.Parse(time.RFC3339, in.To)
		if err != nil {
			return Window{}, fmt.Errorf("to: %w", err)
		}
		return Window{from, to}, nil
	}
	switch name {
	case "diagnose_incident":
		d, err := Diagnose(ctx, t.Q, t.Redis, t.Partitions, t.TZ, in.Question, time.Now())
		if err != nil {
			return nil, err
		}
		return map[string]any{"answer": d.Answer, "findings": d.Findings, "top_error_signatures": d.Signatures, "metric_anomalies": d.Anomalies, "changes": d.Changes, "sample_traces": d.SampleTraces, "window": d.Window}, nil
	case "metric_series":
		w, err := window()
		if err != nil {
			return nil, err
		}
		return MetricSeries(ctx, t.Q, w, in.Metric, in.Service, 10)
	case "error_signatures":
		w, err := window()
		if err != nil {
			return nil, err
		}
		lines, err := LogsInWindow(ctx, t.Redis, w, 50_000)
		if err != nil {
			return nil, err
		}
		var out []Signature
		for _, s := range Signatures(lines) {
			if in.Service == "" || s.Service == in.Service {
				out = append(out, s)
			}
		}
		if len(out) > 15 {
			out = out[:15]
		}
		return out, nil
	case "trace":
		lines, err := Trace(ctx, t.Redis, in.CorrelationID)
		if len(lines) > 80 {
			lines = lines[:80]
		}
		return lines, err
	case "pipeline_status":
		return PipelineStatus(ctx, t.Redis, t.Partitions), nil
	}
	return nil, fmt.Errorf("unknown tool %q", name)
}
