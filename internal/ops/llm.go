package ops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// LLM refines the rules-based diagnosis with Claude (Messages API + tool use). Optional: without a key the
// rules engine answers on its own; any LLM failure falls back to it.
type LLM struct {
	APIKey, Model, TZ string
	HC                *http.Client
	Tools             *Toolbox
}

const systemPrompt = `You are the on-call AI ops copilot for Blinkut's flash-sale platform (services: gateway, inventory, checkout, catalog, payment-mock provider, notification; Redis Streams event bus with transactional outboxes; Postgres).
Answer the engineer's question about an incident using ONLY the telemetry provided and tools. Be concrete: name the root cause, the first-error time, the peak, the blast radius (routes/orders) and evidence with numbers. Distinguish protective 429 shedding and 409 sold-out (expected) from genuine failures (5xx, timeouts). Give 2-4 actionable next steps. Raw log times are UTC; write every time in the answer in %s. Under 250 words, markdown.`

type content struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   string          `json:"content,omitempty"`
}

type message struct {
	Role    string    `json:"role"`
	Content []content `json:"content"`
}

func (l *LLM) Answer(ctx context.Context, question string, rules *Diagnosis) (string, []ToolCall, error) {
	if l.APIKey == "" {
		return "", nil, nil
	}
	pre, _ := json.Marshal(map[string]any{"headline": rules.Headline, "findings": rules.Findings, "top_error_signatures": rules.Signatures,
		"metric_anomalies": rules.Anomalies, "changes": rules.Changes, "pipeline": rules.Pipeline, "sample_traces": rules.SampleTraces})
	if len(pre) > 30000 {
		pre = pre[:30000]
	}
	win, _ := json.Marshal(rules.Window)
	msgs := []message{{Role: "user", Content: []content{{Type: "text", Text: fmt.Sprintf("Question: %s\n\nIncident window: %s\n\nAutomated pre-analysis (rules engine):\n%s", question, win, pre)}}}}
	tools := make([]Tool, 0, len(Tools))
	for _, t := range Tools {
		if t.Name != "diagnose_incident" {
			tools = append(tools, t)
		}
	}
	var calls []ToolCall
	for turn := 0; turn < 6; turn++ {
		body, _ := json.Marshal(map[string]any{"model": l.Model, "max_tokens": 1200, "system": fmt.Sprintf(systemPrompt, l.TZ), "tools": tools, "messages": msgs})
		cctx, cancel := context.WithTimeout(ctx, 45*time.Second)
		req, _ := http.NewRequestWithContext(cctx, "POST", "https://api.anthropic.com/v1/messages", bytes.NewReader(body))
		req.Header.Set("content-type", "application/json")
		req.Header.Set("x-api-key", l.APIKey)
		req.Header.Set("anthropic-version", "2023-06-01")
		resp, err := l.HC.Do(req)
		if err != nil {
			cancel()
			return "", calls, err
		}
		rb, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		if resp.StatusCode != 200 {
			return "", calls, fmt.Errorf("anthropic %d: %.200s", resp.StatusCode, rb)
		}
		var out struct {
			Content    []content `json:"content"`
			StopReason string    `json:"stop_reason"`
		}
		if err := json.Unmarshal(rb, &out); err != nil {
			return "", calls, err
		}
		msgs = append(msgs, message{Role: "assistant", Content: out.Content})
		var uses []content
		var text []string
		for _, c := range out.Content {
			switch c.Type {
			case "tool_use":
				uses = append(uses, c)
			case "text":
				text = append(text, c.Text)
			}
		}
		if out.StopReason != "tool_use" || len(uses) == 0 {
			return strings.Join(text, "\n"), calls, nil
		}
		var results []content
		for _, u := range uses {
			calls = append(calls, ToolCall{Name: u.Name, Input: u.Input})
			res, err := l.Tools.Run(ctx, u.Name, u.Input)
			var payload []byte
			if err != nil {
				payload, _ = json.Marshal(map[string]string{"error": err.Error()})
			} else {
				payload, _ = json.Marshal(res)
			}
			if len(payload) > 20000 {
				payload = payload[:20000]
			}
			results = append(results, content{Type: "tool_result", ToolUseID: u.ID, Content: string(payload)})
		}
		msgs = append(msgs, message{Role: "user", Content: results})
	}
	return "", calls, nil
}
