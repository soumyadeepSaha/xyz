package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Provider is any chat model that can call tools. The rest of the copilot knows nothing about who makes the model:
// adding one means writing this method (see provider_openai.go and provider_anthropic.go).
type Provider interface {
	Chat(ctx context.Context, system string, turns []Turn, tools []Tool) (Reply, error)
}

// Turn is one step of the conversation: the opening text, the model's reply, or the results of the tools it called.
type Turn struct {
	Text    string
	Reply   *Reply
	Results []ToolResult
}

type Reply struct {
	Text  string
	Calls []AICall
	Raw   json.RawMessage // the reply in the provider's own format, sent back unchanged on the next turn
}

type AICall struct {
	ID, Name string
	Input    json.RawMessage
}

type ToolResult struct{ ID, Content string }

// AI is the optional second half of the copilot: the rules engine always answers first, then a model may use the same
// tools to look further and word the answer. Without a provider, or when it fails, the rules answer stands.
type AI struct {
	Provider   Provider
	Model, TZ  string
	Tools      *Toolbox
	Redis      *redis.Client
	DailyLimit int64 // questions a day that may reach the model; 0 = no limit
}

// NewProvider picks the adapter for an API format. "openai" is the chat completions format, which most providers and
// local model servers accept.
func NewProvider(format, baseURL, key, model string) (Provider, error) {
	if baseURL == "" && model == "" {
		return nil, nil // rules only
	}
	if baseURL == "" || model == "" {
		return nil, fmt.Errorf("AI_BASE_URL and AI_MODEL are both needed")
	}
	ep := endpoint{base: strings.TrimRight(baseURL, "/"), key: key, model: model}
	switch strings.ToLower(format) {
	case "", "openai":
		return openAIFormat{ep}, nil
	case "anthropic":
		return anthropicFormat{ep}, nil
	}
	return nil, fmt.Errorf("AI_API_FORMAT must be openai or anthropic, not %q", format)
}

const systemPrompt = `You are the on-call AI ops copilot for Blinkut's flash-sale platform (services: gateway, inventory, checkout, catalog, payment-mock provider, notification; Redis Streams event bus with transactional outboxes; Postgres).
Answer the engineer's question about an incident using ONLY the telemetry provided and tools. Be concrete: name the root cause, the first-error time, the peak, the blast radius (routes/orders) and evidence with numbers. Distinguish protective 429 shedding and 409 sold-out (expected) from genuine failures (5xx, timeouts). Give 2-4 actionable next steps. Raw log times are UTC; write every time in the answer in %s. Under 250 words. Format with **bold**, ` + "`code`" + ` and "- " bullets only.`

const maxTurns = 6

// Answer returns "" when no model is set up, the day's allowance is used, or the model never came to an answer.
func (a *AI) Answer(ctx context.Context, question string, rules *Diagnosis) (string, []ToolCall, error) {
	if a.Provider == nil {
		return "", nil, nil
	}
	if ok, err := a.allowed(ctx); err != nil || !ok {
		return "", nil, err
	}
	pre, _ := json.Marshal(map[string]any{"headline": rules.Headline, "findings": rules.Findings, "top_error_signatures": rules.Signatures,
		"metric_anomalies": rules.Anomalies, "changes": rules.Changes, "pipeline": rules.Pipeline, "sample_traces": rules.SampleTraces})
	win, _ := json.Marshal(rules.Window)
	turns := []Turn{{Text: fmt.Sprintf("Question: %s\n\nIncident window: %s\n\nAutomated pre-analysis (rules engine):\n%s", question, win, cut(pre, 30_000))}}
	tools := make([]Tool, 0, len(Tools))
	for _, t := range Tools {
		if t.Name != "diagnose_incident" { // its result is the pre-analysis above
			tools = append(tools, t)
		}
	}
	var calls []ToolCall
	for range maxTurns {
		r, err := a.chat(ctx, turns, tools)
		if err != nil {
			return "", calls, err
		}
		if len(r.Calls) == 0 {
			return strings.TrimSpace(r.Text), calls, nil
		}
		results := make([]ToolResult, 0, len(r.Calls))
		for _, c := range r.Calls {
			calls = append(calls, ToolCall{Name: c.Name, Input: c.Input})
			var out any
			if out, err = a.Tools.Run(ctx, c.Name, c.Input); err != nil {
				out = map[string]string{"error": err.Error()} // the model may correct itself
			}
			b, _ := json.Marshal(out)
			results = append(results, ToolResult{ID: c.ID, Content: cut(b, 20_000)})
		}
		turns = append(turns, Turn{Reply: &r}, Turn{Results: results})
	}
	return "", calls, nil
}

func (a *AI) chat(ctx context.Context, turns []Turn, tools []Tool) (Reply, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	return a.Provider.Chat(ctx, fmt.Sprintf(systemPrompt, a.TZ), turns, tools)
}

// allowed counts today's questions in Redis, so visitors of a public page cannot run up a bill.
func (a *AI) allowed(ctx context.Context) (bool, error) {
	if a.DailyLimit <= 0 {
		return true, nil
	}
	key := "ops:ai:questions:" + time.Now().UTC().Format(time.DateOnly)
	n, err := a.Redis.Incr(ctx, key).Result()
	if err != nil {
		return false, err
	}
	if n == 1 {
		a.Redis.Expire(ctx, key, 25*time.Hour)
	}
	return n <= a.DailyLimit, nil
}

func cut(b []byte, n int) string {
	if len(b) > n {
		b = b[:n]
	}
	return strings.ToValidUTF8(string(b), "")
}
