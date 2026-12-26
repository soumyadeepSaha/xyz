package ops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// endpoint is where a model lives.
type endpoint struct{ base, key, model string }

// post sends one JSON request. The error never quotes the provider's answer, which may repeat part of the key and
// would end up in the logs that the copilot itself shows.
func (e endpoint) post(ctx context.Context, path string, header map[string]string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", e.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("AI provider answered %d", res.StatusCode)
	}
	return json.Unmarshal(b, out)
}

// openAIFormat speaks POST {base}/chat/completions with function tools.
type openAIFormat struct{ endpoint }

func (p openAIFormat) Chat(ctx context.Context, system string, turns []Turn, tools []Tool) (Reply, error) {
	type object = map[string]any
	msgs := []any{object{"role": "system", "content": system}}
	for _, t := range turns {
		switch {
		case t.Reply != nil:
			msgs = append(msgs, t.Reply.Raw)
		case t.Results != nil:
			for _, r := range t.Results {
				msgs = append(msgs, object{"role": "tool", "tool_call_id": r.ID, "content": r.Content})
			}
		default:
			msgs = append(msgs, object{"role": "user", "content": t.Text})
		}
	}
	functions := make([]any, len(tools))
	for i, t := range tools {
		functions[i] = object{"type": "function", "function": object{"name": t.Name, "description": t.Description, "parameters": t.InputSchema}}
	}
	header := map[string]string{}
	if p.key != "" { // a local model server needs none
		header["Authorization"] = "Bearer " + p.key
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content   string            `json:"content"`
				ToolCalls []json.RawMessage `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := p.post(ctx, "/chat/completions", header, object{"model": p.model, "messages": msgs, "tools": functions}, &out); err != nil {
		return Reply{}, err
	}
	if len(out.Choices) == 0 {
		return Reply{}, fmt.Errorf("AI provider sent no choices")
	}
	m := out.Choices[0].Message
	r := Reply{Text: m.Content}
	for _, raw := range m.ToolCalls {
		var c struct {
			ID       string `json:"id"`
			Function struct {
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"function"`
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			return Reply{}, err
		}
		r.Calls = append(r.Calls, AICall{ID: c.ID, Name: c.Function.Name, Input: arguments(c.Function.Arguments)})
	}
	// Tool calls go back exactly as they came: some providers add fields to them that they need to see again.
	back := object{"role": "assistant", "content": m.Content}
	if len(m.ToolCalls) > 0 {
		back["tool_calls"] = m.ToolCalls
	}
	r.Raw, _ = json.Marshal(back)
	return r, nil
}

// arguments turns the model's text into JSON. Models sometimes write something else; then the tool reports it.
func arguments(s string) json.RawMessage {
	if s == "" {
		return json.RawMessage("{}")
	}
	if json.Valid([]byte(s)) {
		return json.RawMessage(s)
	}
	b, _ := json.Marshal(s)
	return b
}
