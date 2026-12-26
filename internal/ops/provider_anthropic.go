package ops

import (
	"context"
	"encoding/json"
)

// anthropicFormat speaks POST {base}/messages, where replies and tool results are lists of typed blocks.
type anthropicFormat struct{ endpoint }

func (p anthropicFormat) Chat(ctx context.Context, system string, turns []Turn, tools []Tool) (Reply, error) {
	type object = map[string]any
	var msgs []object
	for _, t := range turns {
		switch {
		case t.Reply != nil:
			msgs = append(msgs, object{"role": "assistant", "content": t.Reply.Raw})
		case t.Results != nil:
			blocks := make([]object, len(t.Results))
			for i, r := range t.Results {
				blocks[i] = object{"type": "tool_result", "tool_use_id": r.ID, "content": r.Content}
			}
			msgs = append(msgs, object{"role": "user", "content": blocks})
		default:
			msgs = append(msgs, object{"role": "user", "content": t.Text})
		}
	}
	defs := make([]object, len(tools))
	for i, t := range tools {
		defs[i] = object{"name": t.Name, "description": t.Description, "input_schema": t.InputSchema}
	}
	var out struct {
		Content json.RawMessage `json:"content"`
	}
	err := p.post(ctx, "/messages", map[string]string{"x-api-key": p.key, "anthropic-version": "2023-06-01"},
		object{"model": p.model, "max_tokens": 4000, "system": system, "messages": msgs, "tools": defs}, &out)
	if err != nil {
		return Reply{}, err
	}
	var blocks []struct {
		Type, Text, ID, Name string
		Input                json.RawMessage
	}
	if err := json.Unmarshal(out.Content, &blocks); err != nil {
		return Reply{}, err
	}
	r := Reply{Raw: out.Content}
	for _, b := range blocks {
		switch b.Type {
		case "text":
			r.Text += b.Text
		case "tool_use":
			r.Calls = append(r.Calls, AICall{ID: b.ID, Name: b.Name, Input: b.Input})
		}
	}
	return r, nil
}
