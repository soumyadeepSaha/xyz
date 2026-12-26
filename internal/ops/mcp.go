package ops

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
)

// ServeMCP runs a Model Context Protocol server over stdio (JSON-RPC 2.0, newline-delimited) exposing the
// copilot tools to any MCP client. The usual entry in a client's settings:
//
//	{"mcpServers":{"blinkut-ops":{"command":"blinkut","args":["mcp"],"env":{"DATABASE_URL":"…","REDIS_URL":"…"}}}}
func ServeMCP(ctx context.Context, tb *Toolbox, in io.Reader, out io.Writer) error {
	type req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	enc := json.NewEncoder(out)
	reply := func(id json.RawMessage, result any, rpcErr map[string]any) error {
		m := map[string]any{"jsonrpc": "2.0", "id": id}
		if rpcErr != nil {
			m["error"] = rpcErr
		} else {
			m["result"] = result
		}
		return enc.Encode(m)
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		var r req
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			_ = reply(nil, nil, map[string]any{"code": -32700, "message": "parse error"})
			continue
		}
		if len(r.ID) == 0 {
			continue // notification (e.g. notifications/initialized)
		}
		switch r.Method {
		case "initialize":
			var p struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			_ = json.Unmarshal(r.Params, &p)
			if p.ProtocolVersion == "" {
				p.ProtocolVersion = "2025-06-18"
			}
			_ = reply(r.ID, map[string]any{
				"protocolVersion": p.ProtocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "blinkut-ops-copilot", "version": "1.0.0"},
			}, nil)
		case "ping":
			_ = reply(r.ID, map[string]any{}, nil)
		case "tools/list":
			list := make([]map[string]any, len(Tools))
			for i, t := range Tools {
				list[i] = map[string]any{"name": t.Name, "description": t.Description, "inputSchema": t.InputSchema}
			}
			_ = reply(r.ID, map[string]any{"tools": list}, nil)
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(r.Params, &p)
			res, err := tb.Run(ctx, p.Name, p.Arguments)
			if err != nil {
				_ = reply(r.ID, map[string]any{"content": []map[string]any{{"type": "text", "text": err.Error()}}, "isError": true}, nil)
				continue
			}
			text, _ := json.MarshalIndent(res, "", "  ")
			if a, ok := res.(map[string]any); ok {
				if s, ok := a["answer"].(string); ok {
					text = append([]byte(s+"\n\n"), text...)
				}
			}
			_ = reply(r.ID, map[string]any{"content": []map[string]any{{"type": "text", "text": string(text)}}}, nil)
		default:
			_ = reply(r.ID, nil, map[string]any{"code": -32601, "message": "method not found: " + r.Method})
		}
	}
	return sc.Err()
}
