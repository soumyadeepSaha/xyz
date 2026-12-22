package gateway

import (
	"encoding/json"
	"testing"
)

func TestEvalUsersAcceptsACountOrAList(t *testing.T) {
	for body, want := range map[string]int{
		`3`: 3, `"3"`: 3, `0`: 0, `null`: 0, `["a","b"]`: 2, `[{"id":"a"},{"id":7}]`: 2, `[]`: 0, `50000`: maxEvalUsers,
		`-1`: -1, `1.5`: -1, `"many"`: -1, `true`: -1, `["a",""]`: -1, `[{"name":"a"}]`: -1,
	} {
		var v any
		_ = json.Unmarshal([]byte(body), &v)
		ids, ok := evalUsers(v)
		if (want < 0) == ok || (ok && len(ids) != want) {
			t.Errorf("users %s: got %d ids, ok=%v; want %d", body, len(ids), ok, want)
		}
	}
	ids, _ := evalUsers([]any{"alice", map[string]any{"id": "bob"}})
	if ids[0] != "alice" || ids[1] != "bob" {
		t.Errorf("ids not kept: %v", ids)
	}
}

func TestAsWhole(t *testing.T) {
	for body, want := range map[string]int{`5`: 5, `"5"`: 5, `0`: 0, `-1`: -1, `2.5`: -1, `""`: -1, `null`: -1, `1e12`: -1, `"NaN"`: -1} {
		var v any
		_ = json.Unmarshal([]byte(body), &v)
		if n, ok := asWhole(v); (want < 0) == ok || (ok && n != want) {
			t.Errorf("%s: got %d, %v; want %d", body, n, ok, want)
		}
	}
}
