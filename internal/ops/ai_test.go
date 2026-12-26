package ops

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

// Each format gets a stand-in provider that asks for a tool first and answers second. The copilot must run the tool and
// send back both the call, with fields it does not know, and the result.
func TestAnyProviderCanAnswer(t *testing.T) {
	cases := map[string]struct {
		path, auth, wantAuth string
		first, second        string
		backAgain            []string
	}{
		"openai": {
			path: "/v1/chat/completions", auth: "Authorization", wantAuth: "Bearer secret-key",
			first:     `{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call-1","type":"function","function":{"name":"pipeline_status","arguments":"{}"},"extra_content":{"signature":"keep-me"}}]}}]}`,
			second:    `{"choices":[{"message":{"role":"assistant","content":"The payment provider was down."}}]}`,
			backAgain: []string{`"extra_content":{"signature":"keep-me"}`, `"tool_call_id":"call-1"`, `consumer_groups`},
		},
		"anthropic": {
			path: "/v1/messages", auth: "x-api-key", wantAuth: "secret-key",
			first:     `{"stop_reason":"tool_use","content":[{"type":"thinking","thinking":"hm","signature":"keep-me"},{"type":"tool_use","id":"call-1","name":"pipeline_status","input":{}}]}`,
			second:    `{"stop_reason":"end_turn","content":[{"type":"text","text":"The payment provider was down."}]}`,
			backAgain: []string{`"signature":"keep-me"`, `"tool_use_id":"call-1"`, `consumer_groups`},
		},
	}
	for format, c := range cases {
		t.Run(format, func(t *testing.T) {
			asked := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if r.URL.Path != c.path || r.Header.Get(c.auth) != c.wantAuth || !json.Valid(body) || !strings.Contains(string(body), `"model":"some-model"`) {
					t.Errorf("wrong request: %s %q %s", r.URL.Path, r.Header.Get(c.auth), body)
				}
				if asked++; asked == 1 {
					_, _ = io.WriteString(w, c.first)
					return
				}
				for _, want := range c.backAgain {
					if !strings.Contains(strings.ReplaceAll(string(body), `\"`, `"`), want) {
						t.Errorf("second request lacks %s:\n%s", want, body)
					}
				}
				_, _ = io.WriteString(w, c.second)
			}))
			defer srv.Close()
			p, err := NewProvider(format, srv.URL+"/v1/", "secret-key", "some-model")
			if err != nil {
				t.Fatal(err)
			}
			rdb := testutil.Redis(t)
			a := &AI{Provider: p, TZ: "Asia/Kolkata", Redis: rdb, Tools: &Toolbox{Redis: rdb, Partitions: 1}}
			answer, calls, err := a.Answer(context.Background(), "why?", &Diagnosis{})
			if err != nil || answer != "The payment provider was down." || len(calls) != 1 || calls[0].Name != "pipeline_status" {
				t.Fatalf("answer %q, calls %v, err %v", answer, calls, err)
			}
		})
	}
}

func TestProviderErrorsNeverQuoteTheAnswer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad key: secret-key", http.StatusUnauthorized)
	}))
	defer srv.Close()
	for _, format := range []string{"openai", "anthropic"} {
		p, _ := NewProvider(format, srv.URL, "secret-key", "m")
		_, _, err := (&AI{Provider: p}).Answer(context.Background(), "why?", &Diagnosis{})
		if err == nil || strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "401") {
			t.Fatalf("%s: %v", format, err)
		}
	}
}

func TestAISettings(t *testing.T) {
	if p, err := NewProvider("openai", "", "", ""); p != nil || err != nil {
		t.Fatalf("no settings must mean rules only: %v %v", p, err)
	}
	for _, bad := range [][3]string{{"openai", "http://x", ""}, {"openai", "", "m"}, {"smoke-signals", "http://x", "m"}} {
		if p, err := NewProvider(bad[0], bad[1], "", bad[2]); p != nil || err == nil {
			t.Errorf("%v was accepted", bad)
		}
	}
	if answer, _, err := (&AI{}).Answer(context.Background(), "why?", &Diagnosis{}); answer != "" || err != nil {
		t.Fatalf("without a provider: %q %v", answer, err)
	}
	for in, want := range map[string]string{"": "{}", `{"a":1}`: `{"a":1}`, "not json": `"not json"`} {
		if got := string(arguments(in)); got != want {
			t.Errorf("arguments(%q) = %s", in, got)
		}
	}
}

func TestDailyLimit(t *testing.T) {
	rdb, ctx := testutil.Redis(t), context.Background()
	key := "ops:ai:questions:" + time.Now().UTC().Format(time.DateOnly)
	rdb.Del(ctx, key)
	t.Cleanup(func() { rdb.Del(ctx, key) })
	a := &AI{Redis: rdb, DailyLimit: 2}
	for i, want := range []bool{true, true, false} {
		if ok, err := a.allowed(ctx); ok != want || err != nil {
			t.Fatalf("question %d: %v %v", i+1, ok, err)
		}
	}
}
