package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/app"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
)

// Incident (AI-ops demo): steady reserve+checkout traffic, then after a warm-up a 45 s fault
// (inventory: +2.5 s latency on hold/confirm; payment: provider outage), then asks the copilot
// "why did checkout errors spike at HH:MM?" (time in OPS_TIMEZONE) and prints the answer. It fails if the
// copilot does not name the injected cause, so CI can use it as a test.
//
// With BASE_URL and DEMO_TOKEN it runs against a deployed stack using only the public gateway.
func Incident(ctx context.Context, cfg config.Config, args []string) error {
	kind := "inventory"
	if len(args) > 0 && args[0] == "payment" {
		kind = "payment"
	}
	base := os.Getenv("BASE_URL")
	if base == "" {
		base = "http://127.0.0.1:" + strconv.Itoa(cfg.Ports.Gateway)
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	post := func(path string, body any, hdr map[string]string) (int, map[string]any) {
		b, _ := json.Marshal(body)
		req, _ := http.NewRequestWithContext(ctx, "POST", base+path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			return 0, nil
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	say := func(f string, a ...any) {
		fmt.Printf("[incident %s] %s\n", time.Now().UTC().Format("15:04:05Z"), fmt.Sprintf(f, a...))
	}
	storeID := "incident-" + uuid.NewString()[:6]
	st, setup := post("/api/eval/setup", map[string]any{"store_id": storeID, "product_id": "diya-set", "stock": 100000, "users": 400}, nil)
	if st != 200 {
		return fmt.Errorf("eval setup failed (%d): is the stack running with EVAL_ENABLED=true?", st)
	}
	var tokens []string
	for _, u := range setup["users"].([]any) {
		tokens = append(tokens, u.(map[string]any)["token"].(string))
	}
	say("seeded %s with %d users; driving traffic", storeID, len(tokens))
	tctx, stop := context.WithCancel(ctx)
	defer stop()
	var mu sync.Mutex
	counts := map[string]int{}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tctx.Err() == nil {
				h := map[string]string{"Authorization": "Bearer " + tokens[rand.IntN(len(tokens))]}
				if s, r := post("/api/cart/reserve", map[string]any{"store_id": storeID, "product_id": "diya-set", "qty": 1}, h); s == 200 {
					h["Idempotency-Key"] = uuid.NewString()
					c, _ := post("/api/checkout", map[string]any{"reservation_id": r["reservation_id"]}, h)
					mu.Lock()
					counts["checkout_"+strconv.Itoa(c)]++
					mu.Unlock()
				}
				time.Sleep(300 * time.Millisecond)
			}
		}()
	}
	warmup := 60 * time.Second
	if n, err := strconv.Atoi(os.Getenv("INCIDENT_WARMUP_SEC")); err == nil && n > 0 {
		warmup = time.Duration(n) * time.Second
	}
	time.Sleep(warmup)
	loc, err := time.LoadLocation(cfg.OpsTimezone)
	if err != nil {
		loc = time.UTC
	}
	hhmm := time.Now().In(loc).Format("15:04")
	payKnobs := func(k map[string]any) {
		b, _ := json.Marshal(k)
		req, _ := http.NewRequestWithContext(ctx, "POST", cfg.URLs.Payment+"/v1/admin/config", bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+cfg.PaymentAPIKey)
		req.Header.Set("Content-Type", "application/json")
		if resp, err := hc.Do(req); err == nil {
			resp.Body.Close()
		}
	}
	if cfg.DemoToken != "" {
		if st, r := post("/api/eval/incident", map[string]any{"kind": kind}, map[string]string{"X-Demo-Token": cfg.DemoToken}); st != 200 {
			return fmt.Errorf("incident hook refused (%d): %v", st, r)
		}
	} else if kind == "inventory" {
		d, err := app.NewDeps(ctx, cfg)
		if err != nil {
			return err
		}
		defer d.Close()
		c := httpx.NewClient("ops-cli", d.Auth, map[string]string{"inventory": cfg.URLs.Inventory}, nil)
		if _, err := c.Call(ctx, "inventory", "POST", "/internal/admin/chaos", map[string]any{"latency_ms": 2500, "duration_sec": 45}, httpx.CallOpts{}); err != nil {
			return err
		}
	} else {
		payKnobs(map[string]any{"outage": true, "outageSec": 45})
	}
	say(">>> injected %s fault at %s %s", kind, hhmm, cfg.OpsTimezone)
	time.Sleep(75 * time.Second)
	stop()
	wg.Wait()
	say("traffic stopped; outcomes %v", counts)
	time.Sleep(6 * time.Second)
	q := "why did checkout errors spike at " + hhmm + "?"
	say("asking copilot: %q", q)
	b, _ := json.Marshal(map[string]string{"question": q})
	req, _ := http.NewRequestWithContext(ctx, "POST", base+"/api/ops/ask", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if cfg.OpsToken != "" {
		req.Header.Set("X-Ops-Token", cfg.OpsToken)
	}
	resp, err := (&http.Client{Timeout: 90 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var ans struct {
		Mode     string `json:"mode"`
		Headline string `json:"headline"`
		Answer   string `json:"answer"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&ans)
	fmt.Printf("\n===== copilot (%s) =====\n%s\n\n", ans.Mode, ans.Answer)
	want := map[string]string{"inventory": "Inventory service slow", "payment": "Payment provider outage"}[kind]
	if !strings.Contains(ans.Headline, want) {
		return fmt.Errorf("copilot blamed %q, want %q", ans.Headline, want)
	}
	say("PASS: the copilot named the injected cause")
	return nil
}
