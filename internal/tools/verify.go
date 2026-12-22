package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/webhook"
)

// Verify walks a running stack through the judges' steps using only the public URL: seed, hammer one product,
// check out, wait for CONFIRMED, plus declines, a lost webhook, signatures, the read model, the bonus features
// and the ops copilot. It prints one PASS/FAIL line per step and fails if any step does.
func Verify(ctx context.Context, cfg config.Config, args []string) error {
	base := os.Getenv("BASE_URL")
	if len(args) > 0 {
		base = args[0]
	}
	if base == "" {
		base = "http://127.0.0.1:" + strconv.Itoa(cfg.Ports.Gateway)
	}
	v := &verifier{ctx: ctx, base: strings.TrimRight(base, "/"), hc: &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200}}}
	fmt.Printf("verifying %s\n", v.base)
	v.run(cfg.WebhookSecret)
	if v.failed > 0 {
		return fmt.Errorf("%d of %d checks failed", v.failed, v.total)
	}
	fmt.Printf("ALL %d CHECKS PASSED\n", v.total)
	return nil
}

type verifier struct {
	ctx           context.Context
	base          string
	hc            *http.Client
	total, failed int
}

type reply struct {
	status int
	body   map[string]any
	hdr    http.Header
	raw    []byte
}

func (v *verifier) call(method, path string, body any, hdr map[string]string) reply {
	raw, isRaw := body.([]byte)
	if !isRaw && body != nil {
		raw, _ = json.Marshal(body)
	}
	req, err := http.NewRequestWithContext(v.ctx, method, v.base+path, bytes.NewReader(raw))
	if err != nil {
		return reply{}
	}
	req.Header.Set("Content-Type", "application/json")
	for k, x := range hdr {
		req.Header.Set(k, x)
	}
	resp, err := v.hc.Do(req)
	if err != nil {
		return reply{raw: []byte(err.Error())}
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	r := reply{status: resp.StatusCode, hdr: resp.Header, raw: b}
	_ = json.Unmarshal(b, &r.body)
	return r
}

func (v *verifier) check(ok bool, name, f string, a ...any) bool {
	v.total++
	mark := "PASS"
	if !ok {
		mark = "FAIL"
		v.failed++
	}
	fmt.Printf("  %s  %-46s %s\n", mark, name, fmt.Sprintf(f, a...))
	return ok
}

func num(m map[string]any, k string) float64 { f, _ := m[k].(float64); return f }

func (v *verifier) seed(store, product string, stock, users int, extra map[string]any) []string {
	in := map[string]any{"store_id": store, "product_id": product, "stock": stock, "users": users}
	for k, x := range extra {
		in[k] = x
	}
	r := v.call("POST", "/api/eval/setup", in, nil)
	us, _ := r.body["users"].([]any)
	var out []string
	for _, u := range us {
		if m, ok := u.(map[string]any); ok {
			t, _ := m["token"].(string)
			out = append(out, t)
		}
	}
	return out
}

func auth(tok string, kv ...string) map[string]string {
	h := map[string]string{"Authorization": "Bearer " + tok}
	for i := 0; i+1 < len(kv); i += 2 {
		h[kv[i]] = kv[i+1]
	}
	return h
}

// reserve retries 429s after Retry-After, like a well-behaved client.
func (v *verifier) reserve(store, product, tok string) (r reply, shed int, badShed bool) {
	for i := 0; i < 15; i++ {
		r = v.call("POST", "/api/cart/reserve", map[string]any{"store_id": store, "product_id": product, "qty": 1}, auth(tok))
		if r.status != 429 {
			return r, shed, badShed
		}
		shed++
		secs, err := strconv.Atoi(r.hdr.Get("Retry-After"))
		if err != nil {
			badShed, secs = true, 1
		}
		time.Sleep(time.Duration(min(max(secs, 1), 5)) * time.Second)
	}
	return r, shed, badShed
}

func (v *verifier) settle(id, tok string, within time.Duration) (string, time.Duration) {
	start := time.Now()
	status := ""
	for time.Since(start) < within && v.ctx.Err() == nil {
		status, _ = v.call("GET", "/api/orders/"+id, nil, auth(tok)).body["status"].(string)
		if status != "PENDING_PAYMENT" && status != "" {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	return status, time.Since(start)
}

func (v *verifier) run(secret string) {
	const stock, buyers = 50, 300
	store, product := "verify-"+uuid.NewString()[:8], "laddu-box"

	h := v.call("GET", "/ready", nil, nil)
	for end := time.Now().Add(time.Minute); h.status != 200 && time.Now().Before(end) && v.ctx.Err() == nil; { // just deployed?
		time.Sleep(time.Second)
		h = v.call("GET", "/ready", nil, nil)
	}
	if !v.check(h.status == 200, "all services are up", "HTTP %d %s", h.status, strings.TrimSpace(string(h.raw))) {
		return
	}
	docs, spec, dash := v.call("GET", "/docs", nil, nil), v.call("GET", "/api/openapi.yaml", nil, nil), v.call("GET", "/dashboard", nil, nil)
	v.check(docs.status == 200 && spec.status == 200 && dash.status == 200, "docs, OpenAPI and dashboard are public", "HTTP %d / %d / %d", docs.status, spec.status, dash.status)

	page := v.call("GET", "/", nil, map[string]string{"Accept": "text/html"})
	v.check(page.status == 200 && strings.Contains(string(page.raw), "Start the sale"), "front page opens in a browser", "HTTP %d", page.status)

	toks := v.seed(store, product, stock, buyers, nil)
	if !v.check(len(toks) == buyers, "POST /api/eval/setup", "%d users", len(toks)) {
		return
	}
	named := v.call("POST", "/api/eval/setup", map[string]any{"store_id": store, "product_id": "named", "stock": 1, "users": []string{"asha", "ravi"}}, nil)
	list, _ := named.body["users"].([]any)
	v.check(named.status == 200 && len(list) == 2, "setup also accepts a list of user ids", "%d users", len(list))
	noAuth := v.call("POST", "/api/cart/reserve", map[string]any{"store_id": store, "product_id": product, "qty": 1}, nil)
	v.check(noAuth.status == 401, "reserve without a token is refused", "HTTP %d", noAuth.status)

	// One product, one store, everybody at once.
	var mu sync.Mutex
	var wg sync.WaitGroup
	codes := map[int]int{}
	type hold struct{ tok, rid string }
	var won []hold
	sheds, bad := 0, false
	for _, t := range toks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, n, b := v.reserve(store, product, t)
			mu.Lock()
			defer mu.Unlock()
			codes[r.status]++
			sheds += n
			bad = bad || b
			if id, _ := r.body["reservation_id"].(string); r.status == 200 && id != "" {
				won = append(won, hold{t, id})
			}
		}()
	}
	wg.Wait()
	v.check(len(won) == stock && codes[200]+codes[409] == buyers, "300 buyers, 50 units: exactly 50 win", "answers %v, 429s retried %d", codes, sheds)
	v.check(!bad, "every 429 carries Retry-After", "")
	st := v.call("GET", "/api/eval/stats?store_id="+store+"&product_id="+product, nil, nil).body
	v.check(st["invariant_ok"] == true && num(st, "oversold") == 0, "oversold is 0", "available %v, reserved %v, sold %v", st["available"], st["reserved"], st["sold"])
	if len(won) < 10 {
		return
	}

	// Checkout: same key twice gives the same order.
	key := uuid.NewString()
	a := v.call("POST", "/api/checkout", map[string]any{"reservation_id": won[0].rid}, auth(won[0].tok, "Idempotency-Key", key))
	b := v.call("POST", "/api/checkout", map[string]any{"reservation_id": won[0].rid}, auth(won[0].tok, "Idempotency-Key", key))
	v.check(a.status == 200 && a.body["id"] != nil && a.body["id"] == b.body["id"], "same Idempotency-Key, same order", "replayed=%s", b.hdr.Get("Idempotent-Replayed"))

	statuses := map[string]int{}
	var slowest time.Duration
	for i, w := range won[:6] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, _ := a.body["id"].(string)
			if i > 0 {
				o := v.call("POST", "/api/checkout", map[string]any{"reservation_id": w.rid}, auth(w.tok, "Idempotency-Key", uuid.NewString()))
				id, _ = o.body["id"].(string)
			}
			s, d := v.settle(id, w.tok, 60*time.Second)
			mu.Lock()
			statuses[s]++
			slowest = max(slowest, d)
			mu.Unlock()
		}()
	}
	wg.Wait()
	v.check(statuses["CONFIRMED"] == 6, "every paid order becomes CONFIRMED", "%v, slowest %.1fs", statuses, slowest.Seconds())

	sim := func(w hold, kind string) (string, time.Duration) {
		o := v.call("POST", "/api/checkout", map[string]any{"reservation_id": w.rid}, auth(w.tok, "Idempotency-Key", uuid.NewString(), "X-Simulate-Payment", kind))
		id, _ := o.body["id"].(string)
		return v.settle(id, w.tok, 60*time.Second)
	}
	s, d := sim(won[6], "decline")
	v.check(s == "FAILED", "declined payment fails the order", "%s in %.1fs", s, d.Seconds())
	s, d = sim(won[7], "lost_webhook")
	v.check(s == "CONFIRMED" && d < 20*time.Second, "lost webhook still confirms quickly", "%s in %.1fs", s, d.Seconds())
	st = v.call("GET", "/api/eval/stats?store_id="+store+"&product_id="+product, nil, nil).body
	v.check(st["invariant_ok"] == true && num(st, "oversold") == 0 && num(st, "available") >= 1, "declined unit is back on sale, still 0 oversold", "available %v, sold %v", st["available"], st["sold"])

	// Webhooks signed by the judges' own script.
	o := v.call("POST", "/api/checkout", map[string]any{"reservation_id": won[8].rid}, auth(won[8].tok, "Idempotency-Key", uuid.NewString()))
	evt, _ := json.Marshal(map[string]any{"id": "evt_" + uuid.NewString(), "type": "payment.succeeded", "data": map[string]any{"order_id": o.body["id"], "amount_paise": o.body["amount_paise"]}})
	forged := v.call("POST", "/api/payments/webhook", evt, map[string]string{"X-Signature": webhook.Sign("wrong-secret", evt, time.Now())})
	v.check(forged.status == 400, "forged webhook is rejected", "HTTP %d", forged.status)
	good := v.call("POST", "/api/payments/webhook", evt, map[string]string{"X-Signature": webhook.Sign(secret, evt, time.Now())})
	again := v.call("POST", "/api/payments/webhook", evt, map[string]string{"X-Signature": webhook.Sign(secret, evt, time.Now())})
	v.check(good.status == 200 && again.status == 200 && again.body["outcome"] == "duplicate", "signed webhook works, its repeat is ignored", "%v then %v", good.body["outcome"], again.body["outcome"])

	o = v.call("POST", "/api/checkout", map[string]any{"reservation_id": won[9].rid}, auth(won[9].tok, "Idempotency-Key", uuid.NewString(), "X-Simulate-Payment", "lost_webhook"))
	foreign, _ := json.Marshal(map[string]any{"event": "payment.captured", "eventId": "evt_" + uuid.NewString(), "orderId": o.body["id"]})
	other := v.call("POST", "/api/payments/webhook", foreign, map[string]string{"X-Signature": webhook.Sign(secret, foreign, time.Now())})
	v.check(other.status == 200 && other.body["outcome"] == "confirmed", "a webhook in another provider's format works", "%v", other.body["outcome"])

	// Read model catches up with the source of truth.
	fresh := false
	start := time.Now()
	for !fresh && time.Since(start) < 10*time.Second {
		want := num(v.call("GET", "/api/eval/stats?store_id="+store+"&product_id="+product, nil, nil).body, "available")
		if ps, _ := v.call("GET", "/api/stores/"+store+"/products", nil, nil).body["products"].([]any); len(ps) > 0 {
			m, _ := ps[0].(map[string]any)
			fresh = num(m, "available") == want
		}
		if !fresh {
			time.Sleep(200 * time.Millisecond)
		}
	}
	v.check(fresh, "app stock matches the shelf", "%.1fs", time.Since(start).Seconds())

	// Bonus features, live.
	item := "diya-" + uuid.NewString()[:8]
	near, far := store+"-near", store+"-far"
	v.seed(near, item, 0, 0, map[string]any{"lat": 12.97, "lng": 77.59})
	v.seed(far, item, 5, 0, map[string]any{"lat": 13.03, "lng": 77.60})
	n := v.call("POST", "/api/cart/reserve-nearest", map[string]any{"product_id": item, "qty": 1, "lat": 12.97, "lng": 77.59}, auth(toks[0]))
	v.check(n.status == 200 && n.body["store_id"] == far, "bonus: nearest store that has stock", "closest is empty, got %v at %v km", n.body["store_id"], n.body["distance_km"])
	rs := v.call("GET", "/api/stores/"+store+"/restock-suggestions", nil, auth(toks[0]))
	v.check(rs.status == 200 && strings.Contains(string(rs.raw), product), "bonus: restock suggestions", "HTTP %d", rs.status)

	services := v.follow()
	v.check(len(services) == 6, "one order can be followed through 6 services", "%v", services)
	ask := v.call("POST", "/api/ops/ask", map[string]any{"question": "why did checkout errors spike in the last 10 minutes?"}, nil)
	ans, _ := ask.body["answer"].(string)
	v.check(ask.status == 200 && ans != "", "AI ops copilot answers", "mode %v", ask.body["mode"])
	inc := v.call("POST", "/api/eval/incident", map[string]any{"kind": "payment"}, nil)
	v.check(inc.status == 403 || inc.status == 404, "strangers cannot trigger an incident", "HTTP %d", inc.status)
}

// follow buys one unit under a correlation id that asks for full logging and returns the services that logged it.
func (v *verifier) follow() []string {
	store, id := "verify-"+uuid.NewString()[:8], "trace-"+uuid.NewString()
	toks := v.seed(store, "one", 1, 1, nil)
	if len(toks) == 0 {
		return nil
	}
	r := v.call("POST", "/api/cart/reserve", map[string]any{"store_id": store, "product_id": "one", "qty": 1}, auth(toks[0], "X-Correlation-Id", id))
	v.call("POST", "/api/checkout", map[string]any{"reservation_id": r.body["reservation_id"]}, auth(toks[0], "Idempotency-Key", uuid.NewString(), "X-Correlation-Id", id))
	var seen []string
	for end := time.Now().Add(20 * time.Second); len(seen) < 6 && time.Now().Before(end); time.Sleep(1500 * time.Millisecond) {
		seen = nil
		lines, _ := v.call("GET", "/api/ops/trace/"+id, nil, nil).body["lines"].([]any)
		for _, l := range lines {
			m, _ := l.(map[string]any)
			if s, _ := m["service"].(string); s != "" && !slices.Contains(seen, s) {
				seen = append(seen, s)
			}
		}
	}
	return seen
}
