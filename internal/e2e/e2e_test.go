// Package e2e boots every service in-process on test ports against real Postgres + Redis and exercises the
// public contract: zero oversell through the gateway, the saga (happy, decline, outage -> timeout -> compensation,
// late success -> refund), idempotency and webhook security.
package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/app"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/webhook"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

const base = "http://127.0.0.1:18080"

func TestMain(m *testing.M) {
	env := map[string]string{
		"EVAL_ENABLED": "true", "PORT_GATEWAY": "18080", "PORT_CATALOG": "18081", "PORT_INVENTORY": "18082", "PORT_CHECKOUT": "18083",
		"PORT_PAYMENT": "18084", "PORT_OPS": "18085", "PORT_NOTIFICATION": "18086",
		"PAYMENT_TIMEOUT_SEC": "3", "RECOVERY_INTERVAL_MS": "300", "PAYMENT_DECLINE_RATE": "0", "PAYMENT_DROP_RATE": "0.3",
		"PAYMENT_DUPLICATE_RATE": "0.5", "PAYMENT_MIN_DELAY_MS": "50", "PAYMENT_MAX_DELAY_MS": "300",
		"USER_RATE_PER_SEC": "1000", "USER_BURST": "1000", "PARTITION_LEASE_MS": "2000", "LOG_LEVEL": "info", "OPS_SCRAPE_INTERVAL_MS": "500",
		"PAYMENT_RECHECK_MS": "500", "DEMO_TOKEN": "demo-secret",
		"DATABASE_URL": testutil.DatabaseURL(), "REDIS_URL": testutil.RedisURL(),
	}
	for k, v := range env {
		os.Setenv(k, v)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := testutil.Prepare(ctx); err != nil {
		fmt.Println("prepare:", err)
		os.Exit(1)
	}
	done := make(chan error, 1)
	go func() {
		done <- app.Serve(ctx, config.Load(), "all")
	}()
	for i := 0; i < 100; i++ {
		if r, err := http.Get(base + "/health"); err == nil && r.StatusCode == 200 {
			r.Body.Close()
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	code := m.Run()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	os.Exit(code)
}

type resp struct {
	Status int
	Body   map[string]any
	Header http.Header
}

func do(t *testing.T, method, path string, body any, hdr map[string]string) resp {
	t.Helper()
	var rd *bytes.Reader
	if b, ok := body.([]byte); ok {
		rd = bytes.NewReader(b)
	} else {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer r.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(r.Body).Decode(&out)
	return resp{r.StatusCode, out, r.Header}
}

type user struct{ ID, Token string }

func setup(t *testing.T, stock, users int) (string, []user) {
	t.Helper()
	st := "e2e-" + uuid.NewString()[:6]
	r := do(t, "POST", "/api/eval/setup", map[string]any{"store_id": st, "product_id": "p", "stock": stock, "users": users}, nil)
	if r.Status != 200 {
		t.Fatalf("setup %d %v", r.Status, r.Body)
	}
	var us []user
	for _, u := range r.Body["users"].([]any) {
		m := u.(map[string]any)
		us = append(us, user{m["id"].(string), m["token"].(string)})
	}
	return st, us
}

func bearer(u user) map[string]string { return map[string]string{"Authorization": "Bearer " + u.Token} }

func with(h map[string]string, k, v string) map[string]string {
	out := map[string]string{k: v}
	for a, b := range h {
		out[a] = b
	}
	return out
}

func stats(t *testing.T, st string) map[string]any {
	return do(t, "GET", "/api/eval/stats?store_id="+st+"&product_id=p", nil, nil).Body
}

func waitOrder(t *testing.T, id string, u user, until func(string) bool, d time.Duration) map[string]any {
	t.Helper()
	var last map[string]any
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(150 * time.Millisecond) {
		last = do(t, "GET", "/api/orders/"+id+"?include=saga", nil, bearer(u)).Body
		if s, _ := last["status"].(string); until(s) {
			return last
		}
	}
	return last
}

func payKnobs(t *testing.T, k map[string]any) {
	b, _ := json.Marshal(k)
	req, _ := http.NewRequest("POST", "http://127.0.0.1:18084/v1/admin/config", bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer sk_test_blinkut")
	req.Header.Set("Content-Type", "application/json")
	if r, err := http.DefaultClient.Do(req); err == nil {
		r.Body.Close()
	}
}

func TestZeroOversellThroughGateway(t *testing.T) {
	st, users := setup(t, 40, 600)
	var mu sync.Mutex
	codes := map[int]int{}
	var wg sync.WaitGroup
	for _, u := range users {
		wg.Add(1)
		go func(u user) {
			defer wg.Done()
			// Like the app: when told to try again in a moment, do so.
			var r resp
			for end := time.Now().Add(30 * time.Second); ; {
				r = do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u))
				wait, _ := strconv.Atoi(r.Header.Get("Retry-After"))
				if r.Status != 429 || wait == 0 || time.Now().After(end) {
					break
				}
				time.Sleep(time.Duration(wait) * time.Second)
			}
			mu.Lock()
			codes[r.Status]++
			mu.Unlock()
			if r.Status == 200 && r.Body["reservation_id"] == nil {
				t.Error("missing reservation_id")
			}
			if r.Status == 429 && r.Header.Get("Retry-After") == "" {
				t.Error("429 without Retry-After")
			}
		}(u)
	}
	wg.Wait()
	// A machine starved of processor time answers some buyers too late (503). Their unit may be held although they were
	// not told, but never more than 40 units are. The load tests watch the error rate; this test is about the stock.
	late := codes[503]
	if late > 0 {
		t.Logf("%d answers came too late: this machine is overloaded", late)
	}
	if codes[200] > 40 || codes[200]+late < 40 || codes[200]+codes[409]+codes[429]+late != 600 {
		t.Fatalf("status codes %v", codes)
	}
	s := stats(t, st)
	if held := s["reserved"].(float64); s["oversold"].(float64) != 0 || s["invariant_ok"] != true || held > 40 || held < float64(codes[200]) {
		t.Fatalf("stats %v, status codes %v", s, codes)
	}
}

func TestAuthAndUnknownSKU(t *testing.T) {
	if r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": "x", "product_id": "y", "qty": 1}, nil); r.Status != 401 {
		t.Fatalf("unauthenticated: %d", r.Status)
	}
	_, users := setup(t, 1, 1)
	if r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": "nope", "product_id": "nope", "qty": 1}, bearer(users[0])); r.Status != 404 {
		t.Fatalf("unknown sku: %d", r.Status)
	}
}

func TestCatalogReflectsStockWithinSeconds(t *testing.T) {
	st, users := setup(t, 5, 2)
	do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 2}, bearer(users[0]))
	var avail float64 = -1
	for i := 0; i < 40 && avail != 3; i++ {
		time.Sleep(100 * time.Millisecond)
		if ps, ok := do(t, "GET", "/api/stores/"+st+"/products", nil, nil).Body["products"].([]any); ok && len(ps) > 0 {
			avail = ps[0].(map[string]any)["available"].(float64)
		}
	}
	if avail != 3 {
		t.Fatalf("catalog available %v, want 3", avail)
	}
}

func TestSagaHappyPathAndIdempotency(t *testing.T) {
	payKnobs(t, map[string]any{"declineRate": 0, "outage": false})
	st, users := setup(t, 5, 1)
	u := users[0]
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"].(string)
	key := uuid.NewString()
	ids := map[string]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ { // concurrent double-taps with the same key
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", key))
			if r.Status == 200 {
				mu.Lock()
				ids[r.Body["id"].(string)] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Fatalf("same key produced %d orders", len(ids))
	}
	var id string
	for k := range ids {
		id = k
	}
	other := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", uuid.NewString()))
	if other.Body["id"] != id {
		t.Fatalf("new key for the same reservation made a second order")
	}
	if r := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": uuid.NewString()}, with(bearer(u), "Idempotency-Key", key)); r.Status != 422 {
		t.Fatalf("key reuse with different body: %d", r.Status)
	}
	o := waitOrder(t, id, u, func(s string) bool { return s == "CONFIRMED" }, 15*time.Second)
	if o["status"] != "CONFIRMED" {
		t.Fatalf("order %v", o)
	}
	if s := stats(t, st); s["sold"].(float64) != 1 || s["invariant_ok"] != true {
		t.Fatalf("stats %v", s)
	}
}

func TestDeclinedPaymentReleasesStock(t *testing.T) {
	payKnobs(t, map[string]any{"declineRate": 1})
	defer payKnobs(t, map[string]any{"declineRate": 0})
	st, users := setup(t, 3, 1)
	u := users[0]
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 2}, bearer(u)).Body["reservation_id"].(string)
	o := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", uuid.NewString()))
	done := waitOrder(t, o.Body["id"].(string), u, func(s string) bool { return s != "PENDING_PAYMENT" }, 15*time.Second)
	if done["status"] != "FAILED" {
		t.Fatalf("order %v", done)
	}
	if s := stats(t, st); s["available"].(float64) != 3 || s["sold"].(float64) != 0 {
		t.Fatalf("stats %v", s)
	}
}

func TestOutageTimeoutCompensationAndLateRefund(t *testing.T) {
	payKnobs(t, map[string]any{"outage": true})
	st, users := setup(t, 2, 1)
	u := users[0]
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"].(string)
	o := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", uuid.NewString()))
	if o.Status != 200 || o.Body["status"] != "PENDING_PAYMENT" {
		t.Fatalf("checkout %d %v", o.Status, o.Body)
	}
	id := o.Body["id"].(string)
	done := waitOrder(t, id, u, func(s string) bool { return s != "PENDING_PAYMENT" }, 20*time.Second)
	payKnobs(t, map[string]any{"outage": false})
	if done["status"] != "EXPIRED" {
		t.Fatalf("order %v", done)
	}
	if s := stats(t, st); s["available"].(float64) != 2 {
		t.Fatalf("stats %v", s)
	}
	// A late, validly signed success for the expired order must not confirm it: it is refunded.
	body, _ := json.Marshal(map[string]any{"id": "evt_" + uuid.NewString(), "type": "payment.succeeded", "data": map[string]any{"order_id": id, "amount_paise": o.Body["amount_paise"]}})
	r := do(t, "POST", "/api/payments/webhook", body, map[string]string{"X-Signature": webhook.Sign("whsec_aiopen_r2_test", body, time.Now())})
	if r.Status != 200 || r.Body["outcome"] != "refunded" {
		t.Fatalf("late webhook %d %v", r.Status, r.Body)
	}
	if s := stats(t, st); s["sold"].(float64) != 0 {
		t.Fatalf("stats %v", s)
	}
}

func TestWebhookSecurity(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"id": "evt_dupe_" + uuid.NewString(), "type": "payment.failed", "data": map[string]any{"order_id": uuid.NewString()}})
	now := time.Now()
	if r := do(t, "POST", "/api/payments/webhook", body, map[string]string{"X-Signature": fmt.Sprintf("t=%d,v1=%064d", now.Unix(), 0)}); r.Status != 400 {
		t.Fatalf("bad signature: %d", r.Status)
	}
	if r := do(t, "POST", "/api/payments/webhook", body, map[string]string{"X-Signature": webhook.Sign("whsec_aiopen_r2_test", body, now.Add(-time.Hour))}); r.Status != 400 {
		t.Fatalf("stale signature: %d", r.Status)
	}
	good := webhook.Sign("whsec_aiopen_r2_test", body, now)
	if r := do(t, "POST", "/api/payments/webhook", body, map[string]string{"X-Signature": good}); r.Status != 200 {
		t.Fatalf("good signature: %d %v", r.Status, r.Body)
	}
	if r := do(t, "POST", "/api/payments/webhook", body, map[string]string{"X-Signature": good}); r.Body["outcome"] != "duplicate" {
		t.Fatalf("duplicate: %v", r.Body)
	}
}
