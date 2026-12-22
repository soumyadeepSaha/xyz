package e2e_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/ops"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

func buy(t *testing.T, st string, u user, simulate string) (string, map[string]any) {
	t.Helper()
	r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u))
	if r.Status != 200 {
		t.Fatalf("reserve %d %v", r.Status, r.Body)
	}
	h := with(bearer(u), "Idempotency-Key", uuid.NewString())
	if simulate != "" {
		h["X-Simulate-Payment"] = simulate
	}
	o := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": r.Body["reservation_id"]}, h)
	if o.Status != 200 {
		t.Fatalf("checkout %d %v", o.Status, o.Body)
	}
	id := o.Body["id"].(string)
	return id, waitOrder(t, id, u, func(s string) bool { return s != "PENDING_PAYMENT" }, 15*time.Second)
}

// The provider captured the money but its webhook never arrives: the recheck confirms the order well before
// the deadline, and exactly once.
func TestLostWebhookIsRecheckedBeforeTheDeadline(t *testing.T) {
	payKnobs(t, map[string]any{"declineRate": 0, "outage": false})
	st, users := setup(t, 3, 1)
	_, o := buy(t, st, users[0], "lost_webhook")
	if o["status"] != "CONFIRMED" {
		t.Fatalf("order %v", o)
	}
	saga, _ := json.Marshal(o["saga"])
	if n := strings.Count(string(saga), `"source":"recheck"`); n != 1 {
		t.Fatalf("want one confirm from the recheck, got %d: %s", n, saga)
	}
	if s := stats(t, st); s["sold"].(float64) != 1 || s["reserved"].(float64) != 0 || s["invariant_ok"] != true {
		t.Fatalf("stats %v", s)
	}
}

// The provider really does send some webhooks twice; the second copy must change nothing.
func TestProviderDuplicatesAreDeliveredAndIgnored(t *testing.T) {
	payKnobs(t, map[string]any{"declineRate": 0, "outage": false, "duplicateRate": 1, "dropRate": 0})
	defer payKnobs(t, map[string]any{"duplicateRate": 0.5, "dropRate": 0.3})
	count := func() float64 {
		r, err := http.Get("http://127.0.0.1:18083/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		for _, x := range ops.ParseProm(string(b)) {
			if x.Name == "payment_webhooks_received_total" && x.Labels["result"] == "duplicate" {
				return x.Value
			}
		}
		return 0
	}
	before := count()
	st, users := setup(t, 3, 1)
	start := time.Now()
	if _, o := buy(t, st, users[0], ""); o["status"] != "CONFIRMED" || time.Since(start) > 2*time.Second {
		t.Fatalf("order after %s: %v", time.Since(start), o)
	}
	for end := time.Now().Add(6 * time.Second); count() == before; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the duplicate webhook never arrived")
		}
	}
	if s := stats(t, st); s["sold"].(float64) != 1 || s["invariant_ok"] != true {
		t.Fatalf("stats %v", s)
	}
}

func TestSimulatedDeclineReleasesStockForThatOrderOnly(t *testing.T) {
	payKnobs(t, map[string]any{"declineRate": 0, "outage": false})
	st, users := setup(t, 3, 2)
	if _, o := buy(t, st, users[0], "decline"); o["status"] != "FAILED" || o["failure_reason"] != "card_declined" {
		t.Fatalf("declined order %v", o)
	}
	if _, o := buy(t, st, users[1], ""); o["status"] != "CONFIRMED" {
		t.Fatalf("normal order %v", o)
	}
	if s := stats(t, st); s["available"].(float64) != 2 || s["sold"].(float64) != 1 {
		t.Fatalf("stats %v", s)
	}
}

// One order the provider gives no usable answer for must not hold up the orders behind it, and an order whose
// payment the provider has never heard of is released.
func TestStuckOrderDoesNotBlockRecovery(t *testing.T) {
	ctx := context.Background()
	pool, rdb := testutil.Pool(t, 2), testutil.Redis(t)
	insert := func(paymentID string, overdue string) string {
		id := uuid.NewString()
		_, err := pool.Exec(ctx, `INSERT INTO checkout.orders (id, user_id, reservation_id, store_id, product_id, qty, amount_paise, status, payment_id, payment_deadline)
			VALUES ($1, 'u_stuck', $2, 's', 'p', 1, 100, 'PENDING_PAYMENT', $3, now() - $4::interval)`, id, uuid.NewString(), paymentID, overdue)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	stuck := "pay_stuck" + uuid.NewString()[:8]
	b, _ := json.Marshal(map[string]any{"id": stuck, "status": "processing"})
	if err := rdb.Set(ctx, "pay:"+stuck, b, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	first := insert(stuck, "1 hour")
	defer func() { _, _ = pool.Exec(ctx, "DELETE FROM checkout.orders WHERE id = $1", first) }()
	second := insert("pay_unknown"+uuid.NewString()[:8], "1 minute")
	status := func(id string) (s string) {
		_ = pool.QueryRow(ctx, "SELECT status FROM checkout.orders WHERE id = $1", id).Scan(&s)
		return s
	}
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end) && status(second) == "PENDING_PAYMENT"; {
		time.Sleep(100 * time.Millisecond)
	}
	if a, b := status(first), status(second); a != "PENDING_PAYMENT" || b != "EXPIRED" {
		t.Fatalf("stuck order %s, order behind it %s", a, b)
	}
}

func TestDashboardIsPublicOnTheGateway(t *testing.T) {
	r, err := http.Get(base + "/dashboard")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	if r.StatusCode != 200 || !strings.HasPrefix(r.Header.Get("Content-Type"), "text/html") || !strings.Contains(string(b), "/api/ops/summary") {
		t.Fatalf("dashboard %d %s", r.StatusCode, r.Header.Get("Content-Type"))
	}
	if r := do(t, "GET", "/api/ops/summary?minutes=5", nil, nil); r.Status != 200 || r.Body["pipeline"] == nil {
		t.Fatalf("summary %d %v", r.Status, r.Body)
	}
}

func TestIncidentHookNeedsItsToken(t *testing.T) {
	if r := do(t, "POST", "/api/eval/incident", map[string]any{"kind": "payment"}, nil); r.Status != 403 {
		t.Fatalf("no token: %d", r.Status)
	}
	if r := do(t, "POST", "/api/eval/incident", map[string]any{"kind": "payment"}, map[string]string{"X-Demo-Token": "wrong"}); r.Status != 403 {
		t.Fatalf("wrong token: %d", r.Status)
	}
}

// The brief's question, end to end: break the payment provider, keep buying, ask why checkout errors spiked.
func TestCopilotExplainsAPaymentOutage(t *testing.T) {
	st, users := setup(t, 200, 40)
	if r := do(t, "POST", "/api/eval/incident", map[string]any{"kind": "payment"}, map[string]string{"X-Demo-Token": "demo-secret"}); r.Status != 200 {
		t.Fatalf("incident %d %v", r.Status, r.Body)
	}
	defer func() {
		payKnobs(t, map[string]any{"outage": false})
		time.Sleep(3200 * time.Millisecond) // let checkout's payment breaker close again before the next test
	}()
	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().In(loc).Format("15:04")
	for _, u := range users {
		if r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)); r.Status == 200 {
			do(t, "POST", "/api/checkout", map[string]any{"reservation_id": r.Body["reservation_id"]}, with(bearer(u), "Idempotency-Key", uuid.NewString()))
		}
	}
	var headline string
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(2500 * time.Millisecond) {
		r := do(t, "POST", "/api/ops/ask", map[string]any{"question": "why did checkout errors spike at " + at + "?"}, nil)
		headline, _ = r.Body["headline"].(string)
		if fs, _ := r.Body["findings"].([]any); strings.HasPrefix(headline, "Payment provider outage") && len(fs) > 0 {
			ev, _ := json.Marshal(fs[0])
			if strings.Contains(string(ev), "CHANGE at") && strings.Contains(string(ev), "payment-provider failures logged") {
				return
			}
		}
	}
	t.Fatalf("copilot did not blame the payment provider: %q", headline)
}
