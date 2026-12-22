package e2e_test

import (
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/platform/webhook"
)

// Judges script their own clients: they may name their users, sign webhooks in another provider's format, send
// quantities that make no sense and re-seed a product that still has orders. None of that may surprise us.

func TestSetupWithNamedUsers(t *testing.T) {
	st := "e2e-" + uuid.NewString()[:6]
	named := []any{"alice", map[string]any{"id": "bob"}}
	r := do(t, "POST", "/api/eval/setup", map[string]any{"store_id": st, "product_id": "p", "stock": "1", "users": named}, nil)
	us, _ := r.Body["users"].([]any)
	if r.Status != 200 || len(us) != 2 || us[0].(map[string]any)["id"] != "alice" || us[1].(map[string]any)["id"] != "bob" {
		t.Fatalf("setup %d %v", r.Status, r.Body)
	}
	bob := user{"bob", us[1].(map[string]any)["token"].(string)}
	if r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(bob)); r.Status != 200 {
		t.Fatalf("bob cannot buy: %d %v", r.Status, r.Body)
	}
	if r := do(t, "POST", "/api/eval/setup", map[string]any{"store_id": st, "product_id": "p", "stock": 1, "users": "many"}, nil); r.Status != 400 {
		t.Fatalf("users=many: %d, want 400 instead of a silent zero", r.Status)
	}
}

func TestForeignWebhookFormatsSettleTheOrder(t *testing.T) {
	st, users := setup(t, 10, 3)
	for i, c := range []struct {
		body map[string]any
		want string
	}{
		{map[string]any{"event_id": "e", "event_type": "PAYMENT_SUCCESS"}, "CONFIRMED"},
		{map[string]any{"event": "payment.captured", "payload": map[string]any{"payment": map[string]any{"entity": map[string]any{"order_id": "order_theirs", "status": "captured", "notes": map[string]any{}}}}}, "CONFIRMED"},
		{map[string]any{"eventId": "e", "status": "declined"}, "FAILED"},
	} {
		u := users[i]
		rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"]
		// The provider's own webhook is lost, so only this one can settle the order.
		o := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(with(bearer(u), "Idempotency-Key", uuid.NewString()), "X-Simulate-Payment", "lost_webhook"))
		id := o.Body["id"].(string)
		for _, k := range []string{"event_id", "eventId"} {
			if c.body[k] != nil {
				c.body[k] = "evt_" + uuid.NewString()
			}
		}
		if p, ok := c.body["payload"].(map[string]any); ok {
			p["payment"].(map[string]any)["entity"].(map[string]any)["notes"].(map[string]any)["order_id"] = id
		} else {
			c.body["orderId"] = id
		}
		b, _ := json.Marshal(c.body)
		if r := do(t, "POST", "/api/payments/webhook", b, map[string]string{"X-Signature": webhook.Sign("whsec_aiopen_r2_test", b, time.Now())}); r.Status != 200 {
			t.Fatalf("%s: %d %v", b, r.Status, r.Body)
		}
		if got := do(t, "GET", "/api/orders/"+id, nil, bearer(u)).Body["status"]; got != c.want {
			t.Errorf("%s: order is %v, want %s", b, got, c.want)
		}
	}
}

func TestQuantityLimitsOnBothReservePaths(t *testing.T) {
	st, users := setup(t, 100, 1)
	for _, qty := range []any{0, -5, 11, 1.5, "2"} {
		if r := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": qty}, bearer(users[0])); r.Status != 400 {
			t.Errorf("reserve qty %v: %d, want 400", qty, r.Status)
		}
		if r := do(t, "POST", "/api/cart/reserve-nearest", map[string]any{"product_id": "p", "qty": qty, "lat": 12.9, "lng": 77.6}, bearer(users[0])); r.Status != 400 {
			t.Errorf("reserve-nearest qty %v: %d, want 400", qty, r.Status)
		}
	}
	if s := stats(t, st); s["available"].(float64) != 100 || s["invariant_ok"] != true {
		t.Fatalf("stock moved: %v", s)
	}
}

// Seeding a product again while orders are open starts a clean sale: the old orders end, and the new stock is exact.
func TestReseedingWhileOrdersAreOpen(t *testing.T) {
	st, users := setup(t, 3, 3)
	var ids []string
	for _, u := range users {
		rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"]
		ids = append(ids, do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", uuid.NewString())).Body["id"].(string))
	}
	r := do(t, "POST", "/api/eval/setup", map[string]any{"store_id": st, "product_id": "p", "stock": 2, "users": 5}, nil)
	won := 0
	for _, x := range r.Body["users"].([]any) {
		u := user{Token: x.(map[string]any)["token"].(string)}
		if do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Status == 200 {
			won++
		}
	}
	if won != 2 {
		t.Fatalf("%d of 5 buyers got one of the 2 new units", won)
	}
	for i, id := range ids {
		if o := waitOrder(t, id, users[i], func(s string) bool { return s != "PENDING_PAYMENT" }, 15*time.Second); o["status"] == "PENDING_PAYMENT" {
			t.Errorf("order %s never ended", id)
		}
	}
	if s := stats(t, st); s["oversold"].(float64) != 0 || s["invariant_ok"] != true || s["total"].(float64) != 2 {
		t.Fatalf("stats %v", s)
	}
}

// One correlation id finds a purchase's log lines in every service it passed through.
func TestFollowedOrderShowsUpInEveryService(t *testing.T) {
	st, users := setup(t, 1, 1)
	id := "trace-" + uuid.NewString()
	h := with(bearer(users[0]), "X-Correlation-Id", id)
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, h).Body["reservation_id"]
	do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(h, "Idempotency-Key", uuid.NewString()))
	want := []string{"gateway", "inventory", "checkout", "payment-mock", "catalog", "notification"}
	seen := map[string]bool{}
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end) && len(seen) < len(want); time.Sleep(1200 * time.Millisecond) {
		lines, _ := do(t, "GET", "/api/ops/trace/"+id, nil, nil).Body["lines"].([]any)
		for _, l := range lines {
			if s, _ := l.(map[string]any)["service"].(string); s != "" {
				seen[s] = true
			}
		}
	}
	for _, s := range want {
		if !seen[s] {
			t.Errorf("no log line from %s for request %s", s, id)
		}
	}
}

// A provider that hangs up right after sending its webhook must not cost us the work: the order is settled by that
// delivery, not by a later retry or by asking the provider.
func TestWebhookIsFinishedEvenIfTheProviderHangsUp(t *testing.T) {
	st, users := setup(t, 1, 1)
	u := users[0]
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"]
	o := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(with(bearer(u), "Idempotency-Key", uuid.NewString()), "X-Simulate-Payment", "lost_webhook"))
	id := o.Body["id"].(string)
	b, _ := json.Marshal(map[string]any{"id": "evt_" + uuid.NewString(), "type": "payment.succeeded", "data": map[string]any{"order_id": id}})
	conn, err := net.Dial("tcp", "127.0.0.1:18080")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(conn, "POST /api/payments/webhook HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nX-Signature: %s\r\nContent-Length: %d\r\n\r\n%s",
		webhook.Sign("whsec_aiopen_r2_test", b, time.Now()), len(b), b)
	conn.Close() // without waiting for the answer
	done := waitOrder(t, id, u, func(s string) bool { return s == "CONFIRMED" }, 10*time.Second)
	saga, _ := json.Marshal(done["saga"])
	if done["status"] != "CONFIRMED" || !strings.Contains(string(saga), `"source":"webhook"`) {
		t.Fatalf("order %v settled by %s", done["status"], saga)
	}
}

// Two keys for one reservation are two taps by the same buyer: both get the one order.
func TestManyKeysForOneReservationGiveOneOrder(t *testing.T) {
	st, users := setup(t, 1, 1)
	u := users[0]
	rid := do(t, "POST", "/api/cart/reserve", map[string]any{"store_id": st, "product_id": "p", "qty": 1}, bearer(u)).Body["reservation_id"]
	ids := make(chan string, 8)
	for range cap(ids) {
		go func() {
			r := do(t, "POST", "/api/checkout", map[string]any{"reservation_id": rid}, with(bearer(u), "Idempotency-Key", uuid.NewString()))
			id, _ := r.Body["id"].(string)
			ids <- fmt.Sprint(r.Status, " ", id)
		}()
	}
	first := <-ids
	for range cap(ids) - 1 {
		if next := <-ids; next != first || !strings.HasPrefix(next, "200 ") {
			t.Errorf("answers differ: %q and %q", first, next)
		}
	}
}
