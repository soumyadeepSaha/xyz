package inventory_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/soumyadeepSaha/xyz/internal/inventory"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

// Every inventory event actually emitted validates against its documented JSON Schema (contracts/events),
// and sequences are strictly increasing per aggregate.
func TestEmittedEventsMatchContracts(t *testing.T) {
	dir := "../../contracts/events"
	c := jsonschema.NewCompiler()
	files, _ := filepath.Glob(filepath.Join(dir, "*.schema.json"))
	for _, f := range files {
		raw, _ := os.ReadFile(f)
		v, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		doc := v.(map[string]any)
		delete(doc, "$id") // resolve everything by file URL
		if err := c.AddResource("file:///events/"+filepath.Base(f), doc); err != nil {
			t.Fatal(err)
		}
	}
	pool := testutil.Pool(t, 10)
	r := inventory.NewRepo(pool)
	ctx := context.Background()
	store := "contract-" + uuid.NewString()[:6]
	if _, err := r.Seed(ctx, inventory.SeedInput{StoreID: store, ProductID: "p", Stock: 5, PricePaise: 100, Name: "P", IsFlash: true}); err != nil {
		t.Fatal(err)
	}
	a, _ := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "p", UserID: "u", Qty: 1, TTL: time.Minute})
	b, _ := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "p", UserID: "u", Qty: 1, TTL: 10 * time.Millisecond})
	if _, err := r.Confirm(ctx, a.ReservationID, uuid.New()); err != nil {
		t.Fatal(err)
	}
	c3, _ := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "p", UserID: "u", Qty: 1, TTL: time.Minute})
	if _, err := r.Release(ctx, c3.ReservationID, nil, "payment_failed", false); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		time.Sleep(100 * time.Millisecond)
		_, _ = r.SweepExpired(ctx, 200)
		var st string
		_ = pool.QueryRow(ctx, "SELECT status FROM inventory.reservations WHERE id = $1", b.ReservationID).Scan(&st)
		if st == "EXPIRED" {
			break
		}
	}
	rows, err := pool.Query(ctx, "SELECT envelope FROM inventory.outbox WHERE partition_key = $1 ORDER BY id", store+":p")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	last := int64(-1)
	for rows.Next() {
		var env []byte
		if err := rows.Scan(&env); err != nil {
			t.Fatal(err)
		}
		var head struct {
			Type     string `json:"type"`
			Sequence int64  `json:"sequence"`
		}
		_ = json.Unmarshal(env, &head)
		seen[head.Type] = true
		if head.Sequence <= last {
			t.Errorf("sequence not increasing: %d after %d", head.Sequence, last)
		}
		last = head.Sequence
		sch, err := c.Compile("file:///events/" + head.Type + ".schema.json")
		if err != nil {
			t.Fatalf("compile %s: %v", head.Type, err)
		}
		inst, _ := jsonschema.UnmarshalJSON(bytes.NewReader(env))
		if err := sch.Validate(inst); err != nil {
			t.Errorf("%s does not match contract: %v\n%s", head.Type, err, env)
		}
	}
	for _, want := range []string{"inventory.stock.seeded", "inventory.stock.reserved", "inventory.stock.sold", "inventory.stock.released", "inventory.stock.expired"} {
		if !seen[want] {
			t.Errorf("missing event type %s", want)
		}
	}
}
