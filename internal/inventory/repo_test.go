package inventory_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/inventory"
	"github.com/soumyadeepSaha/xyz/internal/testutil"
)

func newStore() string { return "test-store-" + uuid.NewString()[:8] }

func seed(t *testing.T, r *inventory.Repo, store, product string, stock int32) {
	t.Helper()
	if _, err := r.Seed(context.Background(), inventory.SeedInput{StoreID: store, ProductID: product, Stock: stock, PricePaise: 100, Name: product, IsFlash: true}); err != nil {
		t.Fatal(err)
	}
}

func audit(t *testing.T, r *inventory.Repo, store, product string) *inventory.Audit {
	t.Helper()
	a, err := r.Audit(context.Background(), store, product)
	if err != nil || a == nil {
		t.Fatalf("audit: %v", err)
	}
	return a
}

// The core guarantee: hammer ONE product at ONE store.
func TestZeroOversellUnderConcurrency(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 60))
	store := newStore()
	seed(t, r, store, "hot", 250)
	var ok, soldOut, other int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 3000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := r.Reserve(context.Background(), inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: uuid.NewString(), Qty: 1, TTL: time.Minute})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				other++
				t.Errorf("reserve error: %v", err)
			case res.Kind == "ok":
				ok++
			case res.Kind == "sold_out":
				soldOut++
			}
		}(i)
	}
	wg.Wait()
	if ok != 250 || soldOut != 2750 {
		t.Fatalf("ok=%d sold_out=%d other=%d, want 250/2750", ok, soldOut, other)
	}
	a := audit(t, r, store, "hot")
	if a.Available != 0 || a.Reserved != 250 || a.Oversold != 0 || !a.InvariantOK {
		t.Fatalf("audit %+v", a)
	}
}

func TestMultiUnitNeverExceedsStock(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 60))
	store := newStore()
	seed(t, r, store, "hot", 100)
	var units int32
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(q int32) {
			defer wg.Done()
			res, err := r.Reserve(context.Background(), inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: uuid.NewString(), Qty: q, TTL: time.Minute})
			if err == nil && res.Kind == "ok" {
				mu.Lock()
				units += q
				mu.Unlock()
			}
		}(int32(i%3 + 1))
	}
	wg.Wait()
	a := audit(t, r, store, "hot")
	if units > 100 || a.Reserved != units || !a.InvariantOK {
		t.Fatalf("units=%d audit=%+v", units, a)
	}
}

func TestConfirmReleaseRacesEndInOneTerminalState(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 60))
	ctx := context.Background()
	store := newStore()
	seed(t, r, store, "hot", 50)
	var ids []uuid.UUID
	for i := 0; i < 50; i++ {
		res, err := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: uuid.NewString(), Qty: 1, TTL: time.Minute})
		if err != nil || res.Kind != "ok" {
			t.Fatal(err, res.Kind)
		}
		ids = append(ids, res.ReservationID)
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		order := uuid.New()
		for k := 0; k < 2; k++ { // duplicates of each
			wg.Add(2)
			go func(id uuid.UUID) { defer wg.Done(); _, _ = r.Confirm(ctx, id, order) }(id)
			go func(id uuid.UUID) { defer wg.Done(); _, _ = r.Release(ctx, id, nil, "race", false) }(id)
		}
	}
	wg.Wait()
	a := audit(t, r, store, "hot")
	if !a.InvariantOK || a.Reserved != 0 || a.Sold+a.Available != 50 {
		t.Fatalf("audit %+v", a)
	}
}

func TestIdempotentReserve(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 20))
	store := newStore()
	seed(t, r, store, "hot", 10)
	key := "k-" + uuid.NewString()
	ids := map[uuid.UUID]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := r.Reserve(context.Background(), inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: "same", Qty: 1, TTL: time.Minute, IdempotencyKey: key})
			if err == nil && res.Kind == "ok" {
				mu.Lock()
				ids[res.ReservationID] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(ids) != 1 {
		t.Fatalf("got %d distinct reservations", len(ids))
	}
	if a := audit(t, r, store, "hot"); a.Reserved != 1 {
		t.Fatalf("reserved %d", a.Reserved)
	}
}

// The gateway repeats a reserve when the inventory copy died before answering. If that reserve took the last unit,
// the repeat must find it, not hear "sold out".
func TestRepeatedReserveOfTheLastUnitFindsIt(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 2))
	st := newStore()
	seed(t, r, st, "hot", 1)
	in := inventory.ReserveInput{StoreID: st, ProductID: "hot", UserID: "u", Qty: 1, TTL: time.Minute, IdempotencyKey: "k-" + st}
	first, err := r.Reserve(context.Background(), in)
	if err != nil || first.Kind != "ok" {
		t.Fatalf("first: %+v, %v", first, err)
	}
	again, err := r.Reserve(context.Background(), in)
	if err != nil || again.Kind != "ok" || !again.Replayed || again.ReservationID != first.ReservationID {
		t.Fatalf("repeat: %+v, %v; want reservation %s again", again, err, first.ReservationID)
	}
	in.IdempotencyKey = "other-" + st
	if other, err := r.Reserve(context.Background(), in); err != nil || other.Kind != "sold_out" {
		t.Fatalf("a new request: %+v, %v; want sold_out", other, err)
	}
}

// Judges seed the same product again and again. Sales from an earlier round must not look like oversold units.
func TestReseedingStartsACleanCount(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 20))
	ctx, st := context.Background(), newStore()
	for round := 1; round <= 3; round++ {
		seed(t, r, st, "hot", 2)
		for range 2 {
			res, err := r.Reserve(ctx, inventory.ReserveInput{StoreID: st, ProductID: "hot", UserID: "u", Qty: 1, TTL: time.Minute})
			if err != nil || res.Kind != "ok" {
				t.Fatalf("round %d: %+v, %v", round, res, err)
			}
			if tr, err := r.Confirm(ctx, res.ReservationID, uuid.New()); err != nil || tr.Kind != "ok" {
				t.Fatalf("round %d: confirm %+v, %v", round, tr, err)
			}
		}
		if a := audit(t, r, st, "hot"); a.Oversold != 0 || !a.InvariantOK || a.Sold != 2 || a.ConfirmedQty != 2 {
			t.Fatalf("round %d: %+v", round, a)
		}
	}
}

// Seeding while buyers are reserving: whatever slips in, the books balance at the end.
func TestReseedingDuringARush(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 20))
	ctx, st := context.Background(), newStore()
	seed(t, r, st, "hot", 50)
	var wg sync.WaitGroup
	for i := range 300 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%60 == 30 {
				if _, err := r.Seed(ctx, inventory.SeedInput{StoreID: st, ProductID: "hot", Stock: 50, PricePaise: 100, Name: "x"}); err != nil {
					t.Errorf("seed: %v", err)
				}
				return
			}
			if _, err := r.Reserve(ctx, inventory.ReserveInput{StoreID: st, ProductID: "hot", UserID: "u", Qty: 1, TTL: time.Minute}); err != nil {
				t.Errorf("reserve: %v", err)
			}
		}()
	}
	wg.Wait()
	if a := audit(t, r, st, "hot"); a.Oversold != 0 || !a.InvariantOK {
		t.Fatalf("%+v", a)
	}
}

func TestSweeperExpiresAndExpiredCannotConfirm(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 10))
	ctx := context.Background()
	store := newStore()
	seed(t, r, store, "hot", 5)
	res, err := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: "x", Qty: 2, TTL: 200 * time.Millisecond})
	if err != nil || res.Kind != "ok" {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	for {
		n, err := r.SweepExpired(ctx, 200)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	if a := audit(t, r, store, "hot"); a.Available != 5 {
		t.Fatalf("available %d", a.Available)
	}
	tr, err := r.Confirm(ctx, res.ReservationID, uuid.New())
	if err != nil || tr.Kind != "conflict" {
		t.Fatalf("confirm after expiry: %v %+v", err, tr)
	}
}

func TestHoldBindsToOneOrderAndOwner(t *testing.T) {
	r := inventory.NewRepo(testutil.Pool(t, 10))
	ctx := context.Background()
	store := newStore()
	seed(t, r, store, "hot", 5)
	res, _ := r.Reserve(ctx, inventory.ReserveInput{StoreID: store, ProductID: "hot", UserID: "h", Qty: 1, TTL: time.Minute})
	o1 := uuid.New()
	expect := func(tr inventory.Transition, err error, kind string) {
		t.Helper()
		if err != nil || tr.Kind != kind {
			t.Fatalf("want %s got %+v err %v", kind, tr, err)
		}
	}
	tr, err := r.Hold(ctx, res.ReservationID, o1, "h", 2*time.Minute)
	expect(tr, err, "ok")
	tr, err = r.Hold(ctx, res.ReservationID, o1, "h", 2*time.Minute)
	expect(tr, err, "ok")
	tr, err = r.Hold(ctx, res.ReservationID, uuid.New(), "h", 2*time.Minute)
	expect(tr, err, "conflict")
	tr, err = r.Hold(ctx, res.ReservationID, o1, "someone-else", 2*time.Minute)
	expect(tr, err, "not_found")
}
