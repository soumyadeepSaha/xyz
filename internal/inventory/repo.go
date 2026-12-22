// Package inventory is the source of truth for stock per (store, product): reservations with a TTL,
// hold / confirm / release, the expiry sweeper and the outbox relay.
package inventory

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soumyadeepSaha/xyz/internal/inventory/inventorydb"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

const producer = "inventory"

func skuKey(storeID, productID string) string { return storeID + ":" + productID }

type Repo struct {
	Pool *pgxpool.Pool
	Q    *inventorydb.Queries
}

func NewRepo(pool *pgxpool.Pool) *Repo { return &Repo{Pool: pool, Q: inventorydb.New(pool)} }

type ReserveInput struct {
	StoreID, ProductID, UserID string
	Qty                        int32
	TTL                        time.Duration
	IdempotencyKey             string
}

type ReserveResult struct {
	Kind          string // ok | sold_out | unknown_sku
	ReservationID uuid.UUID
	ExpiresAt     time.Time
	Remaining     int32
	Available     int32
	Replayed      bool
}

// Reserve is THE hot path: one statement does the conditional decrement, the reservation insert and the
// outbox insert. Concurrent callers serialise on the row lock and each re-checks `available >= qty` against
// the latest committed row (READ COMMITTED re-evaluation), so oversell is impossible; CHECK constraints back it up.
func (r *Repo) Reserve(ctx context.Context, in ReserveInput) (ReserveResult, error) {
	rid := uuid.New()
	key := skuKey(in.StoreID, in.ProductID)
	env, err := events.New(ctx, "inventory.stock.reserved", producer, "stock", key, key, 0, nil)
	if err != nil {
		return ReserveResult{}, err
	}
	header, _ := env.HeaderJSON()
	payload, _ := json.Marshal(map[string]any{"reservation_id": rid, "qty": in.Qty, "user_id": in.UserID, "store_id": in.StoreID, "product_id": in.ProductID})
	var idem *string
	if in.IdempotencyKey != "" {
		idem = &in.IdempotencyKey
	}
	row, err := r.Q.ReserveStock(ctx, inventorydb.ReserveStockParams{
		Qty: in.Qty, StoreID: in.StoreID, ProductID: in.ProductID, ReservationID: rid, UserID: in.UserID,
		TtlMs: in.TTL.Milliseconds(), IdempotencyKey: idem, EventID: env.EventID, Envelope: header, Payload: payload,
	})
	switch {
	case err == nil:
		return ReserveResult{Kind: "ok", ReservationID: row.ReservationID, ExpiresAt: row.ExpiresAt, Remaining: row.Available}, nil
	case store.IsUniqueViolation(err) && idem != nil:
		// Same (user, Idempotency-Key) retried: the statement rolled back; return the original reservation.
		prev, gerr := r.Q.GetReservationByIdempotencyKey(ctx, inventorydb.GetReservationByIdempotencyKeyParams{UserID: in.UserID, IdempotencyKey: idem})
		if gerr != nil {
			return ReserveResult{}, gerr
		}
		return ReserveResult{Kind: "ok", ReservationID: prev.ID, ExpiresAt: prev.ExpiresAt, Replayed: true}, nil
	case !store.IsNoRows(err):
		return ReserveResult{}, err
	}
	if idem != nil { // no stock left, but perhaps this very request took the last unit and its answer was lost
		if prev, err := r.Q.GetReservationByIdempotencyKey(ctx, inventorydb.GetReservationByIdempotencyKeyParams{UserID: in.UserID, IdempotencyKey: idem}); err == nil {
			return ReserveResult{Kind: "ok", ReservationID: prev.ID, ExpiresAt: prev.ExpiresAt, Replayed: true}, nil
		}
	}
	st, err := r.Q.GetStock(ctx, inventorydb.GetStockParams{StoreID: in.StoreID, ProductID: in.ProductID})
	if store.IsNoRows(err) {
		return ReserveResult{Kind: "unknown_sku"}, nil
	}
	if err != nil {
		return ReserveResult{}, err
	}
	return ReserveResult{Kind: "sold_out", Available: st.Available}, nil
}

type Transition struct {
	Kind       string // ok | not_found | conflict
	Status     string
	Reason     string
	Idempotent bool
	Res        Reservation
	PricePaise int32
}

type Reservation struct {
	ID        uuid.UUID  `json:"id"`
	StoreID   string     `json:"store_id"`
	ProductID string     `json:"product_id"`
	UserID    string     `json:"user_id"`
	Qty       int32      `json:"qty"`
	Status    string     `json:"status"`
	OrderID   *uuid.UUID `json:"order_id"`
	ExpiresAt time.Time  `json:"expires_at"`
}

func fromModel(m inventorydb.InventoryReservation) Reservation {
	return Reservation{ID: m.ID, StoreID: m.StoreID, ProductID: m.ProductID, UserID: m.UserID, Qty: m.Qty, Status: m.Status, OrderID: m.OrderID, ExpiresAt: m.ExpiresAt}
}

func conflictOf(status string) Transition {
	return Transition{Kind: "conflict", Status: status, Reason: "reservation_" + lower(status)}
}

// Hold moves ACTIVE -> HELD for one order and extends the expiry past the payment deadline.
func (r *Repo) Hold(ctx context.Context, id, orderID uuid.UUID, userID string, hold time.Duration) (Transition, error) {
	var uid *string
	if userID != "" {
		uid = &userID
	}
	row, err := r.Q.HoldReservation(ctx, inventorydb.HoldReservationParams{OrderID: orderID, HoldMs: hold.Milliseconds(), ID: id, UserID: uid})
	if err == nil {
		st, serr := r.Q.GetStock(ctx, inventorydb.GetStockParams{StoreID: row.StoreID, ProductID: row.ProductID})
		if serr != nil {
			return Transition{}, serr
		}
		return Transition{Kind: "ok", PricePaise: st.PricePaise, Res: Reservation{ID: row.ID, StoreID: row.StoreID, ProductID: row.ProductID, UserID: row.UserID, Qty: row.Qty, Status: row.Status, OrderID: row.OrderID, ExpiresAt: row.ExpiresAt}}, nil
	}
	if !store.IsNoRows(err) {
		return Transition{}, err
	}
	cur, err := r.Q.GetReservation(ctx, inventorydb.GetReservationParams{ID: id})
	if store.IsNoRows(err) || (err == nil && userID != "" && cur.UserID != userID) {
		return Transition{Kind: "not_found"}, nil
	}
	if err != nil {
		return Transition{}, err
	}
	if cur.Status == "CONFIRMED" && cur.OrderID != nil && *cur.OrderID == orderID {
		st, _ := r.Q.GetStock(ctx, inventorydb.GetStockParams{StoreID: cur.StoreID, ProductID: cur.ProductID})
		return Transition{Kind: "ok", Idempotent: true, Res: fromModel(cur), PricePaise: st.PricePaise}, nil
	}
	t := conflictOf(cur.Status)
	switch cur.Status {
	case "ACTIVE":
		t.Reason = "reservation_expired"
	case "HELD":
		t.Reason = "reservation_held_by_other_order"
	}
	return t, nil
}

// transition runs the single-statement state change + stock move + outbox event.
func transition(ctx context.Context, q *inventorydb.Queries, id uuid.UUID, orderID *uuid.UUID, to, reason string) (*inventorydb.TransitionReservationRow, error) {
	typ := map[string]string{"CONFIRMED": "inventory.stock.sold", "RELEASED": "inventory.stock.released", "EXPIRED": "inventory.stock.expired"}[to]
	env, err := events.New(ctx, typ, producer, "stock", "", "", 0, nil)
	if err != nil {
		return nil, err
	}
	header, _ := env.HeaderJSON()
	var rs *string
	if reason != "" {
		rs = &reason
	}
	row, err := q.TransitionReservation(ctx, inventorydb.TransitionReservationParams{ToStatus: to, OrderID: orderID, ID: id, EventID: env.EventID, Envelope: header, Reason: rs})
	if store.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func rowToRes(row *inventorydb.TransitionReservationRow, status string) Reservation {
	return Reservation{ID: row.ID, StoreID: row.StoreID, ProductID: row.ProductID, UserID: row.UserID, Qty: row.Qty, Status: status, OrderID: row.OrderID}
}

// Confirm: HELD/ACTIVE -> CONFIRMED (reserved -> sold). Defined by state, not wall clock: allowed while the
// units are still reserved, refused once the sweeper or a release has returned them.
func (r *Repo) Confirm(ctx context.Context, id, orderID uuid.UUID) (Transition, error) {
	row, err := transition(ctx, r.Q, id, &orderID, "CONFIRMED", "")
	if err != nil {
		return Transition{}, err
	}
	if row != nil {
		return Transition{Kind: "ok", Res: rowToRes(row, "CONFIRMED"), PricePaise: row.PricePaise}, nil
	}
	cur, err := r.Q.GetReservation(ctx, inventorydb.GetReservationParams{ID: id})
	if store.IsNoRows(err) {
		return Transition{Kind: "not_found"}, nil
	}
	if err != nil {
		return Transition{}, err
	}
	if cur.Status == "CONFIRMED" && cur.OrderID != nil && *cur.OrderID == orderID {
		return Transition{Kind: "ok", Idempotent: true, Res: fromModel(cur)}, nil
	}
	return conflictOf(cur.Status), nil
}

// Release: ACTIVE/HELD -> RELEASED|EXPIRED (reserved -> available). Idempotent.
func (r *Repo) Release(ctx context.Context, id uuid.UUID, orderID *uuid.UUID, reason string, expired bool) (Transition, error) {
	return releaseWith(ctx, r.Q, id, orderID, reason, expired)
}

func releaseWith(ctx context.Context, q *inventorydb.Queries, id uuid.UUID, orderID *uuid.UUID, reason string, expired bool) (Transition, error) {
	to := "RELEASED"
	if expired {
		to = "EXPIRED"
	}
	row, err := transition(ctx, q, id, orderID, to, reason)
	if err != nil {
		return Transition{}, err
	}
	if row != nil {
		return Transition{Kind: "ok", Res: rowToRes(row, to), PricePaise: row.PricePaise}, nil
	}
	cur, err := q.GetReservation(ctx, inventorydb.GetReservationParams{ID: id})
	if store.IsNoRows(err) {
		return Transition{Kind: "not_found"}, nil
	}
	if err != nil {
		return Transition{}, err
	}
	if cur.Status == "RELEASED" || cur.Status == "EXPIRED" {
		return Transition{Kind: "ok", Idempotent: true, Res: fromModel(cur)}, nil
	}
	return conflictOf(cur.Status), nil
}

// SweepExpired expires overdue reservations in a batch; SKIP LOCKED lets N replicas sweep concurrently.
func (r *Repo) SweepExpired(ctx context.Context, batch int32) (int, error) {
	n := 0
	err := store.Tx(ctx, r.Pool, func(tx pgx.Tx) error {
		q := r.Q.WithTx(tx)
		ids, err := q.LockExpiredReservations(ctx, inventorydb.LockExpiredReservationsParams{Lim: batch})
		if err != nil {
			return err
		}
		for _, id := range ids {
			if _, err := releaseWith(ctx, q, id, nil, "ttl_expired", true); err != nil {
				return err
			}
		}
		n = len(ids)
		return nil
	})
	return n, err
}

type SeedInput struct {
	StoreID, ProductID, Name string
	Stock, PricePaise        int32
	IsFlash                  bool
	Lat, Lng                 float64
}

// Seed (re)sets stock for a SKU and starts a new round: it releases open holds, sets the row and emits
// inventory.stock.seeded. Reservations first, then stock: the order in which confirming and releasing lock them too.
func (r *Repo) Seed(ctx context.Context, in SeedInput) (inventorydb.InventoryStock, error) {
	var out inventorydb.InventoryStock
	err := store.Tx(ctx, r.Pool, func(tx pgx.Tx) error {
		q := r.Q.WithTx(tx)
		if err := q.UpsertStore(ctx, inventorydb.UpsertStoreParams{ID: in.StoreID, StoreName: in.StoreID, Lat: in.Lat, Lng: in.Lng}); err != nil {
			return err
		}
		if err := q.ReleaseOpenReservationsForSku(ctx, inventorydb.ReleaseOpenReservationsForSkuParams{StoreID: in.StoreID, ProductID: in.ProductID}); err != nil {
			return err
		}
		st, err := q.SeedStock(ctx, inventorydb.SeedStockParams{StoreID: in.StoreID, ProductID: in.ProductID, Stock: in.Stock, PricePaise: in.PricePaise, IsFlash: in.IsFlash})
		if err != nil {
			return err
		}
		if err := q.ReleaseEarlierRounds(ctx, inventorydb.ReleaseEarlierRoundsParams{StoreID: in.StoreID, ProductID: in.ProductID, Round: st.Round}); err != nil {
			return err
		}
		out = st
		key := skuKey(st.StoreID, st.ProductID)
		env, err := events.New(ctx, "inventory.stock.seeded", producer, "stock", key, key, st.Version, map[string]any{
			"store_id": st.StoreID, "product_id": st.ProductID, "total": st.Total, "available": st.Available, "reserved": st.Reserved,
			"sold": st.Sold, "version": st.Version, "name": in.Name, "price_paise": in.PricePaise, "is_flash": in.IsFlash,
		})
		if err != nil {
			return err
		}
		b, _ := json.Marshal(env)
		return q.InsertOutbox(ctx, inventorydb.InsertOutboxParams{EventID: env.EventID, Topic: string(events.TopicInventory), PartitionKey: key, Envelope: b})
	})
	return out, err
}

type Audit struct {
	Total                 int32 `json:"total"`
	Available             int32 `json:"available"`
	Reserved              int32 `json:"reserved"`
	Sold                  int32 `json:"sold"`
	Version               int64 `json:"version"`
	OpenQty               int32 `json:"open_qty"`
	ConfirmedQty          int32 `json:"confirmed_qty"`
	ConfirmedReservations int32 `json:"confirmed_reservations"`
	Oversold              int32 `json:"oversold"`
	InvariantOK           bool  `json:"invariant_ok"`
}

// Audit checks the SKU's invariants (used by tests, the load test and /api/eval/stats).
func (r *Repo) Audit(ctx context.Context, storeID, productID string) (*Audit, error) {
	a, err := r.Q.AuditStock(ctx, inventorydb.AuditStockParams{StoreID: storeID, ProductID: productID})
	if store.IsNoRows(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	over := max(0, a.Sold-a.Total, a.ConfirmedQty-a.Total)
	return &Audit{
		Total: a.Total, Available: a.Available, Reserved: a.Reserved, Sold: a.Sold, Version: a.Version, OpenQty: a.OpenQty,
		ConfirmedQty: a.ConfirmedQty, ConfirmedReservations: a.ConfirmedReservations, Oversold: over,
		InvariantOK: a.Available+a.Reserved+a.Sold == a.Total && a.Reserved == a.OpenQty && a.Sold == a.ConfirmedQty && a.Available >= 0,
	}, nil
}

func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}
