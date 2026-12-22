// Package tools holds the operator CLIs: DLQ, replay, chaos test and the AI-ops incident generator.
package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/app"
	"github.com/soumyadeepSaha/xyz/internal/inventory"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/events"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

// DLQ: blinkut dlq list <group> | replay <group> [ids...] | depth
func DLQ(ctx context.Context, cfg config.Config, args []string) error {
	rdb, err := store.OpenRedis(cfg.RedisURL, 64)
	if err != nil {
		return err
	}
	defer rdb.Close()
	switch {
	case len(args) >= 2 && args[0] == "list":
		rows, err := events.ListDLQ(ctx, rdb, args[1], 1000)
		if err != nil {
			return err
		}
		for _, r := range rows {
			b, _ := json.Marshal(r)
			fmt.Println(string(b))
		}
		fmt.Printf("%d entries in dlq:%s\n", len(rows), args[1])
	case len(args) >= 2 && args[0] == "replay":
		n, err := events.ReplayDLQ(ctx, rdb, args[1], args[2:])
		if err != nil {
			return err
		}
		fmt.Printf("replayed %d\n", n)
	case len(args) >= 1 && args[0] == "depth":
		b, _ := json.Marshal(events.DLQDepth(ctx, rdb, []string{"catalog", "notification"}))
		fmt.Println(string(b))
	default:
		return fmt.Errorf("usage: blinkut dlq list <group> | replay <group> [ids...] | depth")
	}
	return nil
}

// Replay: blinkut replay rebuild|rewind — asks the catalog to rebuild its read model from the event log
// (atomic, one transaction) or to rewind its consumer group to offset 0.
func Replay(ctx context.Context, cfg config.Config, args []string) error {
	d, err := app.NewDeps(ctx, cfg)
	if err != nil {
		return err
	}
	defer d.Close()
	path := "/internal/admin/rebuild"
	if len(args) > 0 && args[0] == "rewind" {
		path = "/internal/admin/rewind"
	}
	c := httpx.NewClient("ops-cli", d.Auth, map[string]string{"catalog": cfg.URLs.Catalog}, nil)
	res, err := c.Call(ctx, "catalog", "POST", path, map[string]any{}, httpx.CallOpts{Timeout: 2 * time.Minute})
	if err != nil {
		return err
	}
	fmt.Println(res.Status, string(res.Body))
	if res.Status != 200 {
		return fmt.Errorf("replay failed")
	}
	return nil
}

// ConsumerWorker is the standalone consumer process used by the chaos test: it records each applied event
// in Redis so the orchestrator can prove nothing was lost when this process is SIGKILLed mid-flow.
func ConsumerWorker(ctx context.Context, cfg config.Config) error {
	group, run := os.Getenv("GROUP"), os.Getenv("RUN")
	slow, _ := time.ParseDuration(os.Getenv("SLOW") + "ms")
	rdb, err := store.OpenRedis(cfg.RedisURL, 64)
	if err != nil {
		return err
	}
	c := &events.Consumer{Group: group, Topic: events.TopicInventory, Partitions: cfg.Partitions, LeaseTTL: cfg.LeaseTTL, MaxDeliveries: cfg.MaxDeliveries,
		Redis: rdb, Log: logx.New(fmt.Sprintf("chaos-worker-%d", os.Getpid())), Metrics: metrics.New("chaos-worker"),
		Handler: func(ctx context.Context, e events.Envelope) error {
			if !strings.HasPrefix(e.PartitionKey, "chaos-"+run+":") {
				return nil
			}
			time.Sleep(slow)
			p := rdb.Pipeline()
			p.SAdd(ctx, "chaos:"+run+":applied", e.EventID.String())
			p.Incr(ctx, "chaos:"+run+":deliveries")
			p.HIncrBy(ctx, "chaos:"+run+":by_pid", fmt.Sprint(os.Getpid()), 1)
			_, err := p.Exec(ctx)
			return err
		}}
	return c.Run(ctx)
}

// Chaos (G1): kill a consumer mid-flow and show recovery.
//  1. seeds a fresh SKU and produces inventory events through the real outbox + relay;
//  2. worker A (separate process, own consumer group) processes them slowly;
//  3. A is SIGKILLed mid-flow -> its in-flight messages stay un-acked in the stream's PEL;
//  4. worker B acquires the expired leases, XAUTOCLAIMs A's pending messages and continues;
//  5. verifies every produced event was applied (0 lost).
func Chaos(ctx context.Context, cfg config.Config) error {
	run := uuid.NewString()[:8]
	group, storeID, product := "chaos-"+run, "chaos-"+run, "lamp"
	say := func(f string, a ...any) {
		fmt.Printf("[chaos %s] %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(f, a...))
	}
	d, err := app.NewDeps(ctx, cfg)
	if err != nil {
		return err
	}
	defer d.Close()
	pool, err := d.Pool(ctx, "chaos", 30)
	if err != nil {
		return err
	}
	if err := store.Migrate(ctx, pool); err != nil {
		return err
	}
	rdb := d.Redis
	streams := events.AllStreams(events.TopicInventory, cfg.Partitions)
	for _, s := range streams { // group at the tail: workers only see this run's events
		rdb.XGroupCreateMkStream(ctx, s, group, "$")
	}
	rctx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	go (&events.Relay{Pool: pool, Redis: rdb, Schema: "inventory", Partitions: cfg.Partitions, Keep: cfg.StreamKeep, MaxBehind: cfg.StreamMaxBehind, Log: logx.New("chaos"), Metrics: metrics.New("chaos")}).Run(rctx)
	repo := inventory.NewRepo(pool)
	if _, err := repo.Seed(ctx, inventory.SeedInput{StoreID: storeID, ProductID: product, Stock: 400, PricePaise: 100, Name: "Chaos lamp", IsFlash: true}); err != nil {
		return err
	}
	self, _ := os.Executable()
	spawn := func(name string) (*exec.Cmd, error) {
		c := exec.Command(self, "consumer-worker")
		c.Env = append(os.Environ(), "GROUP="+group, "RUN="+run, "SLOW=8", "OPS_LOG_SHIP=false", "LOG_LEVEL=warn")
		c.Stdout, c.Stderr = os.Stdout, os.Stderr
		if err := c.Start(); err != nil {
			return nil, err
		}
		say("worker %s started (pid %d)", name, c.Process.Pid)
		return c, nil
	}
	applied := func() int64 { n, _ := rdb.SCard(ctx, "chaos:"+run+":applied").Result(); return n }
	pending := func() int64 {
		var n int64
		for _, s := range streams {
			if p, err := rdb.XPending(ctx, s, group).Result(); err == nil {
				n += p.Count
			}
		}
		return n
	}
	a, err := spawn("A")
	if err != nil {
		return err
	}
	produced := make(chan struct{})
	go func() {
		defer close(produced)
		for wave := 0; wave < 10; wave++ {
			var ids []uuid.UUID
			for i := 0; i < 80; i++ {
				r, err := repo.Reserve(ctx, inventory.ReserveInput{StoreID: storeID, ProductID: product, UserID: fmt.Sprintf("c%d-%d", wave, i), Qty: 1, TTL: time.Minute})
				if err == nil && r.Kind == "ok" && len(ids) < 40 {
					ids = append(ids, r.ReservationID)
				}
			}
			for _, id := range ids {
				_, _ = repo.Release(ctx, id, nil, "chaos", false)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}()
	for applied() < 250 {
		time.Sleep(50 * time.Millisecond)
	}
	atKill := applied()
	_ = a.Process.Kill() // SIGKILL: no lease release, no acks
	_ = a.Wait()
	killedAt := time.Now()
	time.Sleep(200 * time.Millisecond)
	say("SIGKILLed worker A after it applied %d events; un-acked in PEL: %d", atKill, pending())
	<-produced
	total, err := repo.Q.CountOutboxForKey(ctx, countParams(storeID+":"+product))
	if err != nil {
		return err
	}
	say("producer finished: %d events committed to the outbox", total)
	b, err := spawn("B")
	if err != nil {
		return err
	}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && (applied() < int64(total) || pending() > 0) {
		time.Sleep(200 * time.Millisecond)
	}
	final := applied()
	deliveries, _ := rdb.Get(ctx, "chaos:"+run+":deliveries").Int64()
	byPid, _ := rdb.HGetAll(ctx, "chaos:"+run+":by_pid").Result()
	audit, _ := repo.Audit(ctx, storeID, product)
	ok := final == int64(total) && pending() == 0
	verdict := "FAIL"
	if ok {
		verdict = "PASS"
	}
	say("RESULT %s: produced=%d applied=%d lost=%d duplicates(redelivered)=%d pending=%d recovery_ms=%d by_pid=%v inventory_invariant_ok=%v",
		verdict, total, final, int64(total)-final, deliveries-final, pending(), time.Since(killedAt).Milliseconds(), byPid, audit != nil && audit.InvariantOK)
	_ = b.Process.Signal(os.Interrupt)
	_ = b.Wait()
	for _, s := range streams {
		rdb.XGroupDestroy(ctx, s, group)
	}
	rdb.Del(ctx, "chaos:"+run+":applied", "chaos:"+run+":deliveries", "chaos:"+run+":by_pid")
	if !ok {
		return fmt.Errorf("chaos test failed")
	}
	return nil
}
