// Command blinkut is the single binary for every service and operator tool.
//
//	blinkut                        run the services named by SERVICE (default: all)
//	blinkut mcp                    AI ops copilot as an MCP server on stdio
//	blinkut dlq list|replay|depth  dead-letter queue tool
//	blinkut replay rebuild|rewind  rebuild the catalog read model from the event log / rewind the consumer
//	blinkut chaos                  G1: SIGKILL a consumer mid-flow and prove 0 events lost
//	blinkut incident [inventory|payment]  inject a fault and ask the copilot what happened
//	blinkut verify [url]           run the judges' steps against a running stack and print PASS/FAIL
//	blinkut migrate                apply goose migrations and exit
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/soumyadeepSaha/xyz/internal/app"
	"github.com/soumyadeepSaha/xyz/internal/ops"
	"github.com/soumyadeepSaha/xyz/internal/ops/opsdb"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/logx"
	"github.com/soumyadeepSaha/xyz/internal/platform/store"
	"github.com/soumyadeepSaha/xyz/internal/tools"
)

func main() {
	cfg := config.Load()
	logx.SetLevel(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cmd, args := "serve", []string{}
	if len(os.Args) > 1 {
		cmd, args = os.Args[1], os.Args[2:]
	}
	var err error
	switch cmd {
	case "serve":
		err = app.Serve(ctx, cfg, os.Getenv("SERVICE"))
	case "migrate":
		err = migrate(ctx, cfg)
	case "mcp":
		err = mcp(ctx, cfg)
	case "dlq":
		err = tools.DLQ(ctx, cfg, args)
	case "replay":
		err = tools.Replay(ctx, cfg, args)
	case "chaos":
		err = tools.Chaos(ctx, cfg)
	case "consumer-worker":
		err = tools.ConsumerWorker(ctx, cfg)
	case "incident":
		err = tools.Incident(ctx, cfg, args)
	case "verify":
		err = tools.Verify(ctx, cfg, args)
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func migrate(ctx context.Context, cfg config.Config) error {
	p, err := store.OpenPool(ctx, cfg.DatabaseURL, "migrate", 2)
	if err != nil {
		return err
	}
	defer p.Close()
	return store.Migrate(ctx, p)
}

func mcp(ctx context.Context, cfg config.Config) error {
	logx.SetOutput(os.Stderr) // stdout carries the MCP protocol
	p, err := store.OpenPool(ctx, cfg.DatabaseURL, "ops-mcp", 3)
	if err != nil {
		return err
	}
	defer p.Close()
	rdb, err := store.OpenRedis(cfg.RedisURL, 8)
	if err != nil {
		return err
	}
	defer rdb.Close()
	tb := &ops.Toolbox{Q: opsdb.New(p), Redis: rdb, Partitions: cfg.Partitions, TZ: cfg.OpsTimezone}
	return ops.ServeMCP(ctx, tb, os.Stdin, os.Stdout)
}
