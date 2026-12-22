// Package testutil provides real Postgres/Redis for integration tests (isolated DB blinkut_test, Redis DB 1).
package testutil

import (
	"context"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/store"
)

func DatabaseURL() string {
	if u := os.Getenv("TEST_DATABASE_URL"); u != "" {
		return u
	}
	return "postgres://postgres:postgres@localhost:5432/blinkut_test?sslmode=disable"
}

func RedisURL() string {
	if u := os.Getenv("TEST_REDIS_URL"); u != "" {
		return u
	}
	return "redis://localhost:6379/1"
}

var once sync.Once
var onceErr error

// Prepare creates the test database if needed and applies the goose migrations (once per test binary).
func Prepare(ctx context.Context) error {
	once.Do(func() {
		u, err := url.Parse(DatabaseURL())
		if err != nil {
			onceErr = err
			return
		}
		name := strings.TrimPrefix(u.Path, "/")
		admin := *u
		admin.Path = "/postgres"
		conn, err := pgx.Connect(ctx, admin.String())
		if err != nil {
			onceErr = err
			return
		}
		var exists bool
		_ = conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name).Scan(&exists)
		if !exists {
			// Test packages run in parallel: losing the CREATE race (42P04 or a 23505 on pg_database) is fine.
			if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil && !strings.Contains(err.Error(), "already exists") && !store.IsUniqueViolation(err) {
				onceErr = err
			}
		}
		_ = conn.Close(ctx)
		if onceErr != nil {
			return
		}
		pool, err := store.OpenPool(ctx, DatabaseURL(), "migrate-test", 2)
		if err != nil {
			onceErr = err
			return
		}
		defer pool.Close()
		onceErr = store.Migrate(ctx, pool)
	})
	return onceErr
}

// Pool returns a migrated pool closed at test cleanup.
func Pool(t testing.TB, size int32) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	if err := Prepare(ctx); err != nil {
		t.Fatalf("prepare db: %v", err)
	}
	p, err := store.OpenPool(ctx, DatabaseURL(), "test", size)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func Redis(t testing.TB) *redis.Client {
	t.Helper()
	r, err := store.OpenRedis(RedisURL(), 64)
	if err != nil {
		t.Fatalf("redis: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}
