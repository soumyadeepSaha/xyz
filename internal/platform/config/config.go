// Package config loads all runtime settings from the environment (12-factor).
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Ports struct{ Gateway, Catalog, Inventory, Checkout, Payment, Ops, Notification int }

type URLs struct{ Inventory, Checkout, Catalog, Payment, Ops, Notification, PublicWebhook string }

type Config struct {
	DatabaseURL, RedisURL                string
	JWTSecret, InternalJWTSecret         string
	WebhookSecret                        string
	EvalEnabled, ChaosEnabled            bool
	LogLevel                             string
	Ports                                Ports
	URLs                                 URLs
	Partitions                           int
	StreamKeep                           time.Duration // confirmed events stay in Redis this long
	StreamMaxBehind                      int64         // relays pause while a consumer group is this far behind
	OpsLogMaxLen                         int64         // log lines kept in Redis for the ops copilot
	MaxDeliveries                        int
	LeaseTTL                             time.Duration
	ReservationTTL, HoldGrace            time.Duration
	PerSKUConcurrency, PerSKUQueue       int // reserves of one product running / waiting at once, per instance
	ReserveConcurrency                   int // reserves of all products running at once: the rest of the pool is for paid orders
	CheckoutConcurrency, CheckoutQueue   int // new checkouts running / waiting at once, so that paid orders settle first
	SweepInterval                        time.Duration
	InventoryDBPool                      int32
	CatalogDBPool, NotificationDBPool    int32
	RedisPool                            int
	OpsDBPool                            int32
	DBMaxConns                           int32 // connection budget for this process; 0 = 70% of the server's max_connections
	PaymentTimeout, RecoveryInterval     time.Duration
	PaymentRecheck                       time.Duration // ask the provider about payments with no webhook after this long
	CheckoutDBPool, CheckoutSettleDBPool int32
	PaymentAPIKey                        string
	DeclineRate, DropRate, DuplicateRate float64
	PaymentMinDelay, PaymentMaxDelay     time.Duration
	UserRPS, UserBurst                   float64
	IPRPS, IPBurst                       float64
	FlashAdmitPerSec, FlashAdmitBurst    float64
	MaxInFlight                          int64
	UpstreamTimeout                      time.Duration
	AIFormat, AIBaseURL, AIKey, AIModel  string // optional AI model for the ops copilot; empty = rules only
	AIDailyLimit                         int64
	ScrapeInterval                       time.Duration
	LogSampleRate, HTTPLogSample         float64
	OpsTimezone, OpsToken                string
	ClientIPHeader                       string // header set by a trusted edge proxy (e.g. CF-Connecting-IP); empty = socket address
	RepoURL                              string // linked from the front page
	DemoToken                            string // enables POST /api/eval/incident (fault injection for demos); empty = disabled
	ShipLogs                             bool
	SoldOutCache, CatalogL1TTL           time.Duration
}

func str(k, d string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return d
}

func num(k string, d float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return d
}

func integer(k string, d int) int { return int(num(k, float64(d))) }

func boolean(k string, d bool) bool {
	switch strings.ToLower(os.Getenv(k)) {
	case "1", "true", "yes":
		return true
	case "0", "false", "no":
		return false
	}
	return d
}

func ms(k string, d int) time.Duration { return time.Duration(num(k, float64(d))) * time.Millisecond }
func sec(k string, d int) time.Duration {
	return time.Duration(num(k, float64(d)) * float64(time.Second))
}

// Load reads the environment. Defaults target a single-host dev setup (SERVICE=all).
func Load() Config {
	p := Ports{
		Gateway: integer("PORT_GATEWAY", integer("PORT", 8080)), Catalog: integer("PORT_CATALOG", 8081),
		Inventory: integer("PORT_INVENTORY", 8082), Checkout: integer("PORT_CHECKOUT", 8083),
		Payment: integer("PORT_PAYMENT", 8084), Ops: integer("PORT_OPS", 8085), Notification: integer("PORT_NOTIFICATION", 8086),
	}
	local := func(port int) string { return "http://127.0.0.1:" + strconv.Itoa(port) }
	return Config{
		DatabaseURL:       str("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/blinkut"),
		RedisURL:          str("REDIS_URL", "redis://localhost:6379/0"),
		JWTSecret:         str("JWT_SECRET", "dev-user-jwt-secret-change-me"),
		InternalJWTSecret: str("INTERNAL_JWT_SECRET", "dev-internal-secret-change-me"),
		WebhookSecret:     str("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
		EvalEnabled:       boolean("EVAL_ENABLED", false),
		ChaosEnabled:      boolean("CHAOS_ENABLED", true),
		LogLevel:          str("LOG_LEVEL", "info"),
		Ports:             p,
		URLs: URLs{
			Inventory: str("INVENTORY_URL", local(p.Inventory)), Checkout: str("CHECKOUT_URL", local(p.Checkout)),
			Catalog: str("CATALOG_URL", local(p.Catalog)), Payment: str("PAYMENT_URL", local(p.Payment)),
			Ops: str("OPS_URL", local(p.Ops)), Notification: str("NOTIFICATION_URL", local(p.Notification)),
			PublicWebhook: str("PUBLIC_WEBHOOK_URL", local(p.Gateway)+"/api/payments/webhook"),
		},
		Partitions:           integer("EVENT_PARTITIONS", 16),
		StreamKeep:           sec("STREAM_KEEP_SEC", 60),
		StreamMaxBehind:      int64(integer("STREAM_MAX_BEHIND", 100_000)),
		OpsLogMaxLen:         int64(integer("OPS_LOG_MAXLEN", 100_000)),
		MaxDeliveries:        integer("CONSUMER_MAX_DELIVERIES", 5),
		LeaseTTL:             ms("PARTITION_LEASE_MS", 5000),
		ReservationTTL:       sec("RESERVATION_TTL_SEC", 120),
		HoldGrace:            sec("HOLD_GRACE_SEC", 60),
		PerSKUConcurrency:    integer("PER_SKU_CONCURRENCY", 16),
		PerSKUQueue:          integer("PER_SKU_QUEUE", 400),
		ReserveConcurrency:   integer("RESERVE_CONCURRENCY", 24),
		CheckoutConcurrency:  integer("CHECKOUT_CONCURRENCY", 16),
		CheckoutQueue:        integer("CHECKOUT_QUEUE", 400),
		SweepInterval:        ms("SWEEP_INTERVAL_MS", 1000),
		InventoryDBPool:      int32(integer("INVENTORY_DB_POOL", 40)),
		RedisPool:            integer("REDIS_POOL", 256),
		CatalogDBPool:        int32(integer("CATALOG_DB_POOL", 20)),
		NotificationDBPool:   int32(integer("NOTIFICATION_DB_POOL", 10)),
		OpsDBPool:            int32(integer("OPS_DB_POOL", 5)),
		DBMaxConns:           int32(integer("DB_MAX_CONNS", 0)),
		PaymentTimeout:       sec("PAYMENT_TIMEOUT_SEC", 45),
		PaymentRecheck:       ms("PAYMENT_RECHECK_MS", 8000),
		RecoveryInterval:     ms("RECOVERY_INTERVAL_MS", 2000),
		CheckoutDBPool:       int32(integer("CHECKOUT_DB_POOL", 40)),
		CheckoutSettleDBPool: int32(integer("CHECKOUT_SETTLE_DB_POOL", 30)),
		PaymentAPIKey:        str("PAYMENT_API_KEY", "sk_test_blinkut"),
		DeclineRate:          num("PAYMENT_DECLINE_RATE", 0),
		DropRate:             num("PAYMENT_DROP_RATE", 0.1),
		DuplicateRate:        num("PAYMENT_DUPLICATE_RATE", 0.1),
		PaymentMinDelay:      ms("PAYMENT_MIN_DELAY_MS", 200),
		PaymentMaxDelay:      ms("PAYMENT_MAX_DELAY_MS", 2500),
		UserRPS:              num("USER_RATE_PER_SEC", 10),
		UserBurst:            num("USER_BURST", 20),
		IPRPS:                num("IP_RATE_PER_SEC", 2000),
		IPBurst:              num("IP_BURST", 4000),
		FlashAdmitPerSec:     num("FLASH_ADMIT_PER_SEC", 800),
		FlashAdmitBurst:      num("FLASH_ADMIT_BURST", 1600),
		MaxInFlight:          int64(integer("GATEWAY_MAX_INFLIGHT", 2000)),
		UpstreamTimeout:      ms("UPSTREAM_TIMEOUT_MS", 3000),
		AIFormat:             str("AI_API_FORMAT", "openai"),
		AIBaseURL:            str("AI_BASE_URL", ""),
		AIKey:                str("AI_API_KEY", ""),
		AIModel:              str("AI_MODEL", ""),
		AIDailyLimit:         int64(integer("AI_DAILY_LIMIT", 200)),
		ScrapeInterval:       ms("OPS_SCRAPE_INTERVAL_MS", 5000),
		LogSampleRate:        num("OPS_LOG_SAMPLE_RATE", 0.05),
		HTTPLogSample:        num("LOG_HTTP_SAMPLE", 0.02),
		OpsTimezone:          str("OPS_TIMEZONE", "Asia/Kolkata"),
		OpsToken:             str("OPS_TOKEN", ""),
		ClientIPHeader:       str("CLIENT_IP_HEADER", ""),
		DemoToken:            str("DEMO_TOKEN", ""),
		RepoURL:              str("REPO_URL", "https://github.com/soumyadeepSaha/xyz"),
		ShipLogs:             boolean("OPS_LOG_SHIP", true),
		SoldOutCache:         ms("SOLD_OUT_CACHE_MS", 150),
		CatalogL1TTL:         ms("CATALOG_L1_TTL_MS", 250),
	}
}
