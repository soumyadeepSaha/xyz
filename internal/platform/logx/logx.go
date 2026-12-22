// Package logx provides structured JSON logging (log/slog) with correlation ids pulled from the context,
// and ships warn/error lines, plus every line of a sample of requests, to the Redis stream `ops:logs` for the AI
// ops copilot.
package logx

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

const OpsLogStream = "ops:logs"

// FollowedStream holds the lines of one followed request (reqctx.TracePrefix) on their own for an hour, so reading
// them back stays quick however full the shared log is.
func FollowedStream(correlationID string) string { return "ops:followed:" + correlationID }

type ctxHandler struct{ slog.Handler }

func (h ctxHandler) Handle(ctx context.Context, r slog.Record) error {
	if i := reqctx.From(ctx); i != nil {
		r.AddAttrs(slog.String("correlation_id", i.CorrelationID))
		if i.UserID != "" {
			r.AddAttrs(slog.String("user_id", i.UserID))
		}
	}
	return h.Handler.Handle(ctx, r)
}
func (h ctxHandler) WithAttrs(a []slog.Attr) slog.Handler { return ctxHandler{h.Handler.WithAttrs(a)} }
func (h ctxHandler) WithGroup(n string) slog.Handler      { return ctxHandler{h.Handler.WithGroup(n)} }

// shipper buffers selected log lines and XADDs them in batches (best effort, never blocks the caller).
type shipper struct {
	mu     sync.Mutex
	buf    []string
	rdb    *redis.Client
	sample float64
	maxLen int64
}

var ship = &shipper{sample: 0.05}

// EnableShipping turns on log shipping to Redis (called once at startup).
// Redis keeps the newest maxLen lines (about 40 MB per 100,000).
func EnableShipping(rdb *redis.Client, sampleRate float64, maxLen int64) {
	ship.mu.Lock()
	ship.rdb, ship.sample, ship.maxLen = rdb, sampleRate, maxLen
	ship.mu.Unlock()
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		for range t.C {
			ship.flush()
		}
	}()
}

func (s *shipper) offer(line []byte) {
	s.mu.Lock()
	on, sample := s.rdb != nil, s.sample
	s.mu.Unlock()
	if !on {
		return
	}
	l := string(bytes.TrimSpace(line))
	warn := strings.Contains(l, `"level":"WARN"`) || strings.Contains(l, `"level":"ERROR"`)
	http5xx := strings.Contains(l, `"status":5`)
	if !(warn || http5xx || strings.Contains(l, `"ship":true`) || reqctx.Sampled(correlationID(l), sample)) {
		return
	}
	s.mu.Lock()
	s.buf = append(s.buf, l)
	full := len(s.buf) >= 500
	s.mu.Unlock()
	if full {
		go s.flush()
	}
}

// correlationID reads the id out of a JSON log line; a line without one gets a random id of its own.
func correlationID(line string) string {
	const key = `"correlation_id":"`
	if i := strings.Index(line, key); i >= 0 {
		id, _, _ := strings.Cut(line[i+len(key):], `"`)
		return id
	}
	return uuid.NewString()
}

func (s *shipper) flush() {
	s.mu.Lock()
	lines := s.buf
	s.buf = nil
	rdb, maxLen := s.rdb, s.maxLen
	s.mu.Unlock()
	if len(lines) == 0 || rdb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pipe := rdb.Pipeline()
	for _, l := range lines {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: OpsLogStream, MaxLen: maxLen, Approx: true, Values: map[string]any{"l": l}})
		if id := correlationID(l); strings.HasPrefix(id, reqctx.TracePrefix) {
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: FollowedStream(id), MaxLen: 300, Values: map[string]any{"l": l}})
			pipe.Expire(ctx, FollowedStream(id), time.Hour)
		}
	}
	_, _ = pipe.Exec(ctx)
}

// Flush pushes any buffered lines (used on shutdown).
func Flush() { ship.flush() }

type teeWriter struct{}

var (
	outMu  sync.Mutex
	output io.Writer = os.Stdout
)

// SetOutput redirects logs (the MCP server needs stdout for the protocol, so it logs to stderr).
func SetOutput(w io.Writer) {
	outMu.Lock()
	output = w
	outMu.Unlock()
}

func (teeWriter) Write(p []byte) (int, error) {
	ship.offer(p)
	outMu.Lock()
	defer outMu.Unlock()
	return output.Write(p)
}

var level = new(slog.LevelVar)

// utcTime writes timestamps in UTC whatever the host's zone, so logs from every service sort and compare as text.
func utcTime(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.TimeKey {
		a.Value = slog.TimeValue(a.Value.Time().UTC())
	}
	return a
}

// SetLevel sets the global minimum level ("debug", "info", "warn", "error").
func SetLevel(s string) {
	switch strings.ToLower(s) {
	case "debug":
		level.Set(slog.LevelDebug)
	case "warn":
		level.Set(slog.LevelWarn)
	case "error":
		level.Set(slog.LevelError)
	default:
		level.Set(slog.LevelInfo)
	}
}

var base = slog.New(ctxHandler{slog.NewJSONHandler(teeWriter{}, &slog.HandlerOptions{Level: level, ReplaceAttr: utcTime})})

// New returns a logger tagged with the service name.
func New(service string) *slog.Logger { return base.With("service", service) }

// Err is a helper attribute for errors.
func Err(err error) slog.Attr {
	if err == nil {
		return slog.String("err", "")
	}
	return slog.String("err", err.Error())
}
