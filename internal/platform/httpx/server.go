// Package httpx is the shared HTTP kit: a router with correlation ids, RED metrics, sampled access logs,
// a uniform error envelope, raw-body capture (for signed webhooks), panic recovery, health/metrics endpoints
// and mandatory internal service authentication; plus a resilient service-to-service client.
package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/metrics"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// Handler is an http handler that returns an error; *apperr.Error values become typed responses.
type Handler func(w http.ResponseWriter, r *http.Request) error

// Middleware runs before a handler (after correlation/auth) and may reject the request.
type Middleware func(r *http.Request) error

type Server struct {
	Name         string
	Log          *slog.Logger
	Metrics      *metrics.Registry
	Auth         *auth.Authority
	InternalAuth bool
	LogSample    float64
	BodyLimit    int64
	Before       []Middleware
	AllowTrace   func(r *http.Request, id string) bool // may this caller have a request followed (reqctx.TracePrefix)? nil = yes
	mux          *http.ServeMux
	srv          *http.Server
}

type bodyKey struct{}

func NewServer(name string, log *slog.Logger, m *metrics.Registry, a *auth.Authority, internalAuth bool) *Server {
	s := &Server{Name: name, Log: log, Metrics: m, Auth: a, InternalAuth: internalAuth, LogSample: 0.02, BodyLimit: 256 << 10, mux: http.NewServeMux()}
	s.Handle("GET /health", func(w http.ResponseWriter, r *http.Request) error {
		return JSON(w, 200, map[string]string{"status": "ok", "service": name})
	}, Public(), NoTelemetry())
	s.mux.Handle("GET /metrics", m.Handler())
	return s
}

type routeOpts struct{ public, noTelemetry bool }

type Opt func(*routeOpts)

// Public skips internal service authentication for the route.
func Public() Opt { return func(o *routeOpts) { o.public = true } }

// NoTelemetry skips metrics and access logs (health checks).
func NoTelemetry() Opt { return func(o *routeOpts) { o.noTelemetry = true } }

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(c int) { w.status = c; w.ResponseWriter.WriteHeader(c) }
func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = 200
	}
	return w.ResponseWriter.Write(b)
}

// Handle registers pattern ("METHOD /path/{param}") with all cross-cutting concerns applied.
func (s *Server) Handle(pattern string, h Handler, opts ...Opt) {
	var o routeOpts
	for _, f := range opts {
		f(&o)
	}
	method, route, _ := strings.Cut(pattern, " ")
	s.mux.HandleFunc(pattern, func(rw http.ResponseWriter, r *http.Request) {
		start := time.Now()
		cid := r.Header.Get("X-Correlation-Id")
		if !validID(cid) { // missing, or something a caller should not be able to write into our logs and events
			cid = uuid.NewString()
		}
		if strings.HasPrefix(cid, reqctx.TracePrefix) && s.AllowTrace != nil && !s.AllowTrace(r, cid) {
			cid = uuid.NewString()
		}
		ctx := reqctx.With(r.Context(), reqctx.Info{CorrelationID: cid})
		w := &statusWriter{ResponseWriter: rw}
		w.Header().Set("X-Correlation-Id", cid)
		r = r.WithContext(ctx)
		err := s.serve(w, r, h, o)
		if err != nil {
			s.writeError(w, r, err)
		}
		if o.noTelemetry {
			return
		}
		status := w.status
		if status == 0 {
			status = 200
		}
		dur := time.Since(start)
		s.Metrics.HTTPRequests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
		s.Metrics.HTTPDuration.WithLabelValues(method, route, fmt.Sprintf("%dxx", status/100)).Observe(dur.Seconds())
		// 5xx and unexpected 4xx always logged; expected outcomes (2xx/404/409/429) sampled by whole request.
		expected := status < 400 || status == 404 || status == 409 || status == 429
		if !expected || reqctx.Sampled(cid, s.LogSample) {
			lvl := slog.LevelInfo
			if status >= 500 {
				lvl = slog.LevelError
			} else if !expected {
				lvl = slog.LevelWarn
			}
			s.Log.Log(r.Context(), lvl, "request completed", "kind", "http", "method", method, "route", route, "status", status, "duration_ms", dur.Milliseconds())
		}
	})
}

// validID accepts ids such as UUIDs and "evt_1": up to 100 letters, digits, "-", "_", "." or ":".
func validID(id string) bool {
	if id == "" || len(id) > 100 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-_.:", c)) {
			return false
		}
	}
	return true
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, h Handler, o routeOpts) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v", p)
		}
	}()
	if r.Body != nil && r.Method != http.MethodGet {
		b, rerr := io.ReadAll(http.MaxBytesReader(w, r.Body, s.BodyLimit))
		if rerr != nil {
			return apperr.New(413, "body_too_large", rerr.Error())
		}
		*r = *r.WithContext(context.WithValue(r.Context(), bodyKey{}, b))
	}
	if s.InternalAuth && !o.public {
		tok := r.Header.Get("X-Internal-Token")
		if tok == "" {
			return apperr.New(401, "missing_internal_token", "service token required")
		}
		c, verr := s.Auth.VerifyService(tok, s.Name)
		if verr != nil {
			return apperr.New(401, "invalid_internal_token", "service token invalid")
		}
		info := *reqctx.From(r.Context())
		info.UserID, info.Caller = c.UserID, c.Service
		*r = *r.WithContext(reqctx.With(r.Context(), info))
	}
	for _, m := range s.Before {
		if err := m(r); err != nil {
			return err
		}
	}
	return h(w, r)
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var ae *apperr.Error
	if !errors.As(err, &ae) {
		s.Log.ErrorContext(r.Context(), "unhandled error", "kind", "unhandled", "err", err.Error())
		ae = apperr.New(500, "internal_error", "unexpected error; the logs explain it under this correlation_id")
	}
	for k, v := range ae.Headers {
		w.Header().Set(k, v)
	}
	_ = JSON(w, ae.Status, map[string]any{"error": ae.Code, "message": ae.Message, "details": ae.Details, "correlation_id": reqctx.CorrelationID(r.Context())})
}

// Body returns the captured raw request body.
func Body(r *http.Request) []byte {
	b, _ := r.Context().Value(bodyKey{}).([]byte)
	return b
}

// Decode parses the JSON body into v (empty body leaves v untouched).
func Decode(r *http.Request, v any) error {
	b := Body(r)
	if len(b) == 0 {
		return nil
	}
	if err := json.Unmarshal(b, v); err != nil {
		return apperr.New(400, "invalid_json", "body is not valid JSON")
	}
	return nil
}

func JSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(v)
}

func (s *Server) Mux() *http.ServeMux { return s.mux }

// Listen serves until Shutdown.
func (s *Server) Listen(port int) error {
	s.srv = &http.Server{
		Addr: ":" + strconv.Itoa(port), Handler: s.mux,
		ReadHeaderTimeout: 15 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 75 * time.Second, IdleTimeout: 90 * time.Second,
	}
	s.Log.Info("listening", "port", port)
	if err := s.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}
