package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// Breaker is a rolling-window circuit breaker: threshold failures within window opens it for cool.
type Breaker struct {
	mu        sync.Mutex
	failures  []time.Time
	openUntil time.Time
	threshold int
	window    time.Duration
	cool      time.Duration
}

func NewBreaker() *Breaker {
	return &Breaker{threshold: 20, window: 5 * time.Second, cool: 3 * time.Second}
}

func (b *Breaker) Open() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return time.Now().Before(b.openUntil)
}

func (b *Breaker) Success() {
	b.mu.Lock()
	b.failures = b.failures[:0]
	b.mu.Unlock()
}

// Failure records a failure; returns true if this failure opened the circuit.
func (b *Breaker) Failure() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	keep := b.failures[:0]
	for _, t := range b.failures {
		if now.Sub(t) < b.window {
			keep = append(keep, t)
		}
	}
	b.failures = append(keep, now)
	if len(b.failures) >= b.threshold && now.After(b.openUntil) {
		b.openUntil = now.Add(b.cool)
		b.failures = b.failures[:0]
		return true
	}
	return false
}

// UpstreamError is a transport-level failure talking to another service.
type UpstreamError struct {
	Target string
	Reason string // timeout | circuit_open | connect | canceled | upstream_5xx
	Err    error
}

func (e *UpstreamError) Error() string { return fmt.Sprintf("%s: %s: %v", e.Target, e.Reason, e.Err) }

type Result struct {
	Status int
	Body   []byte
	Header http.Header
}

func (r *Result) Decode(v any) error { return json.Unmarshal(r.Body, v) }

type CallOpts struct {
	UserID  string
	Timeout time.Duration
	Headers map[string]string
	RawBody []byte
	// Once: never send this request a second time, not even when the copy that got it died before answering.
	Once bool
	// Lane isolates connection pools: e.g. slow payment webhooks use their own sockets so they
	// can never exhaust the connections new checkouts need (bulkhead).
	Lane string
}

// Client calls other services with a minted internal JWT, propagated correlation id, timeout,
// per-(target, lane) connection pools and a circuit breaker per target.
type Client struct {
	Caller   string
	Auth     *auth.Authority
	URLs     map[string]string
	Log      *slog.Logger
	Upstream *prometheus.HistogramVec // optional: client-side latency per target

	mu       sync.Mutex
	clients  map[string]*http.Client
	breakers map[string]*Breaker
}

func NewClient(caller string, a *auth.Authority, urls map[string]string, log *slog.Logger) *Client {
	return &Client{Caller: caller, Auth: a, URLs: urls, Log: log, clients: map[string]*http.Client{}, breakers: map[string]*Breaker{}}
}

func (c *Client) Breaker(target string) *Breaker {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.breakers[target]
	if !ok {
		b = NewBreaker()
		c.breakers[target] = b
	}
	return b
}

func (c *Client) httpClient(target, lane string) *http.Client {
	k := target + ":" + lane
	c.mu.Lock()
	defer c.mu.Unlock()
	hc, ok := c.clients[k]
	if !ok {
		conns := 2048 // more than the gateway lets in at once, so nobody waits for a socket while the clock runs
		if lane != "" {
			conns = 128
		}
		hc = &http.Client{Transport: &http.Transport{
			DialContext:  dialAny,
			MaxIdleConns: conns, MaxIdleConnsPerHost: conns, MaxConnsPerHost: conns,
			IdleConnTimeout: 30 * time.Second,
		}}
		c.clients[k] = hc
	}
	return hc
}

func (c *Client) Call(ctx context.Context, target, method, path string, body any, o CallOpts) (*Result, error) {
	base, ok := c.URLs[target]
	if !ok {
		return nil, fmt.Errorf("unknown target %q", target)
	}
	// Each lane has its own breaker as well as its own sockets: trouble settling webhooks must not refuse new checkouts.
	brKey := target
	if o.Lane != "" {
		brKey += ":" + o.Lane
	}
	br := c.Breaker(brKey)
	if br.Open() {
		return nil, &UpstreamError{Target: target, Reason: "circuit_open", Err: errors.New("circuit open")}
	}
	userID := o.UserID
	if userID == "" {
		userID = reqctx.UserID(ctx)
	}
	tok, err := c.Auth.IssueService(c.Caller, target, userID)
	if err != nil {
		return nil, err
	}
	payload := o.RawBody
	if payload == nil && body != nil {
		if payload, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	timeout := o.Timeout
	if timeout == 0 {
		timeout = 3 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cid := reqctx.CorrelationID(ctx)
	if cid == "" {
		cid = uuid.NewString()
	}
	send := func() (*Result, error) {
		req, err := http.NewRequestWithContext(cctx, method, base+path, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Token", tok)
		req.Header.Set("X-Correlation-Id", cid)
		for k, v := range o.Headers {
			req.Header.Set(k, v)
		}
		resp, err := c.httpClient(target, o.Lane).Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		return &Result{Status: resp.StatusCode, Body: b, Header: resp.Header}, nil
	}
	start := time.Now()
	res, err := send()
	if err != nil && connectionBroke(err) && !o.Once && cctx.Err() == nil {
		// The copy we were talking to died. Every internal call can safely be repeated (orders, keys and event ids
		// make repeats harmless), so ask another copy before anybody notices.
		select {
		case <-cctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
		c.observe(target, "retried", start)
		res, err = send()
	}
	if err != nil && ctx.Err() != nil {
		// Our caller hung up (or its own deadline passed). That says nothing about the target's health, so it
		// must not open the breaker for everyone else.
		c.observe(target, "canceled", start)
		return nil, &UpstreamError{Target: target, Reason: "canceled", Err: err}
	}
	if err != nil {
		c.observe(target, "error", start)
		if br.Failure() && c.Log != nil {
			c.Log.ErrorContext(ctx, "circuit opened", "event", "circuit_open", "target", target)
		}
		reason := "connect"
		if errors.Is(err, context.DeadlineExceeded) || isTimeout(err) {
			reason = "timeout"
		}
		return nil, &UpstreamError{Target: target, Reason: reason, Err: err}
	}
	c.observe(target, fmt.Sprintf("%dxx", res.Status/100), start)
	if res.Status >= 500 {
		if br.Failure() && c.Log != nil {
			c.Log.ErrorContext(ctx, "circuit opened", "event", "circuit_open", "target", target)
		}
	} else {
		br.Success()
	}
	return res, nil
}

// dialAny tries each address of a service for a moment. When a copy has just died, its address can still be listed;
// with a single long timeout that dead address would use up all the time and the healthy copy would never be asked.
// The last address gets all the time the request has left: with nobody else to ask, giving up early gains nothing.
func dialAny(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupHost(ctx, host)
	if err != nil {
		return nil, err
	}
	d := net.Dialer{Timeout: 400 * time.Millisecond, KeepAlive: 30 * time.Second}
	for i, ip := range ips {
		if i == len(ips)-1 {
			d.Timeout = 0
		}
		var conn net.Conn
		if conn, err = d.DialContext(ctx, network, net.JoinHostPort(ip, port)); err == nil {
			return conn, nil
		}
	}
	return nil, err
}

// connectionBroke: the other side vanished, as opposed to being slow.
func connectionBroke(err error) bool {
	var op *net.OpError
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.As(err, &op) && op.Op == "dial"
}

func (c *Client) observe(target, class string, start time.Time) {
	if c.Upstream != nil {
		c.Upstream.WithLabelValues(target, class).Observe(time.Since(start).Seconds())
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Forward writes an upstream result to the client, keeping the headers that matter to callers.
func Forward(w http.ResponseWriter, r *Result, statusOverride map[int]int) error {
	for _, h := range []string{"Retry-After", "X-Waiting-Room-Position", "X-Cache", "Idempotent-Replayed"} {
		if v := r.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	st := r.Status
	if to, ok := statusOverride[st]; ok {
		st = to
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(st)
	_, err := w.Write(r.Body)
	return err
}
