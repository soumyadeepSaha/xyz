package httpx

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
)

func slowServer(t *testing.T) *Client {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)
	return NewClient("test", auth.New("a", "b"), map[string]string{"checkout": srv.URL}, nil)
}

func TestCallersHangingUpDoNotOpenTheBreaker(t *testing.T) {
	c := slowServer(t)
	for i := 0; i < 40; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, err := c.Call(ctx, "checkout", "POST", "/x", nil, CallOpts{})
		cancel()
		var ue *UpstreamError
		if !errors.As(err, &ue) || ue.Reason != "canceled" {
			t.Fatalf("want canceled, got %v", err)
		}
	}
	if c.Breaker("checkout").Open() {
		t.Fatal("callers hanging up opened the breaker")
	}
}

func TestSlowTargetOpensOnlyItsOwnLane(t *testing.T) {
	c := slowServer(t)
	for i := 0; i < 40; i++ {
		_, _ = c.Call(context.Background(), "checkout", "POST", "/x", nil, CallOpts{Timeout: 5 * time.Millisecond, Lane: "webhook"})
	}
	if !c.Breaker("checkout:webhook").Open() {
		t.Fatal("a target that keeps timing out must open its breaker")
	}
	if c.Breaker("checkout").Open() {
		t.Fatal("webhook trouble refused new checkouts")
	}
}

func TestCallIsRepeatedWhenTheCopyDies(t *testing.T) {
	var asked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1)%2 == 1 { // every first attempt: the process dies before it answers
			conn, _, _ := w.(http.Hijacker).Hijack()
			_ = conn.Close()
			return
		}
		b, _ := io.ReadAll(r.Body)
		_, _ = w.Write(b)
	}))
	t.Cleanup(srv.Close)
	c := NewClient("test", auth.New("a", "b"), map[string]string{"inventory": srv.URL}, nil)
	r, err := c.Call(context.Background(), "inventory", "POST", "/x", map[string]int{"qty": 1}, CallOpts{})
	if err != nil || r.Status != 200 || string(r.Body) != `{"qty":1}` || asked.Load() != 2 {
		t.Fatalf("got %+v, %v after %d attempts; want the second copy's answer to the same body", r, err, asked.Load())
	}
	if _, err := c.Call(context.Background(), "inventory", "POST", "/x", nil, CallOpts{Once: true}); err == nil || asked.Load() != 3 {
		t.Fatalf("a call marked Once was sent %d times, err %v", asked.Load()-2, err)
	}
}

func TestDialAnySkipsADeadAddress(t *testing.T) {
	ips, _ := net.LookupHost("localhost")
	if len(ips) < 2 {
		t.Skip("localhost has a single address here")
	}
	for _, ip := range ips { // one address answers, the other refuses
		l, err := net.Listen("tcp", net.JoinHostPort(ip, "0"))
		if err != nil {
			continue
		}
		_, port, _ := net.SplitHostPort(l.Addr().String())
		conn, err := dialAny(context.Background(), "tcp", "localhost:"+port)
		if err != nil {
			t.Errorf("only %s listens: %v", ip, err)
		} else {
			_ = conn.Close()
		}
		_ = l.Close()
	}
}
