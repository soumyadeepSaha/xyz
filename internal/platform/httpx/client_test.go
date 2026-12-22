package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
