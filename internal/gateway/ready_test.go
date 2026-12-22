package gateway

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/soumyadeepSaha/xyz/internal/platform/config"
)

func TestReadyWaitsForEveryService(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	defer up.Close()
	down := httptest.NewServer(nil)
	down.Close()
	s := &Service{cfg: config.Config{URLs: config.URLs{Inventory: up.URL, Checkout: down.URL, Catalog: up.URL, Payment: up.URL, Ops: up.URL}}}
	ask := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		if err := s.ready(w, httptest.NewRequest("GET", "/ready", nil)); err != nil {
			t.Fatal(err)
		}
		return w
	}
	if w := ask(); w.Code != 503 || !strings.Contains(w.Body.String(), `["checkout"]`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	s.cfg.URLs.Checkout = up.URL
	if w := ask(); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}
