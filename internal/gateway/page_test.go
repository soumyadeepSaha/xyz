package gateway

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/soumyadeepSaha/xyz/internal/platform/auth"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
)

func get(t *testing.T, cfg config.Config, path, accept string) *httptest.ResponseRecorder {
	t.Helper()
	s := New(cfg, redis.NewClient(&redis.Options{Addr: "localhost:1"}), auth.New("a", "b")) // the page needs no Redis
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Accept", accept)
	w := httptest.NewRecorder()
	s.server.Mux().ServeHTTP(w, r)
	return w
}

func TestFrontPage(t *testing.T) {
	const browser = "text/html,application/xhtml+xml,*/*;q=0.8"
	cfg := config.Config{OpsTimezone: "Asia/Kolkata", RepoURL: "https://example.com/repo", EvalEnabled: true, DemoToken: "secret"}
	w := get(t, cfg, "/", browser)
	page := w.Body.String()
	for _, want := range []string{`data-demo="on"`, `data-incident="on"`, `data-zone="Asia/Kolkata"`, `href="https://example.com/repo"`} {
		if !strings.Contains(page, want) {
			t.Errorf("page lacks %s", want)
		}
	}
	if strings.Contains(page, "{{") || strings.Contains(page, "secret") {
		t.Error("the page has an unfilled placeholder, or gives the demo token away")
	}
	if csp := w.Header().Get("Content-Security-Policy"); !strings.HasPrefix(csp, "default-src 'self'") {
		t.Errorf("content security policy %q", csp)
	}
	if off := get(t, config.Config{DemoToken: "secret"}, "/", browser).Body.String(); !strings.Contains(off, `data-demo="off" data-incident="off"`) {
		t.Error("without EVAL_ENABLED the demo must be off")
	}
	if ct := get(t, cfg, "/", "*/*").Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("scripts get %s, want JSON", ct)
	}
	for path, want := range map[string]int{"/assets/app.js": 200, "/assets/app.css": 200, "/assets/mukta-400.woff2": 200, "/assets/index.html": 404, "/assets/..%2Fservice.go": 404, "/assets/nope": 404} {
		if got := get(t, cfg, path, "*/*").Code; got != want {
			t.Errorf("%s answered %d, want %d", path, got, want)
		}
	}
}
