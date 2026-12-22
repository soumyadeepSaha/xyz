package gateway

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
)

// ready answers 200 once every service a buyer needs is answering, and until then 503 with the names of those that
// are not. /health only says that the gateway itself runs. Wait for /ready after a deployment, before sending traffic;
// do not restart the gateway over it, because a checkout that is down does not get better from that.
func (s *Service) ready(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	u := s.cfg.URLs
	var mu sync.Mutex
	var wg sync.WaitGroup
	waiting := []string{}
	for name, base := range map[string]string{"inventory": u.Inventory, "checkout": u.Checkout, "catalog": u.Catalog, "payment-provider": u.Payment, "ops-copilot": u.Ops} {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(ctx, "GET", base+"/health", nil)
			if err == nil {
				var res *http.Response
				if res, err = http.DefaultClient.Do(req); err == nil {
					res.Body.Close()
					if res.StatusCode == 200 {
						return
					}
				}
			}
			mu.Lock()
			waiting = append(waiting, name)
			mu.Unlock()
		})
	}
	wg.Wait()
	if len(waiting) == 0 {
		return httpx.JSON(w, 200, map[string]any{"status": "ready"})
	}
	slices.Sort(waiting)
	w.Header().Set("Retry-After", "2")
	return httpx.JSON(w, 503, map[string]any{"status": "starting", "waiting_for": waiting})
}
