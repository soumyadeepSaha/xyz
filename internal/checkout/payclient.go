package checkout

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
	"github.com/soumyadeepSaha/xyz/internal/platform/reqctx"
)

// ProviderPayment is the payment provider's view of a payment.
type ProviderPayment struct {
	ID            string `json:"id"`
	OrderID       string `json:"order_id"`
	AmountPaise   int    `json:"amount_paise"`
	Status        string `json:"status"`
	FailureReason string `json:"failure_reason"`
}

// PayClient talks to the (mock) payment provider: API-key auth, idempotency keys, timeouts, circuit breaker.
type PayClient struct {
	BaseURL, APIKey string
	HC              *http.Client
	Breaker         *httpx.Breaker
}

type payResp struct {
	Status int
	Body   []byte
}

func (p *PayClient) do(ctx context.Context, method, path string, body any, idemKey string) (*payResp, error) {
	if p.Breaker.Open() {
		return nil, &httpx.UpstreamError{Target: "payment-provider", Reason: "circuit_open", Err: errors.New("circuit open")}
	}
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, p.BaseURL+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.APIKey)
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	if cid := reqctx.CorrelationID(ctx); cid != "" {
		req.Header.Set("X-Correlation-Id", cid)
	}
	resp, err := p.HC.Do(req)
	if err != nil {
		p.Breaker.Failure()
		reason := "connect"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		return nil, &httpx.UpstreamError{Target: "payment-provider", Reason: reason, Err: err}
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 500 {
		p.Breaker.Failure()
		return nil, &httpx.UpstreamError{Target: "payment-provider", Reason: "upstream_5xx", Err: fmt.Errorf("payment provider %d: %s", resp.StatusCode, string(b))}
	}
	p.Breaker.Success()
	return &payResp{Status: resp.StatusCode, Body: b}, nil
}
