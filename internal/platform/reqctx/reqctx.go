// Package reqctx carries the correlation id and caller identity through context.Context.
package reqctx

import (
	"context"
	"hash/fnv"
	"math"
	"strings"

	"github.com/google/uuid"
)

type key struct{}

// Info is the request-scoped identity propagated across services and into events.
type Info struct {
	CorrelationID string
	UserID        string
	Caller        string // service that called us (internal JWT subject)
}

func With(ctx context.Context, i Info) context.Context {
	if i.CorrelationID == "" {
		i.CorrelationID = uuid.NewString()
	}
	return context.WithValue(ctx, key{}, &i)
}

func From(ctx context.Context) *Info {
	if v, ok := ctx.Value(key{}).(*Info); ok {
		return v
	}
	return nil
}

func CorrelationID(ctx context.Context) string {
	if i := From(ctx); i != nil {
		return i.CorrelationID
	}
	return ""
}

func UserID(ctx context.Context) string {
	if i := From(ctx); i != nil {
		return i.UserID
	}
	return ""
}

// WithUser returns a copy of the context with the user id set (keeps the correlation id).
func WithUser(ctx context.Context, userID string) context.Context {
	i := Info{}
	if cur := From(ctx); cur != nil {
		i = *cur
	}
	i.UserID = userID
	return With(ctx, i)
}

// TracePrefix marks a correlation id whose whole journey is always logged. The gateway limits who may use it.
const TracePrefix = "trace-"

// Sampled decides from the correlation id alone whether a request's routine log lines are kept. Every service
// therefore makes the same choice, and a kept request can be followed from the gateway to the notification.
func Sampled(correlationID string, rate float64) bool {
	if strings.HasPrefix(correlationID, TracePrefix) {
		return true
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(correlationID))
	return float64(h.Sum32())/math.MaxUint32 < rate
}
