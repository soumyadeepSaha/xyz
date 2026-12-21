// Package reqctx carries the correlation id and caller identity through context.Context.
package reqctx

import (
	"context"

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
