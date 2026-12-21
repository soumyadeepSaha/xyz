// Package apperr defines the uniform error envelope returned by every service.
package apperr

import (
	"fmt"
	"math"
	"strconv"
)

type Error struct {
	Status  int               `json:"-"`
	Code    string            `json:"error"`
	Message string            `json:"message"`
	Details any               `json:"details,omitempty"`
	Headers map[string]string `json:"-"`
}

func (e *Error) Error() string { return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Message) }

func New(status int, code, msg string) *Error {
	return &Error{Status: status, Code: code, Message: msg}
}

func (e *Error) WithDetails(d any) *Error { e.Details = d; return e }

func BadRequest(msg string) *Error     { return New(400, "bad_request", msg) }
func Unauthorized(msg string) *Error   { return New(401, "unauthorized", msg) }
func Forbidden(msg string) *Error      { return New(403, "forbidden", msg) }
func NotFound(msg string) *Error       { return New(404, "not_found", msg) }
func Conflict(code, msg string) *Error { return New(409, code, msg) }

func retryAfter(sec float64) string {
	return strconv.Itoa(int(math.Max(1, math.Ceil(sec))))
}

// TooMany is the load-shedding response: 429 + Retry-After.
func TooMany(retrySec float64, code string) *Error {
	e := New(429, code, "too many requests, retry later")
	e.Headers = map[string]string{"Retry-After": retryAfter(retrySec)}
	return e
}

func Unavailable(code string, retrySec float64) *Error {
	e := New(503, code, "temporarily unavailable")
	e.Headers = map[string]string{"Retry-After": retryAfter(retrySec)}
	return e
}
