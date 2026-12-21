// Package webhook implements the payment webhook signature:
//
//	X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
//
// Multiple v1 values are accepted (secret rotation); the timestamp tolerance blocks replays.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func mac(secret string, t int64, body []byte) string {
	h := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(h, "%d.", t)
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// Sign returns the X-Signature header value for body at time t.
func Sign(secret string, body []byte, t time.Time) string {
	ts := t.Unix()
	return fmt.Sprintf("t=%d,v1=%s", ts, mac(secret, ts, body))
}

// Verify checks a header against the raw body. reason is empty when ok.
func Verify(secret string, body []byte, header string, tolerance time.Duration, now time.Time) (ok bool, reason string) {
	if header == "" {
		return false, "missing_signature"
	}
	var ts int64
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			continue
		}
		switch k {
		case "t":
			ts, _ = strconv.ParseInt(v, 10, 64)
		case "v1":
			if v != "" {
				sigs = append(sigs, v)
			}
		}
	}
	if ts == 0 {
		return false, "missing_timestamp"
	}
	if len(sigs) == 0 {
		return false, "missing_v1"
	}
	if d := now.Sub(time.Unix(ts, 0)); d > tolerance || d < -tolerance {
		return false, "timestamp_out_of_tolerance"
	}
	want := []byte(mac(secret, ts, body))
	for _, s := range sigs {
		if hmac.Equal([]byte(s), want) {
			return true, ""
		}
	}
	return false, "signature_mismatch"
}
