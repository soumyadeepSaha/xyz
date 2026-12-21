package webhook

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

const secret = "whsec_aiopen_r2_test"

func TestSignVerifyRoundTrip(t *testing.T) {
	body := []byte(`{"id":"evt_1"}`)
	at := time.Unix(1700000000, 0)
	h := Sign(secret, body, at)
	if !regexp.MustCompile(`^t=1700000000,v1=[0-9a-f]{64}$`).MatchString(h) {
		t.Fatalf("bad header format: %s", h)
	}
	if ok, why := Verify(secret, body, h, 5*time.Minute, at.Add(100*time.Second)); !ok {
		t.Fatalf("expected ok, got %s", why)
	}
}

func TestVerifyRejects(t *testing.T) {
	body := []byte(`{"id":"evt_1"}`)
	at := time.Unix(1700000000, 0)
	h := Sign(secret, body, at)
	cases := map[string]struct {
		body   []byte
		header string
		secret string
		now    time.Time
		reason string
	}{
		"tampered":  {append(body, ' '), h, secret, at, "signature_mismatch"},
		"secret":    {body, h, "other", at, "signature_mismatch"},
		"no ts":     {body, "v1=abc", secret, at, "missing_timestamp"},
		"stale":     {body, h, secret, at.Add(time.Hour), "timestamp_out_of_tolerance"},
		"no header": {body, "", secret, at, "missing_signature"},
	}
	for name, c := range cases {
		if ok, why := Verify(c.secret, c.body, c.header, 5*time.Minute, c.now); ok || why != c.reason {
			t.Errorf("%s: ok=%v reason=%s want %s", name, ok, why, c.reason)
		}
	}
}

func TestVerifyAcceptsRotatedSecrets(t *testing.T) {
	body := []byte("x")
	at := time.Unix(1700000000, 0)
	good := strings.Split(Sign(secret, body, at), ",")[1]
	h := "t=1700000000,v1=" + strings.Repeat("a", 64) + "," + good
	if ok, why := Verify(secret, body, h, 5*time.Minute, at); !ok {
		t.Fatal(why)
	}
}
