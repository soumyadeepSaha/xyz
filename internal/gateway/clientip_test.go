package gateway

import (
	"net/http/httptest"
	"testing"
)

func TestClientIPIgnoresSpoofableHeaders(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "203.0.113.9:5555"
	r.Header.Set("X-Forwarded-For", "1.2.3.4")
	r.Header.Set("CF-Connecting-IP", "198.51.100.7")
	s := &Service{}
	if ip := s.clientIP(r); ip != "203.0.113.9" {
		t.Fatalf("a caller-supplied header was trusted: %s", ip)
	}
	s.cfg.ClientIPHeader = "CF-Connecting-IP"
	if ip := s.clientIP(r); ip != "198.51.100.7" {
		t.Fatalf("configured edge header ignored: %s", ip)
	}
	r.Header.Set("CF-Connecting-IP", "not-an-ip")
	if ip := s.clientIP(r); ip != "203.0.113.9" {
		t.Fatalf("garbage accepted: %s", ip)
	}
}
