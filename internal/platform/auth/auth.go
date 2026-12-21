// Package auth implements the two trust zones:
//   - client -> gateway: user JWT (HS256, typ=user), verified at the edge;
//   - service -> service: 60 s internal JWT (typ=svc, aud=<target service>) carrying the user id.
//
// Services reject requests without a valid internal token, so a user token alone cannot reach them.
package auth

import (
	"errors"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const issuer = "blinkut-gateway"

type UserClaims struct {
	Role string `json:"role"`
	Typ  string `json:"typ"`
	jwt.RegisteredClaims
}

type ServiceClaims struct {
	Typ string `json:"typ"`
	UID string `json:"uid,omitempty"`
	jwt.RegisteredClaims
}

type User struct {
	ID   string
	Role string
}

type Caller struct {
	Service string
	UserID  string
}

type cached[T any] struct {
	v   T
	exp time.Time
}

type Authority struct {
	userKey, svcKey []byte
	mu              sync.Mutex
	userCache       map[string]cached[User]
	svcIssued       map[string]cached[string]
	svcVerified     map[string]cached[Caller]
}

func New(userSecret, internalSecret string) *Authority {
	return &Authority{
		userKey: []byte(userSecret), svcKey: []byte(internalSecret),
		userCache: map[string]cached[User]{}, svcIssued: map[string]cached[string]{}, svcVerified: map[string]cached[Caller]{},
	}
}

func (a *Authority) IssueUser(userID, role string, ttl time.Duration) (string, error) {
	now := time.Now()
	c := UserClaims{Role: role, Typ: "user", RegisteredClaims: jwt.RegisteredClaims{
		Subject: userID, Issuer: issuer, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
	}}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(a.userKey)
}

// VerifyUser validates a user token. Verified tokens are cached (HMAC on every request is the edge's main CPU cost).
func (a *Authority) VerifyUser(token string) (User, error) {
	now := time.Now()
	a.mu.Lock()
	if c, ok := a.userCache[token]; ok && c.exp.After(now) {
		a.mu.Unlock()
		return c.v, nil
	}
	a.mu.Unlock()
	var claims UserClaims
	_, err := jwt.ParseWithClaims(token, &claims, func(*jwt.Token) (any, error) { return a.userKey, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(issuer), jwt.WithExpirationRequired())
	if err != nil {
		return User{}, err
	}
	if claims.Typ != "user" || claims.Subject == "" {
		return User{}, errors.New("invalid token type")
	}
	u := User{ID: claims.Subject, Role: claims.Role}
	exp := now.Add(5 * time.Minute)
	if claims.ExpiresAt != nil && claims.ExpiresAt.Time.Before(exp) {
		exp = claims.ExpiresAt.Time
	}
	a.mu.Lock()
	if len(a.userCache) > 100_000 {
		a.userCache = map[string]cached[User]{}
	}
	a.userCache[token] = cached[User]{u, exp}
	a.mu.Unlock()
	return u, nil
}

// IssueService mints (and caches for ~55 s) an internal token from caller to audience on behalf of userID.
func (a *Authority) IssueService(caller, audience, userID string) (string, error) {
	k := caller + "|" + audience + "|" + userID
	now := time.Now()
	a.mu.Lock()
	if c, ok := a.svcIssued[k]; ok && c.exp.After(now.Add(5*time.Second)) {
		a.mu.Unlock()
		return c.v, nil
	}
	a.mu.Unlock()
	c := ServiceClaims{Typ: "svc", UID: userID, RegisteredClaims: jwt.RegisteredClaims{
		Subject: caller, Audience: jwt.ClaimStrings{audience}, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(60 * time.Second)),
	}}
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(a.svcKey)
	if err != nil {
		return "", err
	}
	a.mu.Lock()
	if len(a.svcIssued) > 50_000 {
		a.svcIssued = map[string]cached[string]{}
	}
	a.svcIssued[k] = cached[string]{tok, now.Add(60 * time.Second)}
	a.mu.Unlock()
	return tok, nil
}

func (a *Authority) VerifyService(token, audience string) (Caller, error) {
	now := time.Now()
	k := token + "|" + audience
	a.mu.Lock()
	if c, ok := a.svcVerified[k]; ok && c.exp.After(now) {
		a.mu.Unlock()
		return c.v, nil
	}
	a.mu.Unlock()
	var claims ServiceClaims
	_, err := jwt.ParseWithClaims(token, &claims, func(*jwt.Token) (any, error) { return a.svcKey, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithAudience(audience), jwt.WithExpirationRequired())
	if err != nil {
		return Caller{}, err
	}
	if claims.Typ != "svc" {
		return Caller{}, errors.New("not a service token")
	}
	c := Caller{Service: claims.Subject, UserID: claims.UID}
	a.mu.Lock()
	if len(a.svcVerified) > 50_000 {
		a.svcVerified = map[string]cached[Caller]{}
	}
	a.svcVerified[k] = cached[Caller]{c, claims.ExpiresAt.Time}
	a.mu.Unlock()
	return c, nil
}
