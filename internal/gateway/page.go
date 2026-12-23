package gateway

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"mime"
	"net/http"
	"path"
	"strings"

	"github.com/soumyadeepSaha/xyz/internal/platform/apperr"
	"github.com/soumyadeepSaha/xyz/internal/platform/config"
	"github.com/soumyadeepSaha/xyz/internal/platform/httpx"
)

// The front page lets anybody run a sale, try to cheat it, break the payments and ask why. It is plain HTML, CSS
// and JavaScript that calls the public API: nothing here can do more than an outside client can.
//
//go:embed web
var web embed.FS

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// assetVersion changes whenever a style or script does, so a browser never combines a new page with old ones.
func assetVersion() string {
	h := sha256.New()
	for _, f := range []string{"app.css", "app.js", "scene.js"} {
		b, err := web.ReadFile("web/" + f)
		if err != nil {
			panic(err) // embedded at build time
		}
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))[:10]
}

func renderPage(cfg config.Config) []byte {
	b, err := web.ReadFile("web/index.html")
	if err != nil {
		panic(err) // embedded at build time
	}
	return []byte(strings.NewReplacer(
		"{{demo}}", onOff(cfg.EvalEnabled), "{{incident}}", onOff(cfg.EvalEnabled && cfg.DemoToken != ""),
		"{{zone}}", cfg.OpsTimezone, "{{repo}}", cfg.RepoURL, "{{v}}", assetVersion(),
	).Replace(string(b)))
}

// home answers browsers with the page and everything else with the same facts as JSON.
func (s *Service) home(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Vary", "Accept")
	if !strings.Contains(r.Header.Get("Accept"), "text/html") {
		return httpx.JSON(w, 200, map[string]string{"service": "blinkut-flash-sale", "docs": "/docs", "dashboard": "/dashboard", "openapi": "/api/openapi.yaml"})
	}
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	// Only our own files, no inline scripts, and no other site may put the page in a frame.
	h.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
	h.Set("Referrer-Policy", "no-referrer")
	_, err := w.Write(s.page)
	return err
}

func (s *Service) asset(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("file")
	b, err := web.ReadFile("web/" + name)
	if err != nil || name == "index.html" {
		return apperr.NotFound("not found")
	}
	ct := mime.TypeByExtension(path.Ext(name))
	if path.Ext(name) == ".woff2" {
		ct = "font/woff2" // not in every system's type table
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Cache-Control", "public, max-age=300")
	_, err = w.Write(b)
	return err
}
