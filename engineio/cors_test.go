package engineio

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCORSPreflightAllowedAndDisallowed(t *testing.T) {
	cfg := &CORSConfig{
		AllowOrigins: []string{"https://app.example.com"},
		AllowMethods: []string{"GET", "POST", "OPTIONS"},
		AllowHeaders: []string{"Content-Type", "Authorization"},
		MaxAge:       600 * time.Second,
	}

	// Allowed preflight through Engine.IO ServeHTTP -> 204 + CORS headers.
	srv := NewServer(Config{CORS: cfg})
	r := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	r.Header.Set("Origin", "https://app.example.com")
	r.Header.Set("Access-Control-Request-Method", "GET")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for allowed preflight, got %d", w.Code)
	}
	if got := w.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Fatalf("unexpected Allow-Origin: %q", got)
	}
	if got := w.Header().Get("Access-Control-Allow-Methods"); got != "GET, POST, OPTIONS" {
		t.Fatalf("unexpected Allow-Methods: %q", got)
	}
	if got := w.Header().Get("Access-Control-Allow-Headers"); got != "Content-Type, Authorization" {
		t.Fatalf("unexpected Allow-Headers: %q", got)
	}
	if got := w.Header().Get("Access-Control-Max-Age"); got != "600" {
		t.Fatalf("unexpected Max-Age: %q", got)
	}

	// Disallowed preflight: must return 204 with Vary: Origin and omit Allow-Methods / Allow-Headers.
	r2 := httptest.NewRequest(http.MethodOptions, "/engine.io/", nil)
	r2.Header.Set("Origin", "https://evil.example.com")
	r2.Header.Set("Access-Control-Request-Method", "GET")
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, r2)
	if w2.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for disallowed preflight, got %d", w2.Code)
	}
	if got := w2.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty Allow-Origin, got %q", got)
	}
	if got := w2.Header().Get("Access-Control-Allow-Methods"); got != "" {
		t.Fatalf("expected empty Allow-Methods on disallowed preflight, got %q", got)
	}
	if got := w2.Header().Get("Access-Control-Allow-Headers"); got != "" {
		t.Fatalf("expected empty Allow-Headers on disallowed preflight, got %q", got)
	}
	if got := w2.Header().Get("Vary"); got != "Origin" {
		t.Fatalf("expected Vary: Origin, got %q", got)
	}

	// Wildcard without credentials.
	wildcardCfg := &CORSConfig{AllowOrigins: []string{"*"}}
	r3 := httptest.NewRequest(http.MethodGet, "/engine.io/", nil)
	r3.Header.Set("Origin", "https://any.example.com")
	w3 := httptest.NewRecorder()
	if preflight, rejected := applyCORSChecked(w3, r3, wildcardCfg); preflight || rejected {
		t.Fatalf("expected normal GET not to be preflight/rejected, got preflight=%v rejected=%v", preflight, rejected)
	}
	if got := w3.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected '*': got %q", got)
	}
}
