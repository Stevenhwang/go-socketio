package cors

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCORS_Disabled(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	req.Header.Set("Origin", "https://example.com")
	rec := httptest.NewRecorder()

	if Apply(rec, req, nil) {
		t.Fatal("expected isPreflight=false when cfg is nil")
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected no ACAO header, got %q", got)
	}
}

func TestCORS_WildcardWithoutCredentials(t *testing.T) {
	cfg := &Config{AllowOrigins: []string{"*"}}
	req := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	req.Header.Set("Origin", "https://example.com")
	rec := httptest.NewRecorder()

	if Apply(rec, req, cfg) {
		t.Fatal("expected isPreflight=false for GET")
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected '*', got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Fatalf("expected no credentials header, got %q", got)
	}
}

func TestCORS_WildcardWithCredentialsEchoesOrigin(t *testing.T) {
	cfg := &Config{
		AllowOrigins:     []string{"*"},
		AllowCredentials: true,
		ExposeHeaders:    []string{"X-Custom"},
	}
	req := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	req.Header.Set("Origin", "https://app.example.com")
	rec := httptest.NewRecorder()

	Apply(rec, req, cfg)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Fatalf("expected echoed origin, got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "true" {
		t.Fatalf("expected credentials=true, got %q", got)
	}
	if got := rec.Header().Get("Vary"); got != "Origin" {
		t.Fatalf("expected Vary=Origin, got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Expose-Headers"); got != "X-Custom" {
		t.Fatalf("expected expose header, got %q", got)
	}
}

func TestCORS_Preflight(t *testing.T) {
	cfg := &Config{
		AllowOrigins: []string{"https://allowed.com"},
		AllowHeaders: []string{"Content-Type", "X-Token"},
		MaxAge:       10 * time.Second,
	}
	req := httptest.NewRequest(http.MethodOptions, "/socket.io/?EIO=4&transport=polling", nil)
	req.Header.Set("Origin", "https://allowed.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "X-Token")
	rec := httptest.NewRecorder()

	if !Apply(rec, req, cfg) {
		t.Fatal("expected isPreflight=true for OPTIONS")
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://allowed.com" {
		t.Fatalf("unexpected ACAO: %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); got != "GET, POST, OPTIONS" {
		t.Fatalf("unexpected ACAM: %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); got != "Content-Type, X-Token" {
		t.Fatalf("unexpected ACAH: %q", got)
	}
	if got := rec.Header().Get("Access-Control-Max-Age"); got != "10" {
		t.Fatalf("unexpected Max-Age: %q", got)
	}
}

func TestCORS_DisallowedOrigin(t *testing.T) {
	cfg := &Config{AllowOrigins: []string{"https://allowed.com"}}
	req := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	req.Header.Set("Origin", "https://evil.com")
	rec := httptest.NewRecorder()

	Apply(rec, req, cfg)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty ACAO for disallowed origin, got %q", got)
	}
	if got := rec.Header().Get("Vary"); got != "Origin" {
		t.Fatalf("expected Vary=Origin for disallowed non-wildcard origin, got %q", got)
	}
}

func TestCORS_PNAOnlyOnPreflightVaryAndSubSecondMaxAge(t *testing.T) {
	cfg := &Config{
		AllowOrigins:        []string{"https://allowed.com"},
		AllowPrivateNetwork: true,
		MaxAge:              500 * time.Millisecond,
	}

	// 1. Non-preflight GET must NOT emit Access-Control-Allow-Private-Network.
	reqGet := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	reqGet.Header.Set("Origin", "https://allowed.com")
	reqGet.Header.Set("Access-Control-Request-Private-Network", "true")
	recGet := httptest.NewRecorder()
	Apply(recGet, reqGet, cfg)
	if got := recGet.Header().Get("Access-Control-Allow-Private-Network"); got != "" {
		t.Fatalf("non-preflight GET emitted PNA header: %q", got)
	}

	// 2. Preflight OPTIONS with PNA emits header + Vary: Access-Control-Request-Private-Network,
	//    Vary: Access-Control-Request-Headers even without ACRH, and Max-Age >= 1 for sub-second duration.
	reqOpt := httptest.NewRequest(http.MethodOptions, "/socket.io/?EIO=4&transport=polling", nil)
	reqOpt.Header.Set("Origin", "https://allowed.com")
	reqOpt.Header.Set("Access-Control-Request-Method", "GET")
	reqOpt.Header.Set("Access-Control-Request-Private-Network", "true")
	recOpt := httptest.NewRecorder()
	if !Apply(recOpt, reqOpt, cfg) {
		t.Fatalf("expected preflight=true")
	}
	if got := recOpt.Header().Get("Access-Control-Allow-Private-Network"); got != "true" {
		t.Fatalf("preflight PNA header = %q, want true", got)
	}
	if got := recOpt.Header().Get("Access-Control-Max-Age"); got != "1" {
		t.Fatalf("sub-second Max-Age = %q, want 1", got)
	}
	vary := recOpt.Header().Values("Vary")
	hasPNAVary, hasACRH := false, false
	for _, v := range vary {
		if v == "Access-Control-Request-Private-Network" {
			hasPNAVary = true
		}
		if v == "Access-Control-Request-Headers" {
			hasACRH = true
		}
	}
	if !hasPNAVary || !hasACRH {
		t.Fatalf("Vary = %v, want both Access-Control-Request-Private-Network and Access-Control-Request-Headers", vary)
	}

	// 3. IsOriginAllowed rejects invalid control chars even when cfg is nil.
	if IsOriginAllowed("https://ok.com\r\nX: 1", nil) {
		t.Fatalf("IsOriginAllowed accepted CRLF origin when cfg==nil")
	}

	// 4. Preflight with disallowed Origin must NOT emit Allow-Methods or Allow-Headers (only Vary: Origin).
	reqDisallowedOpt := httptest.NewRequest(http.MethodOptions, "/socket.io/?EIO=4&transport=polling", nil)
	reqDisallowedOpt.Header.Set("Origin", "https://evil.com")
	reqDisallowedOpt.Header.Set("Access-Control-Request-Method", "GET")
	reqDisallowedOpt.Header.Set("Access-Control-Request-Headers", "X-Custom")
	recDisallowedOpt := httptest.NewRecorder()
	if !Apply(recDisallowedOpt, reqDisallowedOpt, cfg) {
		t.Fatalf("expected preflight=true")
	}
	if got := recDisallowedOpt.Header().Get("Access-Control-Allow-Methods"); got != "" {
		t.Fatalf("disallowed origin preflight emitted Allow-Methods: %q", got)
	}
	if got := recDisallowedOpt.Header().Get("Access-Control-Allow-Headers"); got != "" {
		t.Fatalf("disallowed origin preflight emitted Allow-Headers: %q", got)
	}
	if got := recDisallowedOpt.Header().Get("Vary"); got != "Origin" {
		t.Fatalf("disallowed origin preflight Vary = %q, want Origin", got)
	}
}
