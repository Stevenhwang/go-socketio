package engineio

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAuditP2InvalidOriginBeforeCORSAndPathNormalizationAndNilURL(t *testing.T) {
	// 1. Even when CORS.EnforceOrigin is true, an Origin with invalid control chars (\x7f)
	// must be rejected with 400 Bad Request (INVALID_ORIGIN) and trigger OnConnectionError.
	srv := NewServer(Config{
		Path: "custom-engine", // missing leading '/' must be normalized to "/custom-engine/"
		CORS: &CORSConfig{
			AllowOrigins:  []string{"https://trusted.example.com"},
			EnforceOrigin: true,
		},
	})
	defer srv.Close()

	if got := srv.Path(); got != "/custom-engine/" {
		t.Fatalf("expected computePath to add leading slash -> /custom-engine/, got %q", got)
	}

	var gotInvalidOrigin atomic.Int32
	srv.SetOnConnectionError(func(ce *ConnectionError) {
		if ce.Code == ErrCodeBadRequest && ce.Context["name"] == "INVALID_ORIGIN" {
			gotInvalidOrigin.Add(1)
		}
	})

	rBadOrig := httptest.NewRequest(http.MethodGet, "/custom-engine/?EIO=4&transport=polling", nil)
	rBadOrig.Header.Set("Origin", "https://bad\x7f.example.com")
	wBadOrig := httptest.NewRecorder()
	srv.ServeHTTP(wBadOrig, rBadOrig)

	if wBadOrig.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request (INVALID_ORIGIN) before CORS check, got %d body=%q", wBadOrig.Code, wBadOrig.Body.String())
	}
	var body abortRequestResponse
	if err := json.NewDecoder(wBadOrig.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.Code != ErrCodeBadRequest {
		t.Fatalf("expected ErrCodeBadRequest (3), got %+v", body)
	}
	if gotInvalidOrigin.Load() != 1 {
		t.Fatalf("expected OnConnectionError(INVALID_ORIGIN) once, got %d", gotInvalidOrigin.Load())
	}

	// 2. Nil r.URL must return 404 without panicking.
	rNilURL := &http.Request{Method: http.MethodGet, Header: make(http.Header)}
	wNilURL := httptest.NewRecorder()
	srv.ServeHTTP(wNilURL, rNilURL)
	if wNilURL.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for nil r.URL, got %d", wNilURL.Code)
	}

	// 3. Normalized custom path "/custom-engine/" actually accepts valid handshakes.
	srvOK := NewServer(Config{Path: "custom-engine"})
	defer srvOK.Close()
	rOK := httptest.NewRequest(http.MethodGet, "/custom-engine/?EIO=4&transport=polling", nil)
	wOK := httptest.NewRecorder()
	srvOK.ServeHTTP(wOK, rOK)
	if wOK.Code != http.StatusOK || !strings.HasPrefix(wOK.Body.String(), "0{") {
		t.Fatalf("expected 200 open packet on normalized path /custom-engine/, got code=%d body=%q", wOK.Code, wOK.Body.String())
	}
}
