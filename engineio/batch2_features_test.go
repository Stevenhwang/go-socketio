package engineio

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestBatch2ReverseProxyTrustAndSpoofProtection(t *testing.T) {
	// 1. Default (untrusted): X-Forwarded-* headers from untrusted peers must be ignored (anti-spoofing).
	srvDefault := NewServer(Config{})
	defer srvDefault.Close()

	var gotAddr atomic.Value
	srvDefault.SetOnConnection(func(s *Socket) {
		gotAddr.Store(s.RemoteAddress())
	})
	rUntrusted := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rUntrusted.RemoteAddr = "203.0.113.10:54321"
	rUntrusted.Header.Set("X-Forwarded-For", "1.2.3.4")
	rUntrusted.Header.Set("X-Forwarded-Proto", "https")
	w := httptest.NewRecorder()
	srvDefault.ServeHTTP(w, rUntrusted)
	if gotAddr.Load() != "203.0.113.10" {
		t.Fatalf("expected direct peer IP 203.0.113.10 when proxy untrusted, got %v", gotAddr.Load())
	}
	if srvDefault.IsRequestSecure(rUntrusted) {
		t.Fatal("expected IsRequestSecure == false when proxy headers untrusted")
	}

	// 2. TrustedProxies CIDR + spoofing resistance (right-to-left walk skipping trusted proxies).
	srvTrusted := NewServer(Config{
		TrustedProxies: []string{"loopback", "10.0.0.0/8", "invalid-cidr"},
	})
	defer srvTrusted.Close()

	// Direct peer is 127.0.0.1 (trusted loopback) -> walks XFF right-to-left skipping 10.0.0.5, returns 198.51.100.7!
	rBehindTrusted := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rBehindTrusted.RemoteAddr = "127.0.0.1:12345"
	rBehindTrusted.Header.Set("X-Forwarded-For", "198.51.100.7, 10.0.0.5")
	rBehindTrusted.Header.Set("X-Forwarded-Proto", "https, http")
	if addr := srvTrusted.ResolveRemoteAddress(rBehindTrusted); addr != "198.51.100.7" {
		t.Fatalf("expected client IP 198.51.100.7 via TrustedProxies, got %q", addr)
	}
	if !srvTrusted.IsRequestSecure(rBehindTrusted) {
		t.Fatal("expected IsRequestSecure == true via X-Forwarded-Proto: https from trusted proxy")
	}

	// Untrusted peer sending XFF must still be ignored even when TrustedProxies is configured.
	rEvilPeer := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rEvilPeer.RemoteAddr = "198.51.100.99:9999"
	rEvilPeer.Header.Set("X-Forwarded-For", "1.1.1.1")
	rEvilPeer.Header.Set("X-Forwarded-Proto", "https")
	if addr := srvTrusted.ResolveRemoteAddress(rEvilPeer); addr != "198.51.100.99" {
		t.Fatalf("expected untrusted peer XFF ignored, got %q", addr)
	}
	if srvTrusted.IsRequestSecure(rEvilPeer) {
		t.Fatal("expected untrusted peer X-Forwarded-Proto ignored")
	}

	// 3. TrustProxyHeaders: true trusts any peer (e.g. cloud ALB/Cloudflare) + X-Real-IP fallback + X-Forwarded-Ssl: on.
	srvTrustAll := NewServer(Config{TrustProxyHeaders: true})
	defer srvTrustAll.Close()

	rXFF := httptest.NewRequest(http.MethodGet, "/engine.io/", nil)
	rXFF.RemoteAddr = "172.31.0.1:80"
	rXFF.Header.Set("X-Forwarded-For", "198.51.100.42, 172.31.0.2")
	if addr := srvTrustAll.ResolveRemoteAddress(rXFF); addr != "198.51.100.42" {
		t.Fatalf("expected leftmost XFF 198.51.100.42 when TrustProxyHeaders=true, got %q", addr)
	}

	rXRI := httptest.NewRequest(http.MethodGet, "/engine.io/", nil)
	rXRI.RemoteAddr = "172.31.0.1:80"
	rXRI.Header.Set("X-Real-IP", "198.51.100.55")
	rXRI.Header.Set("X-Forwarded-Ssl", "on")
	if addr := srvTrustAll.ResolveRemoteAddress(rXRI); addr != "198.51.100.55" {
		t.Fatalf("expected X-Real-IP 198.51.100.55, got %q", addr)
	}
	if !srvTrustAll.IsRequestSecure(rXRI) {
		t.Fatal("expected IsRequestSecure == true via X-Forwarded-Ssl: on")
	}

	// 4. Custom RemoteAddrFunc (e.g. CF-Connecting-IP).
	srvCustom := NewServer(Config{
		RemoteAddrFunc: func(r *http.Request) string {
			return r.Header.Get("CF-Connecting-IP")
		},
	})
	defer srvCustom.Close()
	rCF := httptest.NewRequest(http.MethodGet, "/engine.io/", nil)
	rCF.RemoteAddr = "127.0.0.1:80"
	rCF.Header.Set("CF-Connecting-IP", "198.51.100.77")
	if addr := srvCustom.ResolveRemoteAddress(rCF); addr != "198.51.100.77" {
		t.Fatalf("expected CF-Connecting-IP 198.51.100.77, got %q", addr)
	}
}

func TestBatch2CORSAllowOriginFuncAndWildcardSubdomains(t *testing.T) {
	// 1. Wildcard subdomain matching ("https://*.example.com") must be strict against spoofing.
	srvWild := NewServer(Config{
		CORS: &CORSConfig{
			AllowOrigins: []string{"https://*.example.com"},
		},
	})
	defer srvWild.Close()

	cases := []struct {
		origin   string
		wantACAO string
	}{
		{"https://app.example.com", "https://app.example.com"},
		{"https://a.b.example.com", "https://a.b.example.com"},
		{"https://evil-example.com", ""},
		{"https://example.com", ""},
		{"https://app.example.com.evil.com", ""},
		{"http://app.example.com", ""},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(http.MethodOptions, "/engine.io/?EIO=4&transport=polling", nil)
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Access-Control-Request-Method", "GET")
		w := httptest.NewRecorder()
		srvWild.ServeHTTP(w, r)
		if got := w.Header().Get("Access-Control-Allow-Origin"); got != tc.wantACAO {
			t.Fatalf("wildcard origin %q: expected ACAO=%q, got %q", tc.origin, tc.wantACAO, got)
		}
	}

	// 2. Dynamic AllowOriginFunc with EnforceOrigin and AllowCredentials.
	srvDyn := NewServer(Config{
		CORS: &CORSConfig{
			AllowCredentials: true,
			EnforceOrigin:    true,
			AllowOriginFunc: func(r *http.Request, origin string) (bool, bool) {
				if strings.HasSuffix(origin, ".trusted.org") {
					return true, false
				}
				return false, false
			},
		},
	})
	defer srvDyn.Close()

	// Allowed dynamic origin echoes origin + credentials + Vary: Origin.
	rOK := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rOK.Header.Set("Origin", "https://team1.trusted.org")
	wOK := httptest.NewRecorder()
	srvDyn.ServeHTTP(wOK, rOK)
	if wOK.Code != http.StatusOK || wOK.Header().Get("Access-Control-Allow-Origin") != "https://team1.trusted.org" || wOK.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatalf("expected dynamic origin allowed with credentials, code=%d hdr=%v", wOK.Code, wOK.Header())
	}

	// Rejected dynamic origin with EnforceOrigin=true returns 403 Forbidden.
	rDeny := httptest.NewRequest(http.MethodGet, "/engine.io/?EIO=4&transport=polling", nil)
	rDeny.Header.Set("Origin", "https://evil.org")
	wDeny := httptest.NewRecorder()
	srvDyn.ServeHTTP(wDeny, rDeny)
	if wDeny.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for rejected dynamic origin, got %d", wDeny.Code)
	}
}

func TestBatch2MaxConnectionsLimit(t *testing.T) {
	var limitErrs atomic.Int32
	srv := NewServer(Config{
		PingInterval:   2 * time.Second,
		PingTimeout:    2 * time.Second,
		MaxConnections: 1,
	})
	defer srv.Close()
	srv.SetOnConnectionError(func(ce *ConnectionError) {
		if ce.Code == ErrCodeForbidden && ce.Context["name"] == "MAX_CONNECTIONS_EXCEEDED" {
			limitErrs.Add(1)
		}
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// First client succeeds.
	resp1, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var open1 OpenPayload
	_ = json.Unmarshal(mustReadBody(t, resp1)[1:], &open1)
	if resp1.StatusCode != http.StatusOK || open1.SID == "" {
		t.Fatalf("expected first client 200, got status=%d", resp1.StatusCode)
	}

	// Second client is rejected with 403 MAX_CONNECTIONS_EXCEEDED (HTTP polling).
	resp2, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	var errBody abortRequestResponse
	_ = json.NewDecoder(resp2.Body).Decode(&errBody)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || errBody.Code != ErrCodeForbidden {
		t.Fatalf("expected 403 on 2nd connection, got status=%d body=%+v", resp2.StatusCode, errBody)
	}

	// Second client is also rejected on direct WS upgrade (aborted with 400 per Engine.IO upgrade protocol).
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	_, wsResp, err := websocket.Dial(context.Background(), wsURL, nil)
	if err == nil || wsResp == nil || wsResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 aborted WS upgrade on 2nd WS connection, err=%v resp=%v", err, wsResp)
	}
	if limitErrs.Load() != 2 {
		t.Fatalf("expected 2 MAX_CONNECTIONS_EXCEEDED OnConnectionError events, got %d", limitErrs.Load())
	}

	// Once first client closes, a new connection succeeds!
	_ = srv.Close()
	srv2 := NewServer(Config{
		PingInterval:   2 * time.Second,
		PingTimeout:    2 * time.Second,
		MaxConnections: 1,
	})
	defer srv2.Close()
	ts2 := httptest.NewServer(srv2)
	defer ts2.Close()

	respA, err := http.Get(ts2.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	_ = mustReadBody(t, respA)
	clients := srv2.Clients()
	if len(clients) != 1 {
		t.Fatalf("expected 1 client, got %d", len(clients))
	}
	clients[0].Close(true)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv2.ClientsCount() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	respB, err := http.Get(ts2.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	respB.Body.Close()
	if respB.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after previous client closed, got %d", respB.StatusCode)
	}
}

func TestBatch2ProxyAndCORSEdgeBranches(t *testing.T) {
	// Nil server / nil request guards on ResolveRemoteAddress and IsRequestSecure.
	var nilSrv *Server
	if nilSrv.ResolveRemoteAddress(nil) != "" || nilSrv.IsRequestSecure(nil) {
		t.Fatal("expected empty/false on nil server and nil request")
	}
	if (*Server)(nil).IsRequestSecure(httptest.NewRequest(http.MethodGet, "/", nil)) {
		t.Fatal("expected false on nil server without TLS")
	}

	// "private" alias + single IP + IPv6 + X-Forwarded-For all-trusted + invalid tokens.
	p := newProxyTrustConfig(false, []string{"private", "198.51.100.1", "::1"}, nil)
	r1 := httptest.NewRequest(http.MethodGet, "/", nil)
	r1.RemoteAddr = "10.0.0.1:1234"
	r1.Header.Set("X-Forwarded-For", "10.0.0.2, not-an-ip, 10.0.0.3")
	if got := p.extractRemoteAddr(r1); got != "10.0.0.2" {
		t.Fatalf("expected leftmost trusted IP 10.0.0.2 when all XFF entries trusted, got %q", got)
	}
	r1.Header.Set("X-Forwarded-For", "198.51.100.200, 10.0.0.2:8080")
	if got := p.extractRemoteAddr(r1); got != "198.51.100.200" {
		t.Fatalf("expected 198.51.100.200, got %q", got)
	}

	// AllowOriginFunc returning allowAll=true emits "*" (or echoes origin when AllowCredentials=true).
	srvAll := NewServer(Config{
		CORS: &CORSConfig{
			AllowOriginFunc: func(*http.Request, string) (bool, bool) { return true, true },
		},
	})
	defer srvAll.Close()
	rOpt := httptest.NewRequest(http.MethodOptions, "/engine.io/?EIO=4&transport=polling", nil)
	rOpt.Header.Set("Origin", "https://any.test")
	rOpt.Header.Set("Access-Control-Request-Method", "GET")
	wOpt := httptest.NewRecorder()
	srvAll.ServeHTTP(wOpt, rOpt)
	if wOpt.Code != http.StatusNoContent || wOpt.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("expected 204 with '*': code=%d ACAO=%q", wOpt.Code, wOpt.Header().Get("Access-Control-Allow-Origin"))
	}

	// matchWildcardOrigin invalid host/userinfo/path guards.
	if matchWildcardOrigin("https://user@a.example.com", "https://*.example.com") ||
		matchWildcardOrigin("https://a.example.com/path", "https://*.example.com") ||
		matchWildcardOrigin("https://a.example.com", "https://*.") ||
		matchWildcardOrigin("https://a.example.com", "no-scheme") {
		t.Fatal("expected invalid wildcard origins rejected")
	}
}
