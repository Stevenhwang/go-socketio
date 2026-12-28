package engineio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestEngineIOEnhancementsTimeoutsStripPrefixAndEnforceOrigin(t *testing.T) {
	// 1. ReadHeaderTimeout & IdleTimeout defaults / custom / negative clamping.
	sDef, httpSrvDef := Listen("127.0.0.1:0", Config{})
	defer sDef.Close()
	if httpSrvDef.ReadHeaderTimeout != defaultReadHeaderTimeout {
		t.Fatalf("expected default ReadHeaderTimeout %v, got %v", defaultReadHeaderTimeout, httpSrvDef.ReadHeaderTimeout)
	}
	if httpSrvDef.IdleTimeout != 0 {
		t.Fatalf("expected default IdleTimeout 0, got %v", httpSrvDef.IdleTimeout)
	}

	sCustom, httpSrvCustom := Listen("127.0.0.1:0", Config{
		ReadHeaderTimeout: 3 * time.Second,
		IdleTimeout:       45 * time.Second,
	})
	defer sCustom.Close()
	if httpSrvCustom.ReadHeaderTimeout != 3*time.Second || httpSrvCustom.IdleTimeout != 45*time.Second {
		t.Fatalf("unexpected custom timeouts: rht=%v idle=%v", httpSrvCustom.ReadHeaderTimeout, httpSrvCustom.IdleTimeout)
	}

	sNeg, httpSrvNeg := Listen("127.0.0.1:0", Config{
		ReadHeaderTimeout: -1,
		IdleTimeout:       -1,
	})
	defer sNeg.Close()
	if httpSrvNeg.ReadHeaderTimeout != 0 || httpSrvNeg.IdleTimeout != 0 {
		t.Fatalf("expected negative timeouts clamped to 0, got rht=%v idle=%v", httpSrvNeg.ReadHeaderTimeout, httpSrvNeg.IdleTimeout)
	}

	// 2. IgnorePath: true with http.ServeMux + http.StripPrefix!
	sStrip := NewServer(Config{IgnorePath: true})
	defer sStrip.Close()
	var gotMsg string
	sStrip.OnConnection = func(sock *Socket) {
		sock.SetOnMessage(func(msg Message) {
			if !msg.IsBinary {
				gotMsg = string(msg.Data)
				sock.SendText("echo:"+gotMsg, SendOptions{})
			}
		})
	}
	mux := http.NewServeMux()
	mux.Handle("/custom/eio/", http.StripPrefix("/custom/eio", sStrip))
	tsStrip := httptest.NewServer(mux)
	defer tsStrip.Close()

	// Polling handshake through StripPrefix succeeds!
	resp, err := http.Get(tsStrip.URL + "/custom/eio/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(string(body), "0{") {
		t.Fatalf("expected 200 EIO open via StripPrefix, got status=%d body=%q", resp.StatusCode, string(body))
	}

	// Direct WebSocket handshake through StripPrefix succeeds!
	wsURL := "ws" + strings.TrimPrefix(tsStrip.URL, "http") + "/custom/eio/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial via StripPrefix failed: %v", err)
	}
	defer conn.CloseNow()
	_, openMsg, err := conn.Read(context.Background())
	if err != nil || !strings.HasPrefix(string(openMsg), "0{") {
		t.Fatalf("expected EIO open over StripPrefix WS, got %q err=%v", string(openMsg), err)
	}
	_ = conn.Write(context.Background(), websocket.MessageText, []byte("4ping"))
	_, echoMsg, err := conn.Read(context.Background())
	if err != nil || string(echoMsg) != "4echo:ping" {
		t.Fatalf("expected 4echo:ping over StripPrefix WS, got %q err=%v", string(echoMsg), err)
	}

	// 3. CORS.EnforceOrigin: true rejects disallowed Origin on HTTP polling AND WebSocket upgrades (CSWSH protection),
	//    while allowing whitelisted Origin and Origin-less same-origin requests!
	sOrigin := NewServer(Config{
		CORS: &CORSConfig{
			AllowOrigins:  []string{"https://trusted.example"},
			AllowMethods:  []string{"GET", "POST"},
			EnforceOrigin: true,
		},
	})
	defer sOrigin.Close()
	tsOrigin := httptest.NewServer(sOrigin)
	defer tsOrigin.Close()

	// Disallowed Origin on HTTP polling -> 403 Forbidden with INVALID_ORIGIN!
	reqEvil, _ := http.NewRequest(http.MethodGet, tsOrigin.URL+"/engine.io/?EIO=4&transport=polling", nil)
	reqEvil.Header.Set("Origin", "https://evil.example")
	respEvil, err := http.DefaultClient.Do(reqEvil)
	if err != nil {
		t.Fatal(err)
	}
	evilBody, _ := io.ReadAll(respEvil.Body)
	_ = respEvil.Body.Close()
	if respEvil.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed Origin on HTTP polling, got %d body=%s", respEvil.StatusCode, string(evilBody))
	}
	var abortResp abortRequestResponse
	if err := json.Unmarshal(evilBody, &abortResp); err != nil || abortResp.Code != ErrCodeForbidden {
		t.Fatalf("expected Engine.IO Forbidden JSON error, got %s err=%v", string(evilBody), err)
	}

	// Disallowed Origin on WebSocket upgrade -> rejected BEFORE websocket.Accept (403/400, CSWSH blocked)!
	wsOriginURL := "ws" + strings.TrimPrefix(tsOrigin.URL, "http") + "/engine.io/?EIO=4&transport=websocket"
	_, wsEvilResp, err := websocket.Dial(context.Background(), wsOriginURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"https://evil.example"}},
	})
	if err == nil {
		t.Fatal("expected WS dial from disallowed Origin to be rejected when EnforceOrigin=true")
	}
	if wsEvilResp == nil || wsEvilResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 aborted WS upgrade on disallowed Origin, got resp=%v err=%v", wsEvilResp, err)
	}

	// Allowed Origin succeeds on both HTTP polling and WebSocket!
	reqGood, _ := http.NewRequest(http.MethodGet, tsOrigin.URL+"/engine.io/?EIO=4&transport=polling", nil)
	reqGood.Header.Set("Origin", "https://trusted.example")
	respGood, err := http.DefaultClient.Do(reqGood)
	if err != nil {
		t.Fatal(err)
	}
	_ = respGood.Body.Close()
	if respGood.StatusCode != http.StatusOK || respGood.Header.Get("Access-Control-Allow-Origin") != "https://trusted.example" {
		t.Fatalf("expected 200 with ACAO for trusted Origin, got status=%d acao=%q", respGood.StatusCode, respGood.Header.Get("Access-Control-Allow-Origin"))
	}

	wsGoodConn, _, err := websocket.Dial(context.Background(), wsOriginURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"https://trusted.example"}},
	})
	if err != nil {
		t.Fatalf("expected WS dial from trusted Origin to succeed, got %v", err)
	}
	defer wsGoodConn.CloseNow()
	_, wsOpen, err := wsGoodConn.Read(context.Background())
	if err != nil || !strings.HasPrefix(string(wsOpen), "0{") {
		t.Fatalf("expected EIO open for trusted Origin WS, got %q err=%v", string(wsOpen), err)
	}

	// Same-origin request (no Origin header) still succeeds when EnforceOrigin=true!
	respNoOrigin, err := http.Get(tsOrigin.URL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatal(err)
	}
	_ = respNoOrigin.Body.Close()
	if respNoOrigin.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for Origin-less request, got %d", respNoOrigin.StatusCode)
	}
}
