package engineio

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func newEchoTestServer(t *testing.T, cfg Config) (*Server, *httptest.Server) {
	t.Helper()
	srv := NewServer(cfg)
	srv.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg)
		})
	})
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		ts.Close()
	})
	return srv, ts
}

func wsURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func initPolling(t *testing.T, baseURL string) OpenPayload {
	t.Helper()
	resp, err := http.Get(baseURL + "/engine.io/?EIO=4&transport=polling")
	if err != nil {
		t.Fatalf("handshake GET failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("handshake status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type = %q, want text/plain", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read handshake body: %v", err)
	}
	if len(body) == 0 || body[0] != '0' {
		t.Fatalf("handshake body = %q, want leading '0'", string(body))
	}
	var payload OpenPayload
	if err := json.Unmarshal(body[1:], &payload); err != nil {
		t.Fatalf("unmarshal open payload %q: %v", string(body[1:]), err)
	}
	return payload
}

func TestPollingHandshakeAndValidation(t *testing.T) {
	var connErrs []*ProtocolError
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
		OnConnectionError: func(r *http.Request, err *ProtocolError) {
			connErrs = append(connErrs, err)
		},
	})

	// Valid handshake
	open := initPolling(t, ts.URL)
	if open.SID == "" || len(open.SID) != 20 {
		t.Fatalf("unexpected sid: %q", open.SID)
	}
	if len(open.Upgrades) != 1 || open.Upgrades[0] != "websocket" {
		t.Fatalf("unexpected upgrades: %#v", open.Upgrades)
	}
	if open.PingInterval != 5000 || open.PingTimeout != 2000 || open.MaxPayload != 1000000 {
		t.Fatalf("unexpected open payload: %+v", open)
	}

	// Invalid EIO (missing, EIO=3, EIO=abc)
	for _, q := range []string{
		"/engine.io/?transport=polling",
		"/engine.io/?EIO=3&transport=polling",
		"/engine.io/?EIO=abc&transport=polling",
	} {
		resp, err := http.Get(ts.URL + q)
		if err != nil {
			t.Fatalf("GET %s failed: %v", q, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400", q, resp.StatusCode)
		}
		var pe ProtocolError
		if err := json.Unmarshal(body, &pe); err != nil {
			t.Fatalf("GET %s invalid error JSON %q: %v", q, string(body), err)
		}
	}

	// Invalid transport
	for _, q := range []string{"/engine.io/?EIO=4", "/engine.io/?EIO=4&transport=abc"} {
		resp, err := http.Get(ts.URL + q)
		if err != nil {
			t.Fatalf("GET %s failed: %v", q, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400", q, resp.StatusCode)
		}
	}

	// Invalid handshake method (POST/PUT without sid)
	for _, method := range []string{http.MethodPost, http.MethodPut} {
		req, _ := http.NewRequest(method, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s handshake failed: %v", method, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s handshake status = %d, want 400", method, resp.StatusCode)
		}
	}

	// Unknown sid
	resp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=unknown123")
	if err != nil {
		t.Fatalf("unknown sid GET failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("unknown sid status = %d, want 400", resp.StatusCode)
	}
}

func TestPollingMessagesAndBinary(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	open := initPolling(t, ts.URL)

	// Multi-packet text + binary echo over HTTP long-polling
	postURL := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID
	resp, err := http.Post(postURL, "text/plain; charset=UTF-8", strings.NewReader("4hello\x1ebAQIDBA=="))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("POST resp = (%d, %q), want (200, \"ok\")", resp.StatusCode, string(body))
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("POST Content-Type = %q, want text/html", ct)
	}

	resp2, err := http.Get(postURL)
	if err != nil {
		t.Fatalf("poll GET failed: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || string(body2) != "4hello\x1ebAQIDBA==" {
		t.Fatalf("poll GET resp = (%d, %q), want (200, \"4hello\\x1ebAQIDBA==\")", resp2.StatusCode, string(body2))
	}

	// Reject application/octet-stream in EIO=4
	resp3, err := http.Post(postURL, "application/octet-stream", bytes.NewReader([]byte{1, 2, 3}))
	if err != nil {
		t.Fatalf("octet-stream POST failed: %v", err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusBadRequest {
		t.Fatalf("octet-stream POST status = %d, want 400", resp3.StatusCode)
	}
}

func TestPollingDuplicateOverlapAndCancelledPollAndPrematureClose(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})

	// 1. Duplicate poll GET -> first gets "1", second gets 400, next gets 400
	open := initPolling(t, ts.URL)
	pollURL := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID

	var wg sync.WaitGroup
	var r1Status, r2Status int
	var r1Body string
	wg.Add(2)
	go func() {
		defer wg.Done()
		resp, err := http.Get(pollURL)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			r1Status = resp.StatusCode
			r1Body = string(b)
		}
	}()
	time.Sleep(15 * time.Millisecond)
	go func() {
		defer wg.Done()
		resp, err := http.Get(pollURL + "&t=burst")
		if err == nil {
			resp.Body.Close()
			r2Status = resp.StatusCode
		}
	}()
	wg.Wait()
	if r1Status != http.StatusOK || r1Body != "1" {
		t.Fatalf("first poll = (%d, %q), want (200, \"1\")", r1Status, r1Body)
	}
	if r2Status != http.StatusBadRequest {
		t.Fatalf("second poll = %d, want 400", r2Status)
	}
	respAfter, _ := http.Get(pollURL)
	respAfter.Body.Close()
	if respAfter.StatusCode != http.StatusBadRequest {
		t.Fatalf("subsequent poll = %d, want 400", respAfter.StatusCode)
	}

	// 2. Cancelled poll GET -> closes session
	open2 := initPolling(t, ts.URL)
	pollURL2 := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open2.SID
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, pollURL2, nil)
	doneCh := make(chan struct{})
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		close(doneCh)
	}()
	time.Sleep(15 * time.Millisecond)
	cancel()
	<-doneCh
	time.Sleep(15 * time.Millisecond)
	respAfter2, _ := http.Get(pollURL2)
	respAfter2.Body.Close()
	if respAfter2.StatusCode != http.StatusBadRequest {
		t.Fatalf("poll after cancel = %d, want 400", respAfter2.StatusCode)
	}

	// 3. Client POST "1" while GET poll is pending -> GET receives "6", next GET gets 400
	open3 := initPolling(t, ts.URL)
	pollURL3 := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open3.SID
	var pollBody string
	var pollStatus int
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := http.Get(pollURL3)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			pollStatus = resp.StatusCode
			pollBody = string(b)
		}
	}()
	time.Sleep(15 * time.Millisecond)
	postResp, err := http.Post(pollURL3, "text/plain", strings.NewReader("1"))
	if err != nil {
		t.Fatalf("POST 1 failed: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("POST 1 status = %d, want 200", postResp.StatusCode)
	}
	wg.Wait()
	if pollStatus != http.StatusOK || pollBody != "6" {
		t.Fatalf("pending poll on POST 1 = (%d, %q), want (200, \"6\")", pollStatus, pollBody)
	}
	respAfter3, _ := http.Get(pollURL3)
	respAfter3.Body.Close()
	if respAfter3.StatusCode != http.StatusBadRequest {
		t.Fatalf("poll after close = %d, want 400", respAfter3.StatusCode)
	}
}

func TestWebSocketDirectTextBinaryB64AndClose(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})

	// Direct WS handshake + text + binary + close "1"
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("WS dial failed: %v", err)
	}
	_, openBytes, err := ws.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openBytes), "0") {
		t.Fatalf("WS open read = (%q, %v)", string(openBytes), err)
	}
	var open OpenPayload
	if err := json.Unmarshal(openBytes[1:], &open); err != nil {
		t.Fatalf("unmarshal WS open: %v", err)
	}
	if len(open.Upgrades) != 0 {
		t.Fatalf("direct WS upgrades = %#v, want []", open.Upgrades)
	}

	// Text echo
	if err := ws.Write(ctx, websocket.MessageText, []byte("4hello")); err != nil {
		t.Fatalf("WS write text: %v", err)
	}
	mt, data, err := ws.Read(ctx)
	if err != nil || mt != websocket.MessageText || string(data) != "4hello" {
		t.Fatalf("WS text echo = (%v, %q, %v)", mt, string(data), err)
	}

	// Binary echo (raw frame, no type prefix)
	binIn := []byte{1, 2, 3, 4}
	if err := ws.Write(ctx, websocket.MessageBinary, binIn); err != nil {
		t.Fatalf("WS write binary: %v", err)
	}
	mt, data, err = ws.Read(ctx)
	if err != nil || mt != websocket.MessageBinary || !bytes.Equal(data, binIn) {
		t.Fatalf("WS binary echo = (%v, %v, %v), want %v", mt, data, err, binIn)
	}

	// Client sends "1" -> server closes WS
	if err := ws.Write(ctx, websocket.MessageText, []byte("1")); err != nil {
		t.Fatalf("WS write close '1': %v", err)
	}
	_, _, err = ws.Read(ctx)
	if err == nil {
		t.Fatalf("expected WS to close after sending '1'")
	}
	_ = ws.CloseNow()

	// Direct WS with b64=1 -> binary echoed as "b<base64>" text frame
	ws2, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&b64=1", nil)
	if err != nil {
		t.Fatalf("WS b64=1 dial failed: %v", err)
	}
	defer ws2.CloseNow()
	_, _, err = ws2.Read(ctx) // open
	if err != nil {
		t.Fatalf("WS b64=1 open read: %v", err)
	}
	if err := ws2.Write(ctx, websocket.MessageBinary, binIn); err != nil {
		t.Fatalf("WS b64=1 write binary: %v", err)
	}
	mt, data, err = ws2.Read(ctx)
	if err != nil || mt != websocket.MessageText || string(data) != "bAQIDBA==" {
		t.Fatalf("WS b64=1 binary echo = (%v, %q, %v), want text \"bAQIDBA==\"", mt, string(data), err)
	}

	// Invalid EIO on WS -> dial error/close
	if _, resp, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?transport=websocket", nil); err == nil {
		t.Fatalf("expected WS dial without EIO to fail")
	} else if resp != nil && resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("WS dial without EIO status = %d, want 400", resp.StatusCode)
	}
}

func TestEmptyBase64BinaryMessageAndB64QueryParameterSemantics(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	ctx := context.Background()

	// 1. Direct WebSocket across b64 parameter forms must match official engine.io/lib/transport.ts:109:
	//    - absent b64 / empty ?b64= -> supportsBinary == true (raw WS binary frame)
	//    - non-empty ?b64=0 / ?b64=1 / ?b64=false -> supportsBinary == false ("b<base64>" text frame)
	wsCases := []struct {
		name           string
		query          string
		wantNativeBin  bool
		wantEmptyText  string
		wantSampleText string
	}{
		{"absent", "", true, "", ""},
		{"empty", "&b64=", true, "", ""},
		{"b64=0", "&b64=0", false, "b", "bAQIDBA=="},
		{"b64=1", "&b64=1", false, "b", "bAQIDBA=="},
		{"b64=false", "&b64=false", false, "b", "bAQIDBA=="},
	}
	sampleBin := []byte{1, 2, 3, 4}
	for _, tc := range wsCases {
		t.Run("ws_"+tc.name, func(t *testing.T) {
			ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket"+tc.query, nil)
			if err != nil {
				t.Fatalf("dial (%s) failed: %v", tc.name, err)
			}
			defer ws.CloseNow()
			if _, _, err := ws.Read(ctx); err != nil { // open
				t.Fatalf("read open (%s): %v", tc.name, err)
			}

			// Send sample binary payload and verify response framing matches expected supportsBinary.
			if tc.wantNativeBin {
				if err := ws.Write(ctx, websocket.MessageBinary, sampleBin); err != nil {
					t.Fatalf("write sample binary (%s): %v", tc.name, err)
				}
				mt, data, err := ws.Read(ctx)
				if err != nil || mt != websocket.MessageBinary || !bytes.Equal(data, sampleBin) {
					t.Fatalf("(%s) sample echo = (%v, %x, %v), want binary %x", tc.name, mt, data, err, sampleBin)
				}
				// Also verify 0-byte native binary frame works.
				if err := ws.Write(ctx, websocket.MessageBinary, []byte{}); err != nil {
					t.Fatalf("write empty binary (%s): %v", tc.name, err)
				}
				mt, data, err = ws.Read(ctx)
				if err != nil || mt != websocket.MessageBinary || len(data) != 0 {
					t.Fatalf("(%s) empty binary echo = (%v, %x, %v), want empty binary frame", tc.name, mt, data, err)
				}
			} else {
				if err := ws.Write(ctx, websocket.MessageText, []byte("bAQIDBA==")); err != nil {
					t.Fatalf("write sample base64 (%s): %v", tc.name, err)
				}
				mt, data, err := ws.Read(ctx)
				if err != nil || mt != websocket.MessageText || string(data) != tc.wantSampleText {
					t.Fatalf("(%s) sample echo = (%v, %q, %v), want text %q", tc.name, mt, string(data), err, tc.wantSampleText)
				}
				// Send empty base64 binary message "b" and verify it decodes & echoes "b" without closing!
				if err := ws.Write(ctx, websocket.MessageText, []byte("b")); err != nil {
					t.Fatalf("write empty base64 \"b\" (%s): %v", tc.name, err)
				}
				mt, data, err = ws.Read(ctx)
				if err != nil || mt != websocket.MessageText || string(data) != tc.wantEmptyText {
					t.Fatalf("(%s) empty base64 echo = (%v, %q, %v), want text %q", tc.name, mt, string(data), err, tc.wantEmptyText)
				}
			}
		})
	}

	// 2. HTTP long-polling: send empty base64 binary message "b" via POST and verify GET echoes "b".
	open := initPolling(t, ts.URL)
	// Drain initial "6" noop from open packet.
	drainResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("initial poll GET failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, drainResp.Body)
	drainResp.Body.Close()

	postResp, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain;charset=UTF-8", strings.NewReader("b"))
	if err != nil {
		t.Fatalf("POST empty base64 \"b\" failed: %v", err)
	}
	postBody, _ := io.ReadAll(postResp.Body)
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusOK || string(postBody) != "ok" {
		t.Fatalf("POST \"b\" = (%d, %q), want (200, \"ok\")", postResp.StatusCode, string(postBody))
	}

	echoResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("poll GET echo failed: %v", err)
	}
	echoBody, _ := io.ReadAll(echoResp.Body)
	echoResp.Body.Close()
	if echoResp.StatusCode != http.StatusOK || string(echoBody) != "b" {
		t.Fatalf("poll GET empty binary echo = (%d, %q), want (200, \"b\")", echoResp.StatusCode, string(echoBody))
	}
}

func TestPollingToWebSocketUpgrade(t *testing.T) {
	srv, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})
	open := initPolling(t, ts.URL)
	ctx := context.Background()

	// Connect upgrade WS
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
	if err != nil {
		t.Fatalf("upgrade WS dial failed: %v", err)
	}
	defer ws.CloseNow()

	// Send 2probe -> expect 3probe
	if err := ws.Write(ctx, websocket.MessageText, []byte("2probe")); err != nil {
		t.Fatalf("write 2probe: %v", err)
	}
	_, data, err := ws.Read(ctx)
	if err != nil || string(data) != "3probe" {
		t.Fatalf("probe resp = (%q, %v), want \"3probe\"", string(data), err)
	}

	// Polling GET receives "6" noop
	pollResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("noop poll GET: %v", err)
	}
	noopBody, _ := io.ReadAll(pollResp.Body)
	pollResp.Body.Close()
	if pollResp.StatusCode != http.StatusOK || string(noopBody) != "6" {
		t.Fatalf("noop poll = (%d, %q), want (200, \"6\")", pollResp.StatusCode, string(noopBody))
	}

	// Send "5" to complete upgrade
	if err := ws.Write(ctx, websocket.MessageText, []byte("5")); err != nil {
		t.Fatalf("write 5: %v", err)
	}

	// Wait until upgraded
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if srv.ClientsCount() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Subsequent polling GET must return 400 WITHOUT closing WS
	pollAfter, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID)
	if err != nil {
		t.Fatalf("post-upgrade poll: %v", err)
	}
	pollAfter.Body.Close()
	if pollAfter.StatusCode != http.StatusBadRequest {
		t.Fatalf("post-upgrade poll status = %d, want 400", pollAfter.StatusCode)
	}

	// Duplicate WS with same sid must close immediately without closing active WS
	wsDup, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket&sid="+open.SID, nil)
	if err != nil {
		t.Fatalf("dup WS dial failed: %v", err)
	}
	if _, _, err := wsDup.Read(ctx); err == nil {
		t.Fatalf("expected duplicate WS to be closed by server")
	}
	_ = wsDup.CloseNow()

	// Active WS still echoes messages
	if err := ws.Write(ctx, websocket.MessageText, []byte("4after-upgrade")); err != nil {
		t.Fatalf("WS write after upgrade: %v", err)
	}
	_, echo, err := ws.Read(ctx)
	if err != nil || string(echo) != "4after-upgrade" {
		t.Fatalf("WS echo after upgrade = (%q, %v)", string(echo), err)
	}
}

func TestHeartbeatAndPingTimeout(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval: 60 * time.Millisecond,
		PingTimeout:  40 * time.Millisecond,
	})

	// 1. Polling heartbeat ping/pong
	open := initPolling(t, ts.URL)
	pollURL := ts.URL + "/engine.io/?EIO=4&transport=polling&sid=" + open.SID
	for i := 0; i < 2; i++ {
		resp, err := http.Get(pollURL)
		if err != nil {
			t.Fatalf("ping poll %d failed: %v", i, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(b) != "2" {
			t.Fatalf("ping poll %d = (%d, %q), want (200, \"2\")", i, resp.StatusCode, string(b))
		}
		pr, err := http.Post(pollURL, "text/plain", strings.NewReader("3"))
		if err != nil {
			t.Fatalf("pong post %d failed: %v", i, err)
		}
		pr.Body.Close()
		if pr.StatusCode != http.StatusOK {
			t.Fatalf("pong post %d status = %d", i, pr.StatusCode)
		}
	}

	// Now stop sending pong -> should time out and close session
	time.Sleep(130 * time.Millisecond)
	respAfter, _ := http.Get(pollURL)
	respAfter.Body.Close()
	if respAfter.StatusCode != http.StatusBadRequest {
		t.Fatalf("poll after ping timeout = %d, want 400", respAfter.StatusCode)
	}

	// 2. WebSocket ping timeout
	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("WS dial: %v", err)
	}
	defer ws.CloseNow()
	_, _, _ = ws.Read(ctx) // open
	_, ping, err := ws.Read(ctx)
	if err != nil || string(ping) != "2" {
		t.Fatalf("WS expected ping '2', got (%q, %v)", string(ping), err)
	}
	// Do not answer pong -> next read must return close error
	_, _, err = ws.Read(ctx)
	if err == nil {
		t.Fatalf("expected WS to close on ping timeout")
	}
}

func TestCORSCompressionCookieAndMaxPayload(t *testing.T) {
	_, ts := newEchoTestServer(t, Config{
		PingInterval:         5 * time.Second,
		PingTimeout:          2 * time.Second,
		MaxHTTPBufferSize:    32,
		CompressionThreshold: 10,
		CORS: &CORSConfig{
			AllowOrigins:     []string{"*"},
			AllowCredentials: true,
		},
		Cookie: &CookieConfig{
			Name: "io",
		},
	})

	// CORS preflight
	optReq, _ := http.NewRequest(http.MethodOptions, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	optReq.Header.Set("Origin", "https://client.test")
	optReq.Header.Set("Access-Control-Request-Method", "POST")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS failed: %v", err)
	}
	optResp.Body.Close()
	if optResp.StatusCode != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d, want 204", optResp.StatusCode)
	}
	if got := optResp.Header.Get("Access-Control-Allow-Origin"); got != "https://client.test" {
		t.Fatalf("ACAO = %q, want https://client.test", got)
	}
	if got := optResp.Header.Get("Access-Control-Allow-Credentials"); got != "true" {
		t.Fatalf("ACAC = %q, want true", got)
	}

	// Initial handshake sets cookie + CORS + supports gzip
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	req.Header.Set("Origin", "https://client.test")
	req.Header.Set("Accept-Encoding", "gzip")
	// Disable transport auto-decompression so we can inspect Content-Encoding explicitly
	tr := &http.Transport{DisableCompression: true}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("gzip handshake failed: %v", err)
	}
	if resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip Content-Encoding, got %q", resp.Header.Get("Content-Encoding"))
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	raw, _ := io.ReadAll(gz)
	_ = gz.Close()
	resp.Body.Close()

	cookies := resp.Cookies()
	if len(cookies) == 0 || cookies[0].Name != "io" || cookies[0].Value == "" || !cookies[0].HttpOnly {
		t.Fatalf("expected HttpOnly io cookie with sid, got %#v", cookies)
	}
	var open OpenPayload
	_ = json.Unmarshal(raw[1:], &open)

	// Payload exceeding MaxHTTPBufferSize -> 413
	tooBig := "4" + strings.Repeat("a", 64)
	pr, err := http.Post(ts.URL+"/engine.io/?EIO=4&transport=polling&sid="+open.SID, "text/plain", strings.NewReader(tooBig))
	if err != nil {
		t.Fatalf("oversized POST: %v", err)
	}
	pr.Body.Close()
	if pr.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized POST status = %d, want 413", pr.StatusCode)
	}
}

func TestAllowRequestAllowUpgradesAndServeMux(t *testing.T) {
	allowUpgradesFalse := false
	srv := NewServer(Config{
		PingInterval:  5 * time.Second,
		PingTimeout:   2 * time.Second,
		AllowUpgrades: &allowUpgradesFalse,
		AllowRequest: func(r *http.Request) error {
			if r.URL.Query().Get("deny") == "1" {
				return io.EOF
			}
			return nil
		},
	})
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/engine.io/", srv)
	mux.Handle("/engine.io", srv)

	ts := httptest.NewServer(mux)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// Normal route still works
	hResp, err := http.Get(ts.URL + "/health")
	if err != nil {
		t.Fatalf("health GET: %v", err)
	}
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d", hResp.StatusCode)
	}

	// AllowUpgrades=false -> upgrades is [] on polling handshake
	open := initPolling(t, ts.URL)
	if len(open.Upgrades) != 0 {
		t.Fatalf("expected upgrades=[], got %#v", open.Upgrades)
	}

	// AllowRequest denies -> 403 Forbidden
	denyResp, err := http.Get(ts.URL + "/engine.io/?EIO=4&transport=polling&deny=1")
	if err != nil {
		t.Fatalf("denied GET: %v", err)
	}
	denyBody, _ := io.ReadAll(denyResp.Body)
	denyResp.Body.Close()
	if denyResp.StatusCode != http.StatusForbidden {
		t.Fatalf("denied status = %d, want 403", denyResp.StatusCode)
	}
	var pe ProtocolError
	if err := json.Unmarshal(denyBody, &pe); err != nil || pe.Code != ErrCodeForbidden {
		t.Fatalf("denied error = (%q, %v), want code 4", string(denyBody), err)
	}
}

func TestConcurrentSendAndCloseStress(t *testing.T) {
	srv, ts := newEchoTestServer(t, Config{
		PingInterval: 5 * time.Second,
		PingTimeout:  2 * time.Second,
	})

	doneClose := make(chan struct{}, 1)
	srv.OnConnection(func(sock *Socket) {
		sock.OnMessage(func(msg Message) {
			_ = sock.SendMessage(msg)
		})
		sock.OnClose(func(reason CloseReason, err error) {
			select {
			case doneClose <- struct{}{}:
			default:
			}
		})
	})

	ctx := context.Background()
	ws, _, err := websocket.Dial(ctx, wsURL(ts.URL)+"/engine.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatalf("WS dial: %v", err)
	}
	defer ws.CloseNow()
	_, _, _ = ws.Read(ctx) // open

	// Concurrent writers from multiple goroutines + reader
	const senders = 8
	const perSender = 20
	var wg sync.WaitGroup
	wg.Add(senders)
	for i := 0; i < senders; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perSender; j++ {
				_ = ws.Write(ctx, websocket.MessageText, []byte("4ping"))
			}
		}()
	}

	received := 0
	for received < senders*perSender {
		_, data, err := ws.Read(ctx)
		if err != nil {
			t.Fatalf("WS read at %d: %v", received, err)
		}
		if string(data) == "4ping" {
			received++
		}
	}
	wg.Wait()

	_ = ws.Close(websocket.StatusNormalClosure, "")
	select {
	case <-doneClose:
	case <-time.After(time.Second):
		t.Fatalf("OnClose not invoked")
	}
}
