package socketio

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/coder/websocket"
)

func TestSocketIOAllSocketsAndParentNamespaceFetchSockets(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	mainConnCh := make(chan string, 4)
	orgConnCh := make(chan string, 4)
	teamConnCh := make(chan string, 4)

	srv.OnConnection(func(s *Socket) {
		_ = s.Join("lobby")
		mainConnCh <- s.ID()
	})
	// OfRegExp with optional onConn callback!
	parent := srv.OfRegExp(regexp.MustCompile(`^/org/\d+$`), func(s *Socket) {
		_ = s.Join("org-room")
		orgConnCh <- s.ID()
	})
	// OfMatch with optional onConn callback!
	srv.OfMatch(func(name string, auth json.RawMessage) bool {
		return strings.HasPrefix(name, "/team/")
	}, func(s *Socket) {
		_ = s.Join("team-room")
		teamConnCh <- s.ID()
	})

	// Connect 2 clients to "/" and 1 each to /org/1, /org/2, /team/alpha.
	c1, _ := dialSocketIOWS(t, ts.URL, "")
	defer c1.conn.CloseNow()
	_ = c1.connectMain("")
	sid1 := <-mainConnCh

	c2, _ := dialSocketIOWS(t, ts.URL, "")
	defer c2.conn.CloseNow()
	_ = c2.connectMain("")
	sid2 := <-mainConnCh

	c3, _ := dialSocketIOWS(t, ts.URL, "")
	defer c3.conn.CloseNow()
	c3.sendText("40/org/1")
	_, r3 := c3.readNonPing()
	if !strings.HasPrefix(r3, "40/org/1,") {
		t.Fatalf("connect /org/1 failed: %q", r3)
	}
	org1SID := <-orgConnCh

	c4, _ := dialSocketIOWS(t, ts.URL, "")
	defer c4.conn.CloseNow()
	c4.sendText("40/org/2")
	_, r4 := c4.readNonPing()
	if !strings.HasPrefix(r4, "40/org/2,") {
		t.Fatalf("connect /org/2 failed: %q", r4)
	}
	org2SID := <-orgConnCh

	c5, _ := dialSocketIOWS(t, ts.URL, "")
	defer c5.conn.CloseNow()
	c5.sendText("40/team/alpha")
	_, r5 := c5.readNonPing()
	if !strings.HasPrefix(r5, "40/team/alpha,") {
		t.Fatalf("connect /team/alpha failed: %q", r5)
	}
	teamSID := <-teamConnCh

	// 1. Server.AllSockets() & Namespace.AllSockets() return sorted IDs of "/".
	wantMain := []string{sid1, sid2}
	if sid1 > sid2 {
		wantMain = []string{sid2, sid1}
	}
	gotServerAll := srv.AllSockets()
	gotNspAll := srv.Of("/").AllSockets()
	if len(gotServerAll) != 2 || gotServerAll[0] != wantMain[0] || gotServerAll[1] != wantMain[1] {
		t.Fatalf("srv.AllSockets() = %v, want %v", gotServerAll, wantMain)
	}
	if len(gotNspAll) != 2 || gotNspAll[0] != wantMain[0] || gotNspAll[1] != wantMain[1] {
		t.Fatalf("nsp.AllSockets() = %v, want %v", gotNspAll, wantMain)
	}
	if got := srv.Of("/team/alpha").AllSockets(); len(got) != 1 || got[0] != teamSID {
		t.Fatalf("team.AllSockets() = %v, want [%s]", got, teamSID)
	}

	// 2. ParentNamespace.AllSockets() & ParentNamespace.FetchSockets(ctx) aggregate across /org/1 and /org/2!
	wantOrg := []string{org1SID, org2SID}
	if org1SID > org2SID {
		wantOrg = []string{org2SID, org1SID}
	}
	gotParentAll := parent.AllSockets()
	if len(gotParentAll) != 2 || gotParentAll[0] != wantOrg[0] || gotParentAll[1] != wantOrg[1] {
		t.Fatalf("parent.AllSockets() = %v, want %v", gotParentAll, wantOrg)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	fetched, err := parent.FetchSockets(ctx)
	if err != nil || len(fetched) != 2 {
		t.Fatalf("parent.FetchSockets() = (len=%d, err=%v), want 2/nil", len(fetched), err)
	}
	fetchedRoom, err := parent.To("org-room").FetchSockets(ctx)
	if err != nil || len(fetchedRoom) != 2 {
		t.Fatalf("parent.To(org-room).FetchSockets() = (len=%d, err=%v), want 2/nil", len(fetchedRoom), err)
	}
	fetchedEmpty, err := parent.To("no-such-room").FetchSockets(ctx)
	if err != nil || len(fetchedEmpty) != 0 {
		t.Fatalf("parent.To(no-such-room).FetchSockets() = (len=%d, err=%v), want 0/nil", len(fetchedEmpty), err)
	}
}

func TestSocketIOCleanupEmptyOverrideAndRuntimeToggle(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		CleanupEmptyChildNamespaces: true,
		Engine:                      engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	// Parent /keep/* explicitly disables cleanup even though Config.CleanupEmptyChildNamespaces == true!
	keepParent := srv.OfRegExp(regexp.MustCompile(`^/keep/[^/]+$`)).SetCleanupEmpty(false)
	// Parent /drop/* inherits Config.CleanupEmptyChildNamespaces == true!
	srv.OfRegExp(regexp.MustCompile(`^/drop/[^/]+$`))
	// Parent /childopt/* inherits global true, EXCEPT /childopt/sticky overrides via SetCleanupEmpty(false)!
	srv.OfRegExp(regexp.MustCompile(`^/childopt/[^/]+$`))

	connectNsp := func(nsp string) (*testWSClient, string) {
		c, _ := dialSocketIOWS(t, ts.URL, "")
		c.sendText("40" + nsp)
		_, resp := c.readNonPing()
		if !strings.HasPrefix(resp, "40"+nsp) {
			t.Fatalf("connect %s failed: %q", nsp, resp)
		}
		var payload struct {
			SID string `json:"sid"`
		}
		comma := strings.IndexByte(resp, ',')
		_ = json.Unmarshal([]byte(resp[comma+1:]), &payload)
		return c, payload.SID
	}

	// 1. /keep/1 must NOT be cleaned up after disconnect because keepParent.SetCleanupEmpty(false) overrides Config true!
	ck, _ := connectNsp("/keep/1")
	time.Sleep(15 * time.Millisecond)
	_ = ck.conn.CloseNow()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.Of("/keep/1").Count() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	if len(keepParent.Children()) != 1 || srv.Of("/keep/1") == nil {
		t.Fatalf("expected /keep/1 preserved by parent.SetCleanupEmpty(false), children=%d", len(keepParent.Children()))
	}

	// 2. /drop/1 MUST be cleaned up after disconnect because Config.CleanupEmptyChildNamespaces == true!
	cd, _ := connectNsp("/drop/1")
	time.Sleep(15 * time.Millisecond)
	_ = cd.conn.Close(websocket.StatusNormalClosure, "")
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(srv.OfRegExp(regexp.MustCompile(`^/drop/[^/]+$`)).Children()) == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if srv.getNamespace("/drop/1") != nil {
		t.Fatalf("expected /drop/1 cleaned up under Config.CleanupEmptyChildNamespaces=true")
	}

	// 3. Per-child SetCleanupEmpty(false) overrides global true!
	// Prepare child before connecting so we can attach SetCleanupEmpty(false) right away!
	sticky := srv.Of("/childopt/sticky").SetCleanupEmpty(false)
	cs, _ := connectNsp("/childopt/sticky")
	time.Sleep(15 * time.Millisecond)
	_ = cs.conn.Close(websocket.StatusNormalClosure, "")
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && sticky.Count() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	if srv.getNamespace("/childopt/sticky") == nil {
		t.Fatalf("expected /childopt/sticky preserved by child.SetCleanupEmpty(false)")
	}

	// 4. Runtime toggle SetCleanupEmptyChildNamespaces(false) -> /drop/3 preserved!
	srv.SetCleanupEmptyChildNamespaces(false)
	cd3, _ := connectNsp("/drop/3")
	time.Sleep(15 * time.Millisecond)
	_ = cd3.conn.Close(websocket.StatusNormalClosure, "")
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && srv.getNamespace("/drop/3").Count() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	if srv.getNamespace("/drop/3") == nil {
		t.Fatalf("expected /drop/3 preserved after runtime SetCleanupEmptyChildNamespaces(false)")
	}
}

func TestSocketIOHandshakePreservesRawQueryAndDefaultSecure(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	defer srv.Close()

	gotHSCh := make(chan Handshake, 1)
	srv.OnConnection(func(s *Socket) {
		gotHSCh <- s.Handshake()
	})

	c, _ := dialSocketIOWS(t, ts.URL, "room=alpha&token=xyz")
	defer c.conn.CloseNow()
	_ = c.connectMain("")

	hs := <-gotHSCh
	if hs.Query.Get("room") != "alpha" || hs.Query.Get("token") != "xyz" {
		t.Fatalf("custom query params missing: %v", hs.Query)
	}
	// Official Socket.IO preserves raw Engine.IO query parameters (EIO, transport) in Handshake.Query!
	if hs.Query.Get("EIO") != "4" || hs.Query.Get("transport") != "websocket" {
		t.Fatalf("expected Handshake.Query to preserve raw EIO/transport params, got %v", hs.Query)
	}
	if hs.Secure {
		t.Fatalf("plain HTTP connection should have Secure=false, got true")
	}

	// buildHandshake(nil, ...) must default Secure=true (matching official socket.ts:208)!
	hsNil := buildHandshake(nil, json.RawMessage(`{}`))
	if !hsNil.Secure {
		t.Fatalf("buildHandshake(nil) Secure = false, want true")
	}
}

func TestSocketIOHTTPMiddleware(t *testing.T) {
	srv := NewServer(Config{
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"https://ui.test"},
		},
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
		HTTPMiddlewares: []engineio.HTTPMiddleware{
			func(w http.ResponseWriter, r *http.Request) bool {
				w.Header().Set("X-Gateway", "p0")
				if r.URL.Path == "/socket.io/" && r.URL.Query().Get("deny") == "1" {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":"blocked"}`))
					return true
				}
				return false
			},
		},
	})
	var runtimeCalled atomic.Int32
	srv.UseHTTP(func(w http.ResponseWriter, r *http.Request) bool {
		runtimeCalled.Add(1)
		w.Header().Set("X-Runtime", "ok")
		return false
	})
	ts := httptest.NewServer(srv)
	defer func() {
		_ = srv.Close()
		ts.Close()
	}()

	// 1. HTTPMiddleware intercepts /socket.io/?deny=1 with 401 JSON + CORS header + X-Gateway!
	reqDeny, _ := http.NewRequest(http.MethodGet, ts.URL+"/socket.io/?EIO=4&transport=polling&deny=1", nil)
	reqDeny.Header.Set("Origin", "https://ui.test")
	respDeny, err := http.DefaultClient.Do(reqDeny)
	if err != nil {
		t.Fatalf("deny GET: %v", err)
	}
	bDeny, _ := io.ReadAll(respDeny.Body)
	respDeny.Body.Close()
	if respDeny.StatusCode != http.StatusUnauthorized || string(bDeny) != `{"error":"blocked"}` ||
		respDeny.Header.Get("X-Gateway") != "p0" || respDeny.Header.Get("Access-Control-Allow-Origin") != "https://ui.test" {
		t.Fatalf("socketio HTTPMiddleware reject = (%d, %q, gw=%q, acao=%q)", respDeny.StatusCode, string(bDeny), respDeny.Header.Get("X-Gateway"), respDeny.Header.Get("Access-Control-Allow-Origin"))
	}
	if runtimeCalled.Load() != 0 {
		t.Fatalf("runtime HTTPMiddleware should not run after earlier middleware handled request")
	}

	// 2. Allowed through both HTTPMiddlewares -> 200 + X-Gateway & X-Runtime headers!
	reqOK, _ := http.NewRequest(http.MethodGet, ts.URL+"/socket.io/?EIO=4&transport=polling", nil)
	reqOK.Header.Set("Origin", "https://ui.test")
	respOK, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatalf("ok GET: %v", err)
	}
	_, _ = io.ReadAll(respOK.Body)
	respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK || respOK.Header.Get("X-Gateway") != "p0" || respOK.Header.Get("X-Runtime") != "ok" {
		t.Fatalf("socketio HTTPMiddleware allow = (%d, gw=%q, rt=%q)", respOK.StatusCode, respOK.Header.Get("X-Gateway"), respOK.Header.Get("X-Runtime"))
	}
	if runtimeCalled.Load() != 1 {
		t.Fatalf("expected runtime HTTPMiddleware to run once on allowed request, got %d", runtimeCalled.Load())
	}
}
