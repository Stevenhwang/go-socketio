package socketio

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func newTestSocketIOServer(t *testing.T, cfg Config) (*Server, *httptest.Server) {
	t.Helper()
	srv := NewServer(cfg)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		ts.Close()
	})
	return srv, ts
}

type testWSClient struct {
	t    *testing.T
	conn *websocket.Conn
	ctx  context.Context
}

func dialSocketIOWS(t *testing.T, httpURL string, query string) (*testWSClient, string) {
	t.Helper()
	ctx := context.Background()
	u := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	if query != "" {
		u += "&" + query
	}
	conn, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	tc := &testWSClient{t: t, conn: conn, ctx: ctx}
	t.Cleanup(func() {
		_ = conn.CloseNow()
	})
	_, openMsg, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openMsg), "0") {
		t.Fatalf("expected EIO open packet, got (%q, %v)", string(openMsg), err)
	}
	var open engineio.OpenPayload
	if err := json.Unmarshal(openMsg[1:], &open); err != nil {
		t.Fatalf("unmarshal EIO open: %v", err)
	}
	return tc, open.SID
}

func (c *testWSClient) sendText(s string) {
	c.t.Helper()
	if err := c.conn.Write(c.ctx, websocket.MessageText, []byte(s)); err != nil {
		c.t.Fatalf("ws write %q failed: %v", s, err)
	}
}

func (c *testWSClient) sendBinary(b []byte) {
	c.t.Helper()
	if err := c.conn.Write(c.ctx, websocket.MessageBinary, b); err != nil {
		c.t.Fatalf("ws write binary failed: %v", err)
	}
}

func (c *testWSClient) readPacket() (websocket.MessageType, string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()
	mt, data, err := c.conn.Read(ctx)
	if err != nil {
		c.t.Fatalf("ws read failed: %v", err)
	}
	return mt, string(data)
}

func (c *testWSClient) readNonPing() (websocket.MessageType, string) {
	c.t.Helper()
	for {
		mt, data := c.readPacket()
		if mt == websocket.MessageText && data == "2" {
			c.sendText("3")
			continue
		}
		return mt, data
	}
}

func (c *testWSClient) connectMain(authJSON string) string {
	c.t.Helper()
	if authJSON == "" {
		c.sendText("40")
	} else {
		c.sendText("40" + authJSON)
	}
	_, resp := c.readNonPing()
	if !strings.HasPrefix(resp, "40{") {
		c.t.Fatalf("expected CONNECT ack 40{...}, got %q", resp)
	}
	var payload struct {
		SID string `json:"sid"`
	}
	if err := json.Unmarshal([]byte(resp[2:]), &payload); err != nil || payload.SID == "" {
		c.t.Fatalf("invalid CONNECT ack payload %q: %v", resp, err)
	}
	return payload.SID
}

func (c *testWSClient) connectNsp(nsp string, authJSON string) string {
	c.t.Helper()
	c.sendText("40" + nsp + "," + authJSON)
	_, resp := c.readNonPing()
	prefix := "40" + nsp + ",{"
	if !strings.HasPrefix(resp, prefix) {
		c.t.Fatalf("expected CONNECT ack %s..., got %q", prefix, resp)
	}
	rest := resp[len("40"+nsp+","):]
	var payload struct {
		SID string `json:"sid"`
	}
	if err := json.Unmarshal([]byte(rest), &payload); err != nil || payload.SID == "" {
		c.t.Fatalf("invalid CONNECT ack payload %q: %v", resp, err)
	}
	return payload.SID
}

func TestBroadcastRoomsDeduplicationExceptAndEmitWithAck(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})

	connectedCh := make(chan *Socket, 3)
	srv.OnConnection(func(s *Socket) {
		connectedCh <- s
	})

	c1, _ := dialSocketIOWS(t, ts.URL, "")
	sid1 := c1.connectMain("")
	c2, _ := dialSocketIOWS(t, ts.URL, "")
	sid2 := c2.connectMain("")
	c3, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c3.connectMain("")

	socks := make(map[string]*Socket)
	for i := 0; i < 3; i++ {
		select {
		case s := <-connectedCh:
			socks[s.ID()] = s
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for 3 connections")
		}
	}

	// Verify automatic personal room == socket.ID()
	r1 := socks[sid1].Rooms()
	if len(r1) != 1 || r1[0] != sid1 {
		t.Fatalf("initial personal room = %v, want [%s]", r1, sid1)
	}

	// s1 joins roomA and roomB; s2 joins roomA
	_ = socks[sid1].Join("roomA", "roomB")
	_ = socks[sid2].Join("roomA")

	// Broadcast to (roomA, roomB) must deliver to s1 ONCE (deduplicated) and s2 ONCE, NOT s3
	_ = srv.To("roomA", "roomB").Emit("hello", 42)
	_, m1 := c1.readNonPing()
	_, m2 := c2.readNonPing()
	if m1 != `42["hello",42]` || m2 != `42["hello",42]` {
		t.Fatalf("room broadcast got m1=%q m2=%q", m1, m2)
	}

	// Broadcast from s1 excluding self -> reaches s2 and s3, NOT s1
	_ = socks[sid1].Broadcast().Emit("others", "yo")
	_, m2 = c2.readNonPing()
	_, m3 := c3.readNonPing()
	if m2 != `42["others","yo"]` || m3 != `42["others","yo"]` {
		t.Fatalf("socket.Broadcast got m2=%q m3=%q", m2, m3)
	}

	// Broadcast with ack to roomA (s1 + s2)
	ackDone := make(chan []AckResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		res, err := srv.To("roomA").EmitWithAck(ctx, "ask", "ping")
		if err != nil {
			t.Errorf("EmitWithAck failed: %v", err)
			ackDone <- nil
			return
		}
		ackDone <- res
	}()

	_, req1 := c1.readNonPing()
	_, req2 := c2.readNonPing()
	// Engine.IO '4' + Socket.IO EVENT '2' + ack id '0' -> 420["ask","ping"]
	if !strings.HasPrefix(req1, "420[") || !strings.HasPrefix(req2, "420[") {
		t.Fatalf("expected ack id 0 on broadcast, got %q and %q", req1, req2)
	}
	c1.sendText(`430["ans1"]`)
	c2.sendText(`430["ans2"]`)

	results := <-ackDone
	if len(results) != 2 {
		t.Fatalf("expected 2 ack responses, got %d", len(results))
	}
	v1, v2 := "", ""
	_ = results[0].Decode(&v1)
	_ = results[1].Decode(&v2)
	if !((v1 == "ans1" && v2 == "ans2") || (v1 == "ans2" && v2 == "ans1")) {
		t.Fatalf("unexpected ack responses: %q, %q", v1, v2)
	}

	// FetchSockets + SocketsLeave + SocketsJoin
	ctx := context.Background()
	remotes, err := srv.In("roomA").FetchSockets(ctx)
	if err != nil || len(remotes) != 2 {
		t.Fatalf("FetchSockets(roomA) = (%d, %v), want 2", len(remotes), err)
	}
	_ = srv.In("roomA").SocketsJoin("roomC")
	if len(socks[sid1].Rooms()) != 4 || len(socks[sid2].Rooms()) != 3 {
		t.Fatalf("expected roomC added: s1=%v s2=%v", socks[sid1].Rooms(), socks[sid2].Rooms())
	}
	_ = srv.In("roomA").SocketsLeave("roomC")
	if len(socks[sid1].Rooms()) != 3 || len(socks[sid2].Rooms()) != 2 {
		t.Fatalf("expected roomC removed: s1=%v s2=%v", socks[sid1].Rooms(), socks[sid2].Rooms())
	}
}

func TestDisconnectSocketsFalseVsTrue(t *testing.T) {
	srv, ts := newTestSocketIOServer(t, Config{
		Engine: engineio.Config{PingInterval: 5 * time.Second, PingTimeout: 2 * time.Second},
	})
	srv.Of("/admin")

	c, _ := dialSocketIOWS(t, ts.URL, "")
	_ = c.connectMain("")
	_ = c.connectNsp("/admin", "{}")

	// DisconnectSockets(false) on "/" namespace sends "41" while keeping /admin & Engine.IO alive!
	_ = srv.Of("/").DisconnectSockets(false)
	_, pkt := c.readNonPing()
	if pkt != "41" {
		t.Fatalf("expected namespace DISCONNECT '41', got %q", pkt)
	}

	// /admin must still work!
	_ = srv.Of("/admin").Emit("still-alive", true)
	_, pkt2 := c.readNonPing()
	if pkt2 != `42/admin,["still-alive",true]` {
		t.Fatalf("expected /admin event after / disconnect, got %q", pkt2)
	}

	// DisconnectSockets(true) on /admin sends namespace DISCONNECT packets and closes the Engine.IO transport
	_ = srv.Of("/admin").DisconnectSockets(true)
	var closeErr error
	for i := 0; i < 5; i++ {
		_, _, closeErr = c.conn.Read(c.ctx)
		if closeErr != nil {
			break
		}
	}
	if closeErr == nil {
		t.Fatalf("expected Engine.IO transport to close on DisconnectSockets(true)")
	}
}
