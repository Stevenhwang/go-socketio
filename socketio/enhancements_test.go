package socketio

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type customTagParser struct {
	DefaultParser
	tag string
}

func (p customTagParser) NewEncoder() PacketEncoder {
	return customTagEncoder{inner: p.DefaultParser.NewEncoder(), tag: p.tag}
}

type customTagEncoder struct {
	inner PacketEncoder
	tag   string
}

func (e customTagEncoder) Encode(pkt Packet) ([]EncodedItem, error) {
	items, err := e.inner.Encode(pkt)
	if err != nil || len(items) != 1 {
		return items, err
	}
	return []EncodedItem{{Text: strings.Replace(items[0].Text, `"hello"`, `"`+e.tag+`"`, 1)}}, nil
}

func TestSocketIOEnhancementsTimeoutsStripPrefixSetParserCSRCapAndGenerics(t *testing.T) {
	// 1. ReadHeaderTimeout & IdleTimeout on ListenAndServe / ListenAndServeTLS (default, custom, negative).
	srvDef := NewServer(Config{})
	done := make(chan error, 1)
	go func() { done <- srvDef.ListenAndServe("127.0.0.1:0") }()
	waitForCondition(t, time.Second, func() bool {
		return srvDef.HTTPServer() != nil && srvDef.HTTPServer().ReadHeaderTimeout == defaultReadHeaderTimeout
	}, "default ReadHeaderTimeout applied")
	if srvDef.HTTPServer().IdleTimeout != 0 {
		t.Fatalf("expected default IdleTimeout 0, got %v", srvDef.HTTPServer().IdleTimeout)
	}
	_ = srvDef.Close()
	<-done

	srvCustomTO := NewServer(Config{
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       30 * time.Second,
	})
	done2 := make(chan error, 1)
	go func() { done2 <- srvCustomTO.ListenAndServe("127.0.0.1:0") }()
	waitForCondition(t, time.Second, func() bool {
		return srvCustomTO.HTTPServer() != nil
	}, "custom timeout server started")
	if srvCustomTO.HTTPServer().ReadHeaderTimeout != 2*time.Second || srvCustomTO.HTTPServer().IdleTimeout != 30*time.Second {
		t.Fatalf("unexpected custom timeouts: rht=%v idle=%v", srvCustomTO.HTTPServer().ReadHeaderTimeout, srvCustomTO.HTTPServer().IdleTimeout)
	}
	_ = srvCustomTO.Close()
	<-done2

	srvNegTO := NewServer(Config{ReadHeaderTimeout: -1, IdleTimeout: -1})
	done3 := make(chan error, 1)
	go func() { done3 <- srvNegTO.ListenAndServe("127.0.0.1:0") }()
	waitForCondition(t, time.Second, func() bool {
		return srvNegTO.HTTPServer() != nil
	}, "negative timeout server started")
	if srvNegTO.HTTPServer().ReadHeaderTimeout != 0 || srvNegTO.HTTPServer().IdleTimeout != 0 {
		t.Fatalf("expected negative timeouts clamped to 0, got rht=%v idle=%v", srvNegTO.HTTPServer().ReadHeaderTimeout, srvNegTO.HTTPServer().IdleTimeout)
	}
	_ = srvNegTO.Close()
	<-done3

	// 2. IgnorePath: true with http.ServeMux + http.StripPrefix!
	srvStrip := NewServer(Config{IgnorePath: true})
	defer srvStrip.Close()
	srvStrip.OnConnection(func(s *Socket) {
		s.On("echo", func(args []any, ack AckFunc) {
			if ack != nil {
				ack(append([]any{"strip-ok"}, args...)...)
			}
		})
	})
	mux := http.NewServeMux()
	mux.Handle("/app/ws/", http.StripPrefix("/app/ws", srvStrip))
	tsStrip := httptest.NewServer(mux)
	defer tsStrip.Close()

	// Connect a real WebSocket client through http.StripPrefix("/app/ws", srvStrip)!
	wsURL := "ws" + strings.TrimPrefix(tsStrip.URL, "http") + "/app/ws/socket.io/?EIO=4&transport=websocket"
	cRaw, _, err := dialWSRaw(context.Background(), wsURL)
	if err != nil {
		t.Fatalf("ws dial via http.StripPrefix failed: %v", err)
	}
	defer cRaw.CloseNow()
	_, openMsg, err := readWSNonPing(context.Background(), cRaw)
	if err != nil || !strings.HasPrefix(string(openMsg), "0{") {
		t.Fatalf("expected EIO open over StripPrefix, got %q err=%v", string(openMsg), err)
	}
	_ = writeWSText(context.Background(), cRaw, `40{}`)
	_, connMsg, err := readWSNonPing(context.Background(), cRaw)
	if err != nil || !strings.HasPrefix(string(connMsg), "40{") {
		t.Fatalf("expected SIO connect over StripPrefix, got %q err=%v", string(connMsg), err)
	}
	_ = writeWSText(context.Background(), cRaw, `421["echo","world"]`)
	_, ackMsg, err := readWSNonPing(context.Background(), cRaw)
	if err != nil || !strings.Contains(string(ackMsg), "strip-ok") || !strings.Contains(string(ackMsg), "world") {
		t.Fatalf("expected strip-ok ack over StripPrefix, got %q err=%v", string(ackMsg), err)
	}

	// 3. Server.SetParser(p) & SetParser(nil) apply across all namespaces!
	srvParser := NewServer(Config{})
	defer srvParser.Close()
	nspExisting := srvParser.Of("/existing")
	srvParser.SetParser(customTagParser{tag: "custom-tag"})
	if srvParser.Parser() == nil || nspExisting.Parser() == nil {
		t.Fatal("expected non-nil custom parser on server and existing namespace")
	}
	if items, err := nspExisting.Parser().NewEncoder().Encode(Packet{Type: PacketEvent, Data: []any{"hello"}}); err != nil || !strings.Contains(items[0].Text, "custom-tag") {
		t.Fatalf("expected custom parser active on existing namespace, got %+v err=%v", items, err)
	}
	srvParser.SetParser(nil) // resets cleanly to DefaultParser{}
	if items, err := srvParser.Parser().NewEncoder().Encode(Packet{Type: PacketEvent, Data: []any{"hello"}}); err != nil || !strings.Contains(items[0].Text, `"hello"`) {
		t.Fatalf("expected DefaultParser restored after SetParser(nil), got %+v err=%v", items, err)
	}

	// 4. RecoveryConfig.MaxPacketsPerNamespace & SessionAwareAdapter.SetMaxPacketsPerNamespace / MaxPacketsPerNamespace!
	srvCSR := NewServer(Config{
		ConnectionStateRecovery: RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: time.Minute,
			MaxPacketsPerNamespace:   3,
		},
	})
	defer srvCSR.Close()
	sa := NewSessionAwareAdapter(srvCSR.Sockets(), time.Minute)
	if sa.MaxPacketsPerNamespace() != defaultRecoveryMaxPackets {
		t.Fatalf("expected default maxPacketsPerNamespace=%d, got %d", defaultRecoveryMaxPackets, sa.MaxPacketsPerNamespace())
	}
	sa.SetMaxPacketsPerNamespace(3)
	if sa.MaxPacketsPerNamespace() != 3 {
		t.Fatalf("expected maxPacketsPerNamespace=3, got %d", sa.MaxPacketsPerNamespace())
	}
	for i := 1; i <= 5; i++ {
		sa.RecordPacketWithOffset("off-"+string(rune('0'+i)), []any{"ev", i}, BroadcastOptions{})
	}
	sa.recMu.Lock()
	pktLen := len(sa.packets)
	firstID := sa.packets[0].id
	lastID := sa.packets[len(sa.packets)-1].id
	sa.recMu.Unlock()
	if pktLen != 3 || firstID != "off-3" || lastID != "off-5" {
		t.Fatalf("expected packets trimmed to [off-3..off-5], got len=%d first=%s last=%s", pktLen, firstID, lastID)
	}
	// Shrinking cap immediately trims existing buffer.
	sa.SetMaxPacketsPerNamespace(2)
	sa.recMu.Lock()
	pktLen2 := len(sa.packets)
	firstID2 := sa.packets[0].id
	sa.recMu.Unlock()
	if pktLen2 != 2 || firstID2 != "off-4" {
		t.Fatalf("expected shrink to [off-4..off-5], got len=%d first=%s", pktLen2, firstID2)
	}
	// Negative disables cap; 0 restores default 1000.
	sa.SetMaxPacketsPerNamespace(-1)
	if sa.MaxPacketsPerNamespace() != -1 {
		t.Fatalf("expected -1, got %d", sa.MaxPacketsPerNamespace())
	}
	sa.SetMaxPacketsPerNamespace(0)
	if sa.MaxPacketsPerNamespace() != defaultRecoveryMaxPackets {
		t.Fatalf("expected default restored, got %d", sa.MaxPacketsPerNamespace())
	}

	// 5. Generic helpers: EmitWithAckAs[T], EmitWithAckArgsAs[T], SocketDataAs[T], RemoteSocketDataAs[T].
	type userInfo struct {
		ID   int
		Name string
	}
	var liveSock atomic.Pointer[Socket]
	srvGen := NewServer(Config{PingInterval: 5 * time.Second, PingTimeout: 5 * time.Second})
	defer srvGen.Close()
	srvGen.OnConnection(func(s *Socket) {
		s.SetData(userInfo{ID: 42, Name: "alice"})
		liveSock.Store(s)
	})
	tsGen := httptest.NewServer(srvGen)
	defer tsGen.Close()

	cli, _ := dialSocketIO(t, tsGen.URL, "/", `{}`)
	defer cli.conn.CloseNow()
	waitForCondition(t, time.Second, func() bool { return liveSock.Load() != nil }, "socket connected for generics test")
	sock := liveSock.Load()

	// SocketDataAs[T] & RemoteSocketDataAs[T] (positive, mismatch, nil).
	if u, ok := SocketDataAs[userInfo](sock); !ok || u.ID != 42 || u.Name != "alice" {
		t.Fatalf("unexpected SocketDataAs match: %+v ok=%v", u, ok)
	}
	if _, ok := SocketDataAs[string](sock); ok {
		t.Fatal("expected SocketDataAs[string] false on userInfo")
	}
	if _, ok := SocketDataAs[userInfo](nil); ok {
		t.Fatal("expected SocketDataAs on nil socket false")
	}
	rs := &RemoteSocket{ID: sock.ID(), Data: userInfo{ID: 7, Name: "bob"}}
	if ru, ok := RemoteSocketDataAs[userInfo](rs); !ok || ru.ID != 7 {
		t.Fatalf("unexpected RemoteSocketDataAs match: %+v ok=%v", ru, ok)
	}
	if _, ok := RemoteSocketDataAs[int](rs); ok {
		t.Fatal("expected RemoteSocketDataAs[int] false")
	}
	if _, ok := RemoteSocketDataAs[userInfo](nil); ok {
		t.Fatal("expected RemoteSocketDataAs(nil) false")
	}

	// Client responder for typed ACKs.
	go func() {
		for {
			_, frame, err := readWSNonPing(context.Background(), cli.conn)
			if err != nil {
				return
			}
			str := string(frame)
			if !strings.HasPrefix(str, "42") {
				continue
			}
			rest := str[2:]
			idx := strings.IndexByte(rest, '[')
			if idx <= 0 {
				continue
			}
			ackID := rest[:idx]
			payload := rest[idx:]
			switch {
			case strings.HasPrefix(payload, `["ask-str"`):
				_ = writeWSText(context.Background(), cli.conn, "43"+ackID+`["typed-ok"]`)
			case strings.HasPrefix(payload, `["ask-empty"`):
				_ = writeWSText(context.Background(), cli.conn, "43"+ackID+`[]`)
			case strings.HasPrefix(payload, `["ask-wrong"`):
				_ = writeWSText(context.Background(), cli.conn, "43"+ackID+`[12345]`)
			case strings.HasPrefix(payload, `["ask-multi"`):
				_ = writeWSText(context.Background(), cli.conn, "43"+ackID+`["a","b"]`)
			case strings.HasPrefix(payload, `["ask-multi-bad"`):
				_ = writeWSText(context.Background(), cli.conn, "43"+ackID+`["a",99]`)
			}
		}
	}()

	// EmitWithAckAs[string] success, empty nil ACK, type mismatch, nil socket.
	if got, err := EmitWithAckAs[string](context.Background(), sock, "ask-str"); err != nil || got != "typed-ok" {
		t.Fatalf("unexpected EmitWithAckAs[string]: got=%q err=%v", got, err)
	}
	if got, err := EmitWithAckAs[string](context.Background(), sock, "ask-empty"); err != nil || got != "" {
		t.Fatalf("unexpected EmitWithAckAs empty: got=%q err=%v", got, err)
	}
	if _, err := EmitWithAckAs[string](context.Background(), sock, "ask-wrong"); err == nil {
		t.Fatal("expected type mismatch error in EmitWithAckAs[string] on int ack")
	}
	if _, err := EmitWithAckAs[string](context.Background(), nil, "ask-str"); err == nil {
		t.Fatal("expected error on nil socket in EmitWithAckAs")
	}

	// EmitWithAckArgsAs[string] success, type mismatch, nil socket.
	if got, err := EmitWithAckArgsAs[string](context.Background(), sock, "ask-multi"); err != nil || len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("unexpected EmitWithAckArgsAs[string]: got=%#v err=%v", got, err)
	}
	if _, err := EmitWithAckArgsAs[string](context.Background(), sock, "ask-multi-bad"); err == nil {
		t.Fatal("expected type mismatch error in EmitWithAckArgsAs[string]")
	}
	if _, err := EmitWithAckArgsAs[string](context.Background(), nil, "ask-multi"); err == nil {
		t.Fatal("expected error on nil socket in EmitWithAckArgsAs")
	}
	// Also verify EmitWithAckArgsAs with nil element decodes to zero value!
	if got, err := EmitWithAckArgsAs[string](context.Background(), sock, "ask-empty"); err != nil || len(got) != 0 {
		t.Fatalf("unexpected EmitWithAckArgsAs empty: got=%#v err=%v", got, err)
	}
	_ = errors.New("keep errors import")
}
