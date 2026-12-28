package redisbus

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"
)

var testKeySeq atomic.Uint64

func redisURLFromEnv() string {
	return os.Getenv("REDIS_URL")
}

// uniqueTestPrefix returns a unique Redis channel/key prefix per test so parallel/sequential
// tests never interfere even when sharing an external REDIS_URL server.
func uniqueTestPrefix(t *testing.T, kind string) string {
	t.Helper()
	return fmt.Sprintf("gosio:test:%s:%d", kind, testKeySeq.Add(1))
}

// newTestRedisClient returns a Redis client connected to either REDIS_URL (if set)
// or a fresh ephemeral local redis-server process started on an available port.
// Skips the test cleanly if neither is available.
func newTestRedisClient(t *testing.T) redis.UniversalClient {
	t.Helper()

	if rawURL := os.Getenv("REDIS_URL"); rawURL != "" {
		opts, err := redis.ParseURL(rawURL)
		if err != nil {
			t.Fatalf("invalid REDIS_URL %q: %v", rawURL, err)
		}
		c := redis.NewClient(opts)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.Ping(ctx).Err(); err != nil {
			_ = c.Close()
			t.Fatalf("ping REDIS_URL failed: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("REDIS_URL not set and redis-server binary not found; skipping Redis integration test")
	}

	port := freeTCPPort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	cmd := exec.Command(bin,
		"--port", strconv.Itoa(port),
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "no",
		"--loglevel", "warning",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start ephemeral redis-server: %v", err)
	}

	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	c := redis.NewClient(&redis.Options{Addr: addr})
	waitForRedisReady(t, c)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free tcp port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func waitForRedisReady(t *testing.T, c redis.UniversalClient) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := c.Ping(ctx).Err()
		cancel()
		if err == nil {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("ephemeral redis-server did not become ready in time")
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, desc)
}

func dialTestSocketIO(t *testing.T, httpURL string, nsp string, authJSON string) (*websocket.Conn, string) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	_, openRaw, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openRaw), "0{") {
		_ = conn.CloseNow()
		t.Fatalf("expected EIO open packet, got %q err=%v", string(openRaw), err)
	}

	connectMsg := "40"
	if nsp != "" && nsp != "/" {
		connectMsg += nsp + ","
	}
	if authJSON != "" {
		connectMsg += authJSON
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(connectMsg)); err != nil {
		_ = conn.CloseNow()
		t.Fatalf("write connect failed: %v", err)
	}

	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			_ = conn.CloseNow()
			t.Fatalf("read connect response failed: %v", err)
		}
		s := string(msg)
		if s == "2" {
			_ = conn.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		return conn, s
	}
}

func dialTestSocketIOAllowReplay(t *testing.T, httpURL string, nsp string, authJSON string) (*websocket.Conn, string) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(httpURL, "http") + "/socket.io/?EIO=4&transport=websocket"
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })

	_, openRaw, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(openRaw), "0{") {
		_ = conn.CloseNow()
		t.Fatalf("expected EIO open packet, got %q err=%v", string(openRaw), err)
	}

	connectMsg := "40"
	if nsp != "" && nsp != "/" {
		connectMsg += nsp + ","
	}
	if authJSON != "" {
		connectMsg += authJSON
	}
	if err := conn.Write(ctx, websocket.MessageText, []byte(connectMsg)); err != nil {
		_ = conn.CloseNow()
		t.Fatalf("write connect failed: %v", err)
	}

	// Wait for Engine.IO open confirmation from WS transport ("3probe" -> "2probe" or noop "6")?
	// Note: on direct WS, Engine.IO server sends "0{...}", then upon Socket.IO CONNECT may write
	// missed packets BEFORE or AFTER the Socket.IO CONNECT packet ("40{...}"), so read the first
	// non-ping message directly (matching socketio/p0_core_regression_test.go:517).
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			_ = conn.CloseNow()
			t.Fatalf("read first packet failed: %v", err)
		}
		s := string(msg)
		if s == "2" {
			_ = conn.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		return conn, s
	}
}

func readNonPing(t *testing.T, conn *websocket.Conn) (websocket.MessageType, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		mt, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read failed: %v", err)
		}
		if mt == websocket.MessageText && string(data) == "2" {
			_ = conn.Write(ctx, websocket.MessageText, []byte("3"))
			continue
		}
		return mt, data
	}
}

func extractTrailingOffset(frame string) string {
	idx := strings.LastIndex(frame, `","`)
	if idx == -1 || !strings.HasSuffix(frame, `"]`) {
		return ""
	}
	return frame[idx+3 : len(frame)-2]
}
