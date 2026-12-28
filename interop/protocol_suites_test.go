package interop

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

// TestInteropOfficialEngineIOv4ProtocolSuite runs the UNMODIFIED official Engine.IO v4
// protocol test suite (./socket.io/docs/engine.io-protocol/v4-test-suite/test-suite.js)
// directly against our Go engineio.Server.
func TestInteropOfficialEngineIOv4ProtocolSuite(t *testing.T) {
	_ = requireNodeAndHarness(t)
	ln := mustListenPort3000(t)
	defer ln.Close()

	srv := engineio.NewServer(engineio.Config{
		Path:              "/engine.io",
		PingInterval:      300 * time.Millisecond,
		PingTimeout:       200 * time.Millisecond,
		MaxHTTPBufferSize: 1_000_000,
	})
	defer srv.Close()

	srv.OnConnection = func(sock *engineio.Socket) {
		sock.SetOnMessage(func(msg engineio.Message) {
			if msg.IsBinary {
				sock.SendBinary(msg.Data)
			} else {
				sock.SendText(string(msg.Data))
			}
		})
	}

	httpSrv := &http.Server{Handler: srv, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	waitPortReady(t, "127.0.0.1:3000")

	suiteDir := repoRoot(t) + "/socket.io/docs/engine.io-protocol/v4-test-suite"
	runOfficialMochaSuite(t, suiteDir)
}

// TestInteropOfficialSocketIOv5ProtocolSuite runs the UNMODIFIED official Socket.IO v5
// protocol test suite (./socket.io/docs/socket.io-protocol/v5-test-suite/test-suite.js)
// directly against our Go socketio.Server.
func TestInteropOfficialSocketIOv5ProtocolSuite(t *testing.T) {
	_ = requireNodeAndHarness(t)
	ln := mustListenPort3000(t)
	defer ln.Close()

	srv := socketio.NewServer(socketio.Config{
		Path:              "/socket.io",
		PingInterval:      300 * time.Millisecond,
		PingTimeout:       200 * time.Millisecond,
		ConnectTimeout:    1000 * time.Millisecond,
		MaxHTTPBufferSize: 1_000_000,
	})
	defer srv.Close()

	registerProtocolNsp := func(nsp *socketio.Namespace) {
		nsp.OnConnection(func(s *socketio.Socket) {
			auth := s.Handshake().Auth
			if auth == nil {
				auth = map[string]any{}
			}
			_ = s.Emit("auth", auth)
			s.On("message", func(args []any, _ socketio.AckFunc) {
				_ = s.Emit("message-back", args...)
			})
			s.On("message-with-ack", func(args []any, ack socketio.AckFunc) {
				if ack != nil {
					ack(args...)
				}
			})
		})
	}

	registerProtocolNsp(srv.Sockets())
	registerProtocolNsp(srv.Of("/custom"))

	httpSrv := &http.Server{Handler: srv, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	waitPortReady(t, "127.0.0.1:3000")

	suiteDir := repoRoot(t) + "/socket.io/docs/socket.io-protocol/v5-test-suite"
	runOfficialMochaSuite(t, suiteDir)
}
