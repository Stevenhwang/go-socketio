package socketio_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
	"github.com/coder/websocket"
)

func ExampleServer() {
	srv := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
		},
	})
	defer srv.Close()

	// Authentication middleware returning structured ConnectError.Data on failure.
	srv.Use(func(s *socketio.Socket, next func(err error)) {
		if token, _ := s.Handshake().Auth["token"].(string); token != "secret" {
			next(socketio.ConnectError{
				Message: "unauthorized",
				Data:    map[string]any{"code": 401},
			})
			return
		}
		next(nil)
	})

	srv.OnConnection(func(s *socketio.Socket) {
		_ = s.Join("lobby")
		_ = s.Emit("welcome", "hello from server")

		s.On("chat", func(args []any, ack socketio.AckFunc) {
			if len(args) > 0 {
				_ = srv.To("lobby").Emit("chat", args[0])
			}
			if ack != nil {
				ack("ack-ok")
			}
		})
	})

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Connect a Socket.IO v5 client over WebSocket.
	ctx := context.Background()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		panic(err)
	}
	defer conn.CloseNow()

	_, _, _ = conn.Read(ctx) // Engine.IO open packet
	_ = conn.Write(ctx, websocket.MessageText, []byte(`40{"token":"secret"}`))
	_, _, _ = conn.Read(ctx) // Socket.IO CONNECT packet
	_, welcomeFrame, _ := conn.Read(ctx)
	_ = conn.Write(ctx, websocket.MessageText, []byte(`420["chat","hi"]`))
	_, chatFrame, _ := conn.Read(ctx)
	_, ackFrame, _ := conn.Read(ctx)

	// With ConnectionStateRecovery enabled, non-volatile server-emitted events append a recovery offset string.
	fmt.Printf("protocol=%d welcome=%t chat=%t ack=%s\n",
		socketio.Protocol,
		strings.HasPrefix(string(welcomeFrame), `42["welcome","hello from server",`),
		strings.HasPrefix(string(chatFrame), `42["chat","hi",`),
		string(ackFrame))
	// Output: protocol=5 welcome=true chat=true ack=430["ack-ok"]
}

func ExampleNewClusterEmitter() {
	bus := socketio.NewInMemoryClusterBus()

	srvA := socketio.NewServer(socketio.Config{
		Adapter: socketio.NewClusterAdapterFactory(bus, socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
	})
	defer srvA.Close()

	srvB := socketio.NewServer(socketio.Config{
		Adapter: socketio.NewClusterAdapterFactory(bus, socketio.ClusterAdapterOptions{
			HeartbeatInterval: 50 * time.Millisecond,
			HeartbeatTimeout:  500 * time.Millisecond,
		}),
	})
	defer srvB.Close()

	// Standalone emitter broadcasting to both cluster nodes without an HTTP server.
	emitter := socketio.NewClusterEmitter(bus, "/")
	if err := emitter.To("room-1").Emit("notice", "hello cluster"); err != nil {
		panic(err)
	}
	fmt.Println("emitted via ClusterEmitter")
	// Output: emitted via ClusterEmitter
}

func ExampleServer_netHTTP() {
	sio := socketio.NewServer(socketio.Config{
		Path:                 "/socket.io",
		DisableTrailingSlash: true,
	})
	defer sio.Close()

	sio.OnConnection(func(s *socketio.Socket) {
		s.On("join", func(args []any, ack socketio.AckFunc) {
			for _, a := range args {
				if room, ok := a.(string); ok && room != "" {
					_ = s.Join(room)
				}
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})
	})

	// Share a single *http.Server and *http.ServeMux with REST endpoints.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
		_ = sio.To("lobby").Emit("alert", "from-rest")
		w.WriteHeader(http.StatusAccepted)
	})
	// Register both "/socket.io" and "/socket.io/" to avoid ServeMux 301 redirects.
	mux.Handle("/socket.io", sio)
	mux.Handle("/socket.io/", sio)

	ts := httptest.NewServer(mux)
	defer ts.Close()

	// Verify REST endpoint and Socket.IO handshake work together on the same http.Server.
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		panic(err)
	}
	buf := make([]byte, 2)
	_, _ = resp.Body.Read(buf)
	resp.Body.Close()

	// Also demonstrates Bind(engineio.Server) when custom Engine.IO middleware is desired.
	eio := engineio.NewServer(engineio.Config{Path: "/realtime"})
	bound := socketio.NewServer(socketio.Config{}).Bind(eio)
	defer bound.Close()

	fmt.Printf("health=%s boundPath=%s\n", string(buf), bound.Path())
	// Output: health=ok boundPath=/realtime
}
