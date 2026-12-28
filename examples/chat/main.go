// Command chat runs a Socket.IO v5 chat server demonstrating authentication
// middleware, rooms, broadcasting, bidirectional acknowledgements, binary
// payloads, dynamic namespaces, and Connection State Recovery.
//
// Run:
//
//	go run ./examples/chat -addr :3000 -token secret
//
// Connect with any official Socket.IO v4 client (e.g. socket.io-client v4.8.x):
//
//	const socket = io("http://localhost:3000", { auth: { token: "secret" } });
//	socket.emit("join", "lobby", console.log);
//	socket.emit("message", "lobby", "hello", console.log);
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	addr := flag.String("addr", ":3000", "HTTP listen address")
	token := flag.String("token", "secret", "expected auth.token value (empty disables auth)")
	flag.Parse()

	srv := socketio.NewServer(socketio.Config{
		Path:              "/socket.io",
		PingInterval:      25 * time.Second,
		PingTimeout:       20 * time.Second,
		MaxHTTPBufferSize: 1_000_000,
		CORS: &socketio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		ConnectionStateRecovery: socketio.RecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 2 * time.Minute,
		},
	})
	defer srv.Close()

	// Root namespace authentication middleware.
	srv.Use(func(s *socketio.Socket, next func(err error)) {
		if *token != "" {
			got, _ := s.Handshake().Auth["token"].(string)
			if got != *token {
				next(socketio.ConnectError{
					Message: "unauthorized",
					Data:    map[string]any{"code": 401, "details": "invalid token"},
				})
				return
			}
		}
		next(nil)
	})

	registerChatHandlers := func(nsp *socketio.Namespace) {
		nsp.OnConnection(func(s *socketio.Socket) {
			if s.Recovered() {
				log.Printf("[chat] recovered id=%s pid=%s rooms=%v", s.ID(), s.PID(), s.Rooms())
			} else {
				log.Printf("[chat] connected id=%s nsp=%s addr=%s", s.ID(), nsp.Name(), s.Handshake().Address)
				s.SetData(map[string]any{"joinedAt": time.Now().UTC().Format(time.RFC3339)})
			}

			s.On("join", func(args []any, ack socketio.AckFunc) {
				joined := make([]string, 0, len(args))
				for _, a := range args {
					if room, ok := a.(string); ok && strings.TrimSpace(room) != "" {
						_ = s.Join(room)
						joined = append(joined, room)
					}
				}
				if ack != nil {
					ack(map[string]any{
						"joined": joined,
						"rooms":  s.Rooms(),
					})
				}
			})

			s.On("leave", func(args []any, ack socketio.AckFunc) {
				for _, a := range args {
					if room, ok := a.(string); ok && room != "" {
						_ = s.Leave(room)
					}
				}
				if ack != nil {
					ack(s.Rooms())
				}
			})

			s.On("message", func(args []any, ack socketio.AckFunc) {
				if len(args) < 2 {
					if ack != nil {
						ack("usage: emit('message', room, text)")
					}
					return
				}
				room, _ := args[0].(string)
				text := args[1]
				_ = srv.Of(nsp.Name()).To(room).Emit("chat", map[string]any{
					"from": s.ID(),
					"text": text,
				})
				if ack != nil {
					ack("ok")
				}
			})

			s.On("upload-binary", func(args []any, ack socketio.AckFunc) {
				if len(args) == 0 {
					return
				}
				_ = s.Emit("echo-binary", args...)
				if ack != nil {
					ack(len(args))
				}
			})

			s.On("ask-client", func(args []any, ack socketio.AckFunc) {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				res, err := s.EmitWithAck(ctx, "confirm", args...)
				if err != nil {
					if ack != nil {
						ack("ERR:" + err.Error())
					}
					return
				}
				if ack != nil {
					ack(res)
				}
			})

			s.OnDisconnect = func(reason socketio.DisconnectReason, _ any) {
				log.Printf("[chat] disconnected id=%s reason=%s", s.ID(), reason)
			}
		})
	}

	registerChatHandlers(srv.Sockets())
	registerChatHandlers(srv.Of("/admin"))

	// Dynamic namespaces matching "/rooms/<name>".
	srv.OnNewNamespace(func(child *socketio.Namespace) {
		if strings.HasPrefix(child.Name(), "/rooms/") {
			registerChatHandlers(child)
		}
	})
	srv.OfRegexp(regexp.MustCompile(`^/rooms/[a-z0-9-]+$`))

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[chat] listening on %s (path /socket.io, token=%q)", *addr, *token)
		errCh <- srv.ListenAndServe(*addr)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Fatal(err)
		}
	case sig := <-sigCh:
		log.Printf("[chat] shutting down on %s", sig)
		_ = srv.Shutdown(context.Background())
	}
}
