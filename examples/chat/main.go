package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	io := socketio.NewServer(socketio.Config{
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
	})

	// Default "/" chat namespace with simple name auth middleware
	io.Use(func(s *socketio.Socket) error {
		var auth struct {
			User string `json:"user"`
		}
		_ = s.Handshake().DecodeAuth(&auth)
		if auth.User == "" {
			return socketio.NewConnectError("user required", map[string]any{"field": "auth.user"})
		}
		s.SetData("user", auth.User)
		return nil
	})

	io.OnConnection(func(sock *socketio.Socket) {
		user, _ := sock.GetData("user")
		log.Printf("[%s] joined", user)

		sock.On("join-room", func(ev socketio.Event) {
			var room string
			_ = ev.Decode(&room)
			if room == "" {
				if ev.HasAck {
					_ = ev.Ack("room required")
				}
				return
			}
			_ = sock.Join(room)
			_ = sock.Broadcast().To(room).Emit("room-notice", user, "joined "+room)
			if ev.HasAck {
				_ = ev.Ack("joined", room)
			}
		})

		sock.On("chat", func(ev socketio.Event) {
			var room, text string
			_ = ev.Decode(&room, &text)
			if room == "" {
				return
			}
			_ = io.To(room).Emit("chat", user, text)
		})

		sock.On("upload", func(ev socketio.Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				return
			}
			_ = sock.Emit("upload-ack", args...)
		})
	})

	// Protected "/admin" namespace
	admin := io.Of("/admin")
	admin.Use(func(s *socketio.Socket) error {
		var auth struct {
			Role string `json:"role"`
		}
		_ = s.Handshake().DecodeAuth(&auth)
		if auth.Role != "admin" {
			return socketio.NewConnectError("admin role required", nil)
		}
		return nil
	})
	admin.OnConnection(func(sock *socketio.Socket) {
		log.Printf("admin connected: %s", sock.ID())
		sock.On("broadcast-system", func(ev socketio.Event) {
			var msg string
			_ = ev.Decode(&msg)
			_ = io.Emit("system", msg)
			_ = admin.Emit("system-sent", msg)
		})
	})

	errCh := make(chan error, 1)
	go func() {
		log.Println("chat example listening on http://localhost:3000/socket.io/")
		errCh <- io.ListenAndServe(":3000")
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("server failed: %v", err)
		}
		return
	case <-sigCh:
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = io.Shutdown(ctx)
}
