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

	io.OnConnection(func(sock *socketio.Socket) {
		log.Printf("connected: sid=%s auth=%s", sock.ID(), string(sock.Handshake().Auth))
		_ = sock.Emit("welcome", map[string]any{
			"id":   sock.ID(),
			"time": time.Now().Format(time.RFC3339),
		})

		sock.On("echo", func(ev socketio.Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				log.Printf("decode echo args failed: %v", err)
				return
			}
			if ev.HasAck {
				_ = ev.Ack(args...)
				return
			}
			if len(args) > 0 {
				_ = sock.Emit("echo", args...)
			} else {
				_ = sock.Emit("echo")
			}
		})

		sock.OnDisconnect(func(reason socketio.DisconnectReason) {
			log.Printf("disconnected: sid=%s reason=%s", sock.ID(), reason)
		})
	})

	errCh := make(chan error, 1)
	go func() {
		log.Println("standalone Socket.IO v5 server listening on http://localhost:3000/socket.io/")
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
	log.Println("shutdown complete")
}
