package main

import (
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	io := socketio.NewServer(socketio.Config{
		ConnectTimeout: time.Second, // 1000ms per official v5-test-suite
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Engine: engineio.Config{
			PingInterval:      300 * time.Millisecond,
			PingTimeout:       200 * time.Millisecond,
			MaxHTTPBufferSize: 1_000_000,
		},
	})

	io.OnConnection(func(sock *socketio.Socket) {
		_ = sock.Emit("auth", sock.Handshake().Auth)

		sock.On("message", func(ev socketio.Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				log.Printf("reconstruct message args: %v", err)
				return
			}
			if len(args) > 0 {
				_ = sock.Emit("message-back", args...)
			} else {
				_ = sock.Emit("message-back")
			}
		})

		sock.On("message-with-ack", func(ev socketio.Event) {
			args, err := ev.ReconstructedArgs()
			if err != nil {
				log.Printf("reconstruct ack args: %v", err)
				return
			}
			_ = ev.Ack(args...)
		})
	})

	io.Of("/custom").OnConnection(func(sock *socketio.Socket) {
		_ = sock.Emit("auth", sock.Handshake().Auth)
	})

	log.Println("Socket.IO v5 compliance server listening on http://localhost:3000/socket.io/")
	if err := io.ListenAndServe(":3000"); err != nil {
		log.Fatal(err)
	}
}
