package main

import (
	"log"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	io := socketio.NewServer(socketio.Config{
		ConnectionStateRecovery: &socketio.ConnectionStateRecoveryConfig{
			Enabled:                  true,
			MaxDisconnectionDuration: 10 * time.Second,
		},
		Logger: logger,
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Engine: engineio.Config{
			PingInterval: 5 * time.Second,
			PingTimeout:  2 * time.Second,
		},
	})

	var mu sync.Mutex
	var lastSock *socketio.Socket

	io.OnConnection(func(sock *socketio.Socket) {
		mu.Lock()
		lastSock = sock
		mu.Unlock()

		sock.SetData("user", "alice")
		_ = sock.Join("room-rec")
		_ = sock.Emit("ready", "ok")

		sock.On("drop-and-broadcast-offline", func(ev socketio.Event) {
			mu.Lock()
			s := lastSock
			mu.Unlock()
			// Force recoverable transport close WITHOUT sending Socket.IO DISCONNECT!
			_ = s.Conn().DisconnectWithReason(engineio.CloseReasonTransportClose, true, nil)
			go func() {
				time.Sleep(30 * time.Millisecond)
				_ = io.To("room-rec").Emit("missed-1", "alpha")
				_ = s.Emit("missed-2", "beta")
			}()
		})

		sock.On("whoami", func(ev socketio.Event) {
			u, _ := sock.GetData("user")
			_ = ev.Ack(u, sock.ID(), sock.Rooms())
		})
	})

	log.Println("Socket.IO v5 recovery server listening on http://localhost:3002/socket.io/")
	if err := io.ListenAndServe(":3002"); err != nil {
		log.Fatal(err)
	}
}
