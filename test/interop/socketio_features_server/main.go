package main

import (
	"context"
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	io := socketio.NewServer(socketio.Config{
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Engine: engineio.Config{
			PingInterval: 5 * time.Second,
			PingTimeout:  2 * time.Second,
		},
	})

	io.Use(func(s *socketio.Socket) error {
		var auth struct {
			Token string `json:"token"`
			Name  string `json:"name"`
		}
		_ = s.Handshake().DecodeAuth(&auth)
		if auth.Token != "good" {
			return socketio.NewConnectError("Unauthorized", map[string]any{"code": 401})
		}
		s.SetData("name", auth.Name)
		return nil
	})

	io.OnConnection(func(sock *socketio.Socket) {
		sock.On("join", func(ev socketio.Event) {
			var room string
			_ = ev.Decode(&room)
			_ = sock.Join(room)
		})

		sock.On("broadcast-team", func(ev socketio.Event) {
			var msg string
			_ = ev.Decode(&msg)
			_ = sock.Broadcast().To("team").Emit("team-msg", msg)
		})

		sock.On("trigger-broadcast-ack", func(ev socketio.Event) {
			var word string
			_ = ev.Decode(&word)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				results, err := io.To("team").EmitWithAck(ctx, "server-ping", word)
				if err != nil {
					log.Printf("ERR EmitWithAck err=%v results=%d", err, len(results))
					_ = sock.Emit("broadcast-ack-result", []string{"err:" + err.Error()})
					return
				}
				out := make([]string, 0, len(results))
				for _, r := range results {
					var s string
					_ = r.Decode(&s)
					out = append(out, s)
				}
				log.Printf("OK EmitWithAck results=%d out=%#v", len(results), out)
				_ = sock.Emit("broadcast-ack-result", out)
			}()
		})

		sock.On("kick-all", func(ev socketio.Event) {
			var closeTransport bool
			_ = ev.Decode(&closeTransport)
			_ = io.DisconnectSockets(closeTransport)
		})
	})

	log.Println("Socket.IO v5 features server listening on http://localhost:3001/socket.io/")
	if err := io.ListenAndServe(":3001"); err != nil {
		log.Fatal(err)
	}
}
