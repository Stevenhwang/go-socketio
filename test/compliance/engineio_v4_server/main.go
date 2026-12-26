package main

import (
	"log"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func main() {
	srv := engineio.NewServer(engineio.Config{
		PingInterval:      300 * time.Millisecond,
		PingTimeout:       200 * time.Millisecond,
		MaxHTTPBufferSize: 1_000_000,
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
	})

	srv.OnConnection(func(sock *engineio.Socket) {
		sock.OnMessage(func(msg engineio.Message) {
			_ = sock.SendMessage(msg)
		})
	})

	log.Println("Engine.IO v4 compliance server listening on http://localhost:3000/engine.io/")
	if err := srv.ListenAndServe(":3000"); err != nil {
		log.Fatal(err)
	}
}
