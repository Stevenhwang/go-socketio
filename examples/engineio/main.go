// Command engineio runs an Engine.IO v4 echo server with CORS, cookies,
// HTTP gzip compression, and WebSocket permessage-deflate support.
//
// Run:
//
//	go run ./examples/engineio -addr :3001
//
// Connect with any official Engine.IO v4 client (e.g. engine.io-client v6.6.x):
//
//	const socket = io("http://localhost:3001", { path: "/engine.io" });
//	socket.on("open", () => socket.send("hello"));
//	socket.on("message", console.log);
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

func main() {
	addr := flag.String("addr", ":3001", "HTTP listen address")
	flag.Parse()

	httpOnly := true
	srv := engineio.NewServer(engineio.Config{
		Path:                     "/engine.io",
		PingInterval:             25 * time.Second,
		PingTimeout:              20 * time.Second,
		MaxHTTPBufferSize:        1_000_000,
		HTTPCompressionThreshold: 1024,
		PerMessageDeflate: &engineio.PerMessageDeflateConfig{
			Threshold: 1024,
		},
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
		Cookie: &engineio.CookieConfig{
			Name:     "eio",
			Path:     "/",
			HTTPOnly: &httpOnly,
		},
	})
	defer srv.Close()

	srv.OnConnection = func(sock *engineio.Socket) {
		log.Printf("[engineio] connected sid=%s transport=%s remote=%s", sock.ID(), sock.TransportName(), sock.RemoteAddress())

		sock.SetOnUpgrade(func(t engineio.Transport) {
			log.Printf("[engineio] upgraded sid=%s transport=%s", sock.ID(), t.Name())
		})

		sock.SetOnMessage(func(msg engineio.Message) {
			if msg.IsBinary {
				sock.SendBinary(msg.Data)
				return
			}
			sock.SendText("echo: " + string(msg.Data))
		})

		sock.SetOnClose(func(reason engineio.CloseReason, err error) {
			log.Printf("[engineio] closed sid=%s reason=%s err=%v", sock.ID(), reason, err)
		})
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[engineio] listening on %s (path /engine.io)", *addr)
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
		log.Printf("[engineio] shutting down on %s", sig)
		_ = srv.Shutdown(context.Background())
	}
}
