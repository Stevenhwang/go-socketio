package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
	"github.com/Stevenhwang/go-socketio/socketio"
)

func main() {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	io := socketio.NewServer(socketio.Config{
		CORS: &engineio.CORSConfig{
			AllowOrigins: []string{"*"},
		},
	})
	io.OnConnection(func(sock *socketio.Socket) {
		log.Printf("mux socket connected: %s", sock.ID())
		_ = sock.Emit("ready", sock.ID())
	})

	// Register both with and without trailing slash so Go's ServeMux does not 301-redirect
	// clients configured with addTrailingSlash: false.
	mux.Handle("/socket.io/", io)
	mux.Handle("/socket.io", io)

	srv := &http.Server{
		Addr:    ":3000",
		Handler: mux,
	}

	go func() {
		log.Println("http.ServeMux + Socket.IO v5 server listening on http://localhost:3000")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = io.Shutdown(ctx)
	_ = srv.Shutdown(ctx)
}
