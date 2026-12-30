// Command http-server demonstrates mounting Socket.IO v5 inside a standard Go
// net/http server alongside REST API endpoints, HTTP middleware, and coordinated
// graceful shutdown.
//
// Run:
//
//	go run ./examples/http-server -addr :8080
//
// Examples:
//
//	curl http://localhost:8080/healthz
//	curl -X POST http://localhost:8080/api/notify \
//	  -H 'Content-Type: application/json' \
//	  -d '{"room":"lobby","event":"alert","message":"hello from REST"}'
//
// Connect a Socket.IO v4 client to http://localhost:8080 (default path /socket.io):
//
//	const socket = io("http://localhost:8080");
//	socket.emit("join", "lobby", console.log);
//	socket.on("alert", console.log);
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Stevenhwang/go-socketio/socketio"
)

type ctxKey string

const ctxKeyUser ctxKey = "auth.user"

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	// 1. Create Socket.IO server (implements http.Handler via ServeHTTP).
	sio := socketio.NewServer(socketio.Config{
		Path:                 "/socket.io",
		DisableTrailingSlash: true,
		PingInterval:         25 * time.Second,
		PingTimeout:          20 * time.Second,
		MaxHTTPBufferSize:    1_000_000,
	})
	defer sio.Close()

	// Or, if you need custom Engine.IO middleware/headers on the same http.ServeMux:
	//   eio := engineio.NewServer(engineio.Config{Path: "/socket.io"})
	//   eio.Use(func(w http.ResponseWriter, r *http.Request) error { ... return nil })
	//   sio.Bind(eio)
	//   mux.Handle("/socket.io", eio)
	//   mux.Handle("/socket.io/", eio)

	sio.OnConnection(func(s *socketio.Socket) {
		userID := s.Handshake().Headers.Get("X-User-ID")
		log.Printf("[socketio] connected id=%s user=%q", s.ID(), userID)

		s.On("join", func(args []any, ack socketio.AckFunc) {
			for _, a := range args {
				if room, ok := a.(string); ok && strings.TrimSpace(room) != "" {
					_ = s.Join(room)
				}
			}
			if ack != nil {
				ack(s.Rooms())
			}
		})

		s.SetOnDisconnect(func(reason socketio.DisconnectReason, _ any) {
			log.Printf("[socketio] disconnected id=%s reason=%s", s.ID(), reason)
		})
	})

	// 2. Build standard net/http ServeMux sharing the same port with REST endpoints.
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "ok",
			"clients": sio.Engine().ClientsCount(),
		})
	})

	// Trigger real-time broadcasts directly from regular HTTP REST handlers.
	mux.HandleFunc("POST /api/notify", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Room    string `json:"room"`
			Event   string `json:"event"`
			Message string `json:"message"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		if body.Room == "" {
			body.Room = "lobby"
		}
		if body.Event == "" {
			body.Event = "notification"
		}
		user, _ := r.Context().Value(ctxKeyUser).(string)
		if err := sio.To(body.Room).Emit(body.Event, map[string]any{
			"from":    user,
			"message": body.Message,
		}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"delivered": true, "room": body.Room})
	})

	// Mount Socket.IO onto http.ServeMux.
	// With DisableTrailingSlash: true, registering both "/socket.io" and "/socket.io/" lets
	// clients connect to either /socket.io or /socket.io/ without a ServeMux 301 redirect.
	// (With default DisableTrailingSlash: false, clients connect to /socket.io/ and mux.Handle("/socket.io/", sio) suffices.)
	mux.Handle("/socket.io", sio)
	mux.Handle("/socket.io/", sio)

	// Optional: mount under a custom prefix via http.StripPrefix, e.g.:
	//   mux.Handle("/realtime/", http.StripPrefix("/realtime", sio))
	// (clients then connect with { path: "/realtime/socket.io" }).

	// 3. Wrap the mux with standard net/http middleware (applies to REST AND Socket.IO handshake).
	handler := httpMiddleware(mux)

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("[http-server] listening on %s (REST /healthz, /api/notify + Socket.IO /socket.io)", *addr)
		errCh <- httpSrv.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case sig := <-sigCh:
		log.Printf("[http-server] shutting down on %s", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Close Socket.IO connections/adapters first, then gracefully shut down net/http.Server.
		_ = sio.Shutdown(ctx)
		_ = httpSrv.Shutdown(ctx)
	}
}

// httpMiddleware propagates a user ID into request headers (persisted in Socket.Handshake().Headers
// across the entire Socket.IO connection lifetime) and request context (available to HTTP REST handlers
// and during the initial HTTP handshake; note net/http cancels Request.Context() once the handshake or
// WebSocket hijack completes, so Socket.IO event handlers should read identity from Handshake().Headers).
func httpMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userID := r.Header.Get("X-User-ID")
		if userID == "" {
			userID = "anonymous"
		}
		r.Header.Set("X-User-ID", userID)
		ctx := context.WithValue(r.Context(), ctxKeyUser, userID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
