// Package engineio implements an Engine.IO v4 server in idiomatic Go,
// translated 1:1 from official engine.io-parser and engine.io sources in ./socket.io/packages/.
package engineio

import (
	"net/http"
	"time"
)

// Direct translation of socket.io/packages/engine.io/lib/engine.io.ts.

const defaultReadHeaderTimeout = 10 * time.Second

// New creates a new Engine.IO v4 Server with default options.
func New() *Server {
	return NewServer(Config{})
}

// Listen starts a dedicated http.Server bound to addr serving this Engine.IO server
// (matching official engine.io listen(port, opts), engine.io/lib/engine.io.ts:24-44).
// For mounting into an existing http.ServeMux or router, use NewServer(cfg) + ServeHTTP directly.
func Listen(addr string, cfg Config) (*Server, *http.Server) {
	srv := NewServer(cfg)
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv,
		ReadHeaderTimeout: srv.readHeaderTimeout,
		IdleTimeout:       srv.idleTimeout,
	}
	srv.mu.Lock()
	srv.httpServer = httpSrv
	srv.mu.Unlock()
	return srv, httpSrv
}

// ListenAndServe creates a new Engine.IO v4 Server, binds an http.Server to addr, and blocks serving requests
// until the server stops. To retain a *Server handle for graceful Shutdown/Close, call NewServer(cfg) followed by
// srv.ListenAndServe(addr) (or Listen(addr, cfg)).
func ListenAndServe(addr string, cfg Config) (*Server, error) {
	srv, httpSrv := Listen(addr, cfg)
	err := httpSrv.ListenAndServe()
	srv.closeClients()
	if err == http.ErrServerClosed {
		return srv, nil
	}
	return srv, err
}
