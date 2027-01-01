package engineio

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Direct translation of socket.io/packages/engine.io/lib/server.ts.

// Defaults matching official Server constructor (engine.io/lib/server.ts:213-231).
const (
	defaultPingTimeout            = 20 * time.Second
	defaultPingInterval           = 25 * time.Second
	defaultUpgradeTimeout         = 10 * time.Second
	defaultMaxHTTPBufferSize      = int64(1_000_000)
	defaultMaxBufferedChunks      = 10_000
	defaultHTTPRequestBodyTimeout = 30 * time.Second
	defaultHTTPCompressionThresh  = 1024
	defaultPath                   = "/engine.io"
)

// PerMessageDeflateConfig configures RFC 7692 permessage-deflate WebSocket compression
// (matching official ServerOptions.perMessageDeflate, engine.io/lib/server.ts:118, 249-256).
// A nil pointer disables compression (official default). Pass &PerMessageDeflateConfig{} to enable
// with defaults (Threshold: 1024, context takeover enabled).
type PerMessageDeflateConfig struct {
	// Disabled explicitly disables compression even when non-nil (mirrors perMessageDeflate: false).
	Disabled bool
	// Threshold is the minimum message size in bytes to compress (0 defaults to 1024; <0 sets 0).
	Threshold int
	// NoContextTakeover disables sliding window context takeover across messages.
	NoContextTakeover bool
}

// CookieConfig mirrors official opts.cookie defaults (engine.io/lib/server.ts:233-243).
type CookieConfig struct {
	Name     string
	Path     string
	Domain   string
	MaxAge   int
	Secure   bool
	HTTPOnly *bool
	SameSite http.SameSite
}

// Config holds Engine.IO v4 server configuration (matching official ServerOptions & AttachOptions,
// engine.io/lib/server.ts:38-156, with Go zero-value-safe defaults).
//
// Duration & limit zero-value semantics:
//   - PingTimeout, PingInterval, UpgradeTimeout, HTTPRequestBodyTimeout: 0 uses official default; negative (e.g. -1) clamps to 0.
//   - MaxHTTPBufferSize, MaxBufferedChunks: 0 uses official default; negative (e.g. -1) clamps to 0 (unlimited).
//   - HTTPCompressionThreshold: 0 uses official default (1024); negative (e.g. -1) clamps to 0 (compress all).
type Config struct {
	PingTimeout              time.Duration
	PingInterval             time.Duration
	UpgradeTimeout           time.Duration
	MaxHTTPBufferSize        int64
	MaxBufferedChunks        int
	HTTPRequestBodyTimeout   time.Duration
	ReadHeaderTimeout        time.Duration              // used by Listen / ListenAndServe: 0 defaults to 10s; negative disables
	IdleTimeout              time.Duration              // used by Listen / ListenAndServe: 0 uses net/http default; negative clamps to 0
	MaxConnections           int                        // maximum concurrent Engine.IO connections (0 = unlimited)
	TrustProxyHeaders        bool                       // when true, trusts X-Forwarded-For / X-Real-IP / X-Forwarded-Proto from any peer
	TrustedProxies           []string                   // IP/CIDR list (plus "loopback" / "private") whose X-Forwarded-* headers are trusted
	RemoteAddrFunc           func(*http.Request) string // optional custom extractor for client IP address
	Transports               []string                   // default: ["polling", "websocket"]
	DisableUpgrades          bool
	DisableHTTPCompression   bool
	HTTPCompressionThreshold int
	HTTPCompressionLevel     *int // optional gzip/zlib compression level (nil = default -1; 0 = NoCompression; 1..9)
	PerMessageDeflate        *PerMessageDeflateConfig
	InitialPacket            *Message // optional message packet sent immediately after open packet
	Path                     string   // default: "/engine.io"
	IgnorePath               bool     // when true, ServeHTTP skips Path prefix matching (ideal with http.StripPrefix)
	DisableTrailingSlash     bool
	DisableDestroyUpgrade    bool          // retained for AttachOptions compatibility (Go http.ServeMux owns unhandled upgrades)
	DestroyUpgradeTimeout    time.Duration // retained for AttachOptions compatibility
	CORS                     *CORSConfig
	Cookie                   *CookieConfig
	OnOpen                   func(*Socket) // optional callback invoked during Socket open (before OnConnection)
	Logger                   *slog.Logger
}

// Server translates official Engine.IO Server (socket.io/packages/engine.io/lib/server.ts).
type Server struct {
	opts Config

	allowUpgrades          bool
	httpCompressionEnabled bool
	httpCompressionThresh  int
	perMessageDeflate      *PerMessageDeflateConfig
	initialPkt             *Message
	addTrailingSlash       bool
	ignorePath             bool
	readHeaderTimeout      time.Duration
	idleTimeout            time.Duration
	maxConnections         int
	proxyTrust             proxyTrustConfig
	pathVal                string
	cookieCfg              *CookieConfig
	corsCfg                *CORSConfig
	logger                 *slog.Logger

	mu           sync.RWMutex
	cbMu         sync.RWMutex
	clients      map[string]*Socket
	clientsCount int
	middlewares  []func(http.ResponseWriter, *http.Request) error
	closed       bool
	httpServer   *http.Server

	// Callbacks (Go-idiomatic typed handlers; use SetOn* / SetAllowRequest / SetGenerateID for concurrent updates).
	OnConnection      func(*Socket)
	OnConnectionError func(*ConnectionError)
	OnFlush           func(*Socket, []Packet)
	OnDrain           func(*Socket)
	OnInitialHeaders  func(http.Header, *http.Request)
	OnHeaders         func(http.Header, *http.Request)
	AllowRequest      func(*http.Request) (allow bool, errMsg string)
	GenerateID        func(*http.Request) (string, error)
}

// NewServer creates a new Engine.IO v4 Server with cfg (matching official new Server(opts)).
func NewServer(cfg Config) *Server {
	if cfg.PingTimeout < 0 {
		cfg.PingTimeout = 0
	} else if cfg.PingTimeout == 0 {
		cfg.PingTimeout = defaultPingTimeout
	}
	if cfg.PingInterval < 0 {
		cfg.PingInterval = 0
	} else if cfg.PingInterval == 0 {
		cfg.PingInterval = defaultPingInterval
	}
	if cfg.UpgradeTimeout < 0 {
		cfg.UpgradeTimeout = 0
	} else if cfg.UpgradeTimeout == 0 {
		cfg.UpgradeTimeout = defaultUpgradeTimeout
	}
	if cfg.MaxHTTPBufferSize < 0 {
		cfg.MaxHTTPBufferSize = 0
	} else if cfg.MaxHTTPBufferSize == 0 {
		cfg.MaxHTTPBufferSize = defaultMaxHTTPBufferSize
	}
	if cfg.MaxBufferedChunks < 0 {
		cfg.MaxBufferedChunks = 0
	} else if cfg.MaxBufferedChunks == 0 {
		cfg.MaxBufferedChunks = defaultMaxBufferedChunks
	}
	if cfg.HTTPRequestBodyTimeout < 0 {
		cfg.HTTPRequestBodyTimeout = 0
	} else if cfg.HTTPRequestBodyTimeout == 0 {
		cfg.HTTPRequestBodyTimeout = defaultHTTPRequestBodyTimeout
	}
	if cfg.ReadHeaderTimeout < 0 {
		cfg.ReadHeaderTimeout = 0
	} else if cfg.ReadHeaderTimeout == 0 {
		cfg.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if cfg.IdleTimeout < 0 {
		cfg.IdleTimeout = 0
	}
	if len(cfg.Transports) == 0 {
		cfg.Transports = []string{"polling", "websocket"}
	} else {
		cp := make([]string, len(cfg.Transports))
		copy(cp, cfg.Transports)
		cfg.Transports = cp
	}

	thresh := cfg.HTTPCompressionThreshold
	if thresh < 0 {
		thresh = 0
	} else if thresh == 0 {
		thresh = defaultHTTPCompressionThresh
	}
	cfg.HTTPCompressionThreshold = thresh

	var pmdCfg *PerMessageDeflateConfig
	if cfg.PerMessageDeflate != nil {
		p := *cfg.PerMessageDeflate
		if p.Threshold < 0 {
			p.Threshold = 0
		} else if p.Threshold == 0 {
			p.Threshold = defaultHTTPCompressionThresh
		}
		pmdCfg = &p
	}

	var initPkt *Message
	if cfg.InitialPacket != nil {
		m := Message{
			Data:     append([]byte(nil), cfg.InitialPacket.Data...),
			IsBinary: cfg.InitialPacket.IsBinary,
		}
		initPkt = &m
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	var cookieCfg *CookieConfig
	if cfg.Cookie != nil {
		c := *cfg.Cookie
		if c.Name == "" {
			c.Name = "io"
		}
		if c.Path == "" {
			c.Path = "/"
		}
		if c.HTTPOnly == nil {
			t := true
			c.HTTPOnly = &t
		}
		if c.SameSite == 0 {
			c.SameSite = http.SameSiteLaxMode
		}
		cookieCfg = &c
	}

	var corsCfg *CORSConfig
	if cfg.CORS != nil {
		c := *cfg.CORS
		if c.AllowOrigins != nil {
			c.AllowOrigins = append([]string(nil), c.AllowOrigins...)
		}
		if c.AllowMethods != nil {
			c.AllowMethods = append([]string(nil), c.AllowMethods...)
		}
		if c.AllowHeaders != nil {
			c.AllowHeaders = append([]string(nil), c.AllowHeaders...)
		}
		if c.ExposeHeaders != nil {
			c.ExposeHeaders = append([]string(nil), c.ExposeHeaders...)
		}
		corsCfg = &c
	}

	s := &Server{
		opts:                   cfg,
		allowUpgrades:          !cfg.DisableUpgrades,
		httpCompressionEnabled: !cfg.DisableHTTPCompression,
		httpCompressionThresh:  thresh,
		perMessageDeflate:      pmdCfg,
		initialPkt:             initPkt,
		addTrailingSlash:       !cfg.DisableTrailingSlash,
		ignorePath:             cfg.IgnorePath,
		readHeaderTimeout:      cfg.ReadHeaderTimeout,
		idleTimeout:            cfg.IdleTimeout,
		maxConnections:         max(0, cfg.MaxConnections),
		proxyTrust:             newProxyTrustConfig(cfg.TrustProxyHeaders, cfg.TrustedProxies, cfg.RemoteAddrFunc),
		cookieCfg:              cookieCfg,
		corsCfg:                corsCfg,
		logger:                 logger,
		clients:                make(map[string]*Socket),
	}
	s.pathVal = computePath(cfg.Path, s.addTrailingSlash)
	return s
}

func computePath(rawPath string, addTrailingSlash bool) string {
	if rawPath == "" {
		rawPath = defaultPath
	}
	if !strings.HasPrefix(rawPath, "/") {
		rawPath = "/" + rawPath
	}
	path := strings.TrimSuffix(rawPath, "/")
	if addTrailingSlash {
		path += "/"
	}
	return path
}

// Path returns the computed request path captured by this server.
func (s *Server) Path() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pathVal
}

// SetPath updates the request path captured by this server.
func (s *Server) SetPath(path string) {
	computed := computePath(path, s.addTrailingSlash)
	s.mu.Lock()
	s.pathVal = computed
	s.mu.Unlock()
}

// ClientsCount returns the number of currently connected Engine.IO sockets.
func (s *Server) ClientsCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clientsCount
}

// Client returns the active socket for sid, if present.
func (s *Server) Client(sid string) (*Socket, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sock, ok := s.clients[sid]
	return sock, ok
}

// Clients returns a snapshot of all currently connected sockets.
func (s *Server) Clients() []*Socket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Socket, 0, len(s.clients))
	for _, sock := range s.clients {
		out = append(out, sock)
	}
	return out
}

// Upgrades returns available transport upgrades from transportName (matching official server.ts:282-285).
func (s *Server) Upgrades(transportName string) []string {
	if !s.allowUpgrades {
		return []string{}
	}
	switch transportName {
	case "polling":
		if slices.Contains(s.opts.Transports, "websocket") {
			return []string{"websocket"}
		}
	}
	return []string{}
}

// Use registers an HTTP middleware invoked before verify (matching official server.ts:393-395).
func (s *Server) Use(mw func(http.ResponseWriter, *http.Request) error) {
	if mw == nil {
		return
	}
	s.mu.Lock()
	s.middlewares = append(s.middlewares, mw)
	s.mu.Unlock()
}

// Close closes all open clients (discarded) and shuts down any HTTP server started by ListenAndServe
// (matching official server.close(), engine.io/lib/server.ts:427-436).
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	clients := make([]*Socket, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	httpSrv := s.httpServer
	s.mu.Unlock()

	for _, c := range clients {
		c.Close(true)
		s.unregisterClient(c.ID(), c)
	}

	if httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := httpSrv.Shutdown(ctx)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
	return nil
}

// closeClients marks the server closed and tears down all active clients without calling http.Server.Shutdown.
func (s *Server) closeClients() {
	s.mu.Lock()
	s.closed = true
	clients := make([]*Socket, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	s.mu.Unlock()

	for _, c := range clients {
		c.Close(true)
		s.unregisterClient(c.ID(), c)
	}
}

// ListenAndServe starts a dedicated http.Server bound to addr serving this Engine.IO server.
// Unlike the package-level ListenAndServe helper, configuring this method lets callers register
// middlewares and callbacks (OnConnection, AllowRequest, Use) on srv beforehand.
func (s *Server) ListenAndServe(addr string) error {
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           s,
		ReadHeaderTimeout: s.readHeaderTimeout,
		IdleTimeout:       s.idleTimeout,
	}
	s.mu.Lock()
	s.httpServer = httpSrv
	s.mu.Unlock()
	err := httpSrv.ListenAndServe()
	s.closeClients()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully closes all active Engine.IO sockets and shuts down any HTTP server with ctx.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	clients := make([]*Socket, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	httpSrv := s.httpServer
	s.mu.Unlock()

	for _, c := range clients {
		c.Close(true)
		s.unregisterClient(c.ID(), c)
	}

	if httpSrv != nil {
		err := httpSrv.Shutdown(ctx)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
	return nil
}

func (s *Server) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// responseTrackingWriter wraps http.ResponseWriter to record whether headers or body bytes
// were committed by a middleware, while preserving http.Hijacker / http.Flusher / io.ReaderFrom.
type responseTrackingWriter struct {
	http.ResponseWriter
	wrote bool
}

func newResponseTrackingWriter(w http.ResponseWriter) *responseTrackingWriter {
	if tw, ok := w.(*responseTrackingWriter); ok {
		return tw
	}
	return &responseTrackingWriter{ResponseWriter: w}
}

func (tw *responseTrackingWriter) WriteHeader(code int) {
	tw.wrote = true
	tw.ResponseWriter.WriteHeader(code)
}

func (tw *responseTrackingWriter) Write(b []byte) (int, error) {
	tw.wrote = true
	return tw.ResponseWriter.Write(b)
}

func (tw *responseTrackingWriter) Flush() {
	if f, ok := tw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (tw *responseTrackingWriter) Unwrap() http.ResponseWriter {
	return tw.ResponseWriter
}

// WriteTo preserves io.ReaderFrom fast path when underlying ResponseWriter implements it.
func (tw *responseTrackingWriter) ReadFrom(src io.Reader) (int64, error) {
	if rf, ok := tw.ResponseWriter.(io.ReaderFrom); ok {
		tw.wrote = true
		return rf.ReadFrom(src)
	}
	tw.wrote = true
	return io.Copy(tw.ResponseWriter, src)
}

func isWebSocketUpgradeRequest(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	return headerContainsToken(r.Header, "Connection", "upgrade")
}

func headerContainsToken(h http.Header, key, token string) bool {
	for _, v := range h.Values(key) {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// isValidWebSocketUpgradeRequest verifies RFC 6455 client handshake headers before mutating response headers.
func isValidWebSocketUpgradeRequest(r *http.Request) bool {
	if !isWebSocketUpgradeRequest(r) {
		return false
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		return false
	}
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(key)
	return err == nil && len(decoded) == 16
}

// ServeHTTP implements http.Handler, dispatching HTTP polling and WebSocket upgrade requests
// matching official Server.attach / handleRequest / handleUpgrade (engine.io/lib/server.ts:814-1037).
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Path matching (server.ts:989-992): exact prefix check on RequestURI runs BEFORE CORS and middlewares.
	// When IgnorePath is true (e.g. mounted behind http.StripPrefix), skip path matching.
	// When DisableTrailingSlash is true (s.Path() has no trailing '/'), match exact path with or without '/'.
	if !s.ignorePath {
		if r.URL == nil {
			http.NotFound(w, r)
			return
		}
		reqPath := r.URL.Path
		reqURI := r.URL.RequestURI()
		if strings.HasSuffix(s.Path(), "/") {
			if !strings.HasPrefix(reqURI, s.Path()) && !strings.HasPrefix(reqPath, s.Path()) {
				http.NotFound(w, r)
				return
			}
		} else {
			trimmed := s.Path()
			if reqPath != trimmed && reqPath != trimmed+"/" {
				http.NotFound(w, r)
				return
			}
		}
	}

	// Reject requests after Server.Close()/Shutdown() instead of processing handshakes.
	if s.isClosed() {
		abortRequest(w, ErrCodeForbidden, map[string]any{"message": ErrClosed.Error()})
		return
	}

	isUpgrade := isWebSocketUpgradeRequest(r)

	// Validate Origin header characters BEFORE CORS evaluation so malformed Origin values
	// always emit 400 INVALID_ORIGIN and trigger OnConnectionError (matching official server.ts:313-322).
	if origin := r.Header.Get("Origin"); checkInvalidHeaderChar(origin) {
		if isUpgrade {
			r.Header.Del("Origin")
		}
		er := newEngineRequest(r)
		errCtx := map[string]any{"name": "INVALID_ORIGIN", "origin": origin}
		s.emitConnectionError(er, ErrCodeBadRequest, errCtx)
		if isUpgrade {
			abortUpgrade(w, ErrCodeBadRequest, errCtx)
		} else {
			abortRequest(w, ErrCodeBadRequest, errCtx)
		}
		return
	}

	// Apply CORS headers and handle OPTIONS preflight AFTER path match and BEFORE user middlewares (server.ts:245-247).
	// When CORS.EnforceOrigin is enabled and a non-empty Origin is not allowed, reject immediately (including WS upgrades).
	if preflight, originRejected := applyCORSChecked(w, r, s.corsCfg); originRejected {
		abortOriginRejected(w, isUpgrade, r.Header.Get("Origin"))
		return
	} else if preflight {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	tw := newResponseTrackingWriter(w)

	// Apply middlewares (server.ts:405-422).
	if err := s.applyMiddlewares(tw, r); err != nil {
		er := newEngineRequest(r)
		s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "MIDDLEWARE_FAILURE"})
		if !tw.wrote {
			if isUpgrade {
				abortUpgrade(tw, ErrCodeBadRequest, map[string]any{"name": "MIDDLEWARE_FAILURE"})
			} else {
				abortRequest(tw, ErrCodeBadRequest, map[string]any{"name": "MIDDLEWARE_FAILURE"})
			}
		}
		return
	}
	// If a middleware already committed and ended the response cleanly without returning an error, stop here.
	if tw.wrote {
		return
	}

	er := newEngineRequest(r)

	// Use verifyOK so ErrCodeUnknownTransport (0) is never confused with success.
	s.verifyOK(er, isUpgrade, func(ok bool, code ErrorCode, errCtx map[string]any) {
		if !ok {
			if s.logger != nil {
				s.logger.Debug("engineio verify failed", "code", code, "isUpgrade", isUpgrade, "path", r.URL.RequestURI())
			}
			s.emitConnectionError(er, code, errCtx)
			if isUpgrade {
				abortUpgrade(w, code, errCtx)
			} else {
				abortRequest(w, code, errCtx)
			}
			return
		}

		if isUpgrade {
			s.handleUpgrade(w, er)
		} else {
			s.handleRequest(w, er)
		}
	})
}

type engineRequest struct {
	req      *http.Request
	query    map[string]string
	protocol int
}

func newEngineRequest(r *http.Request) *engineRequest {
	q := make(map[string]string)
	if r.URL != nil {
		q = objectFromEntries(r.URL.Query())
	}
	return &engineRequest{
		req:      r,
		query:    q,
		protocol: computeProtocolRevision(q),
	}
}

// applyMiddlewares translates official _applyMiddlewares (server.ts:405-422).
func (s *Server) applyMiddlewares(w http.ResponseWriter, r *http.Request) error {
	s.mu.RLock()
	mws := make([]func(http.ResponseWriter, *http.Request) error, len(s.middlewares))
	copy(mws, s.middlewares)
	s.mu.RUnlock()

	for _, mw := range mws {
		if err := mw(w, r); err != nil {
			return err
		}
	}
	return nil
}

// verifyOK translates official BaseServer.verify (engine.io/lib/server.ts:296-381).
func (s *Server) verifyOK(er *engineRequest, upgrade bool, fn func(ok bool, code ErrorCode, errCtx map[string]any)) {
	transportName := er.query["transport"]
	if !slices.Contains(s.opts.Transports, transportName) || transportName == "webtransport" {
		fn(false, ErrCodeUnknownTransport, map[string]any{"transport": transportName})
		return
	}

	// 'Origin' header check (server.ts:313-322).
	origin := er.req.Header.Get("Origin")
	if checkInvalidHeaderChar(origin) {
		er.req.Header.Del("Origin")
		fn(false, ErrCodeBadRequest, map[string]any{
			"name":   "INVALID_ORIGIN",
			"origin": origin,
		})
		return
	}

	sid := er.query["sid"]
	if sid != "" {
		s.mu.RLock()
		client, exists := s.clients[sid]
		s.mu.RUnlock()
		if !exists {
			fn(false, ErrCodeUnknownSID, map[string]any{"sid": sid})
			return
		}
		previousTransport := client.TransportName()
		if !upgrade && previousTransport != transportName {
			fn(false, ErrCodeBadRequest, map[string]any{
				"name":              "TRANSPORT_MISMATCH",
				"transport":         transportName,
				"previousTransport": previousTransport,
			})
			return
		}
		if client.Protocol() != er.protocol {
			fn(false, ErrCodeBadRequest, map[string]any{
				"name":             "PROTOCOL_MISMATCH",
				"protocol":         er.protocol,
				"previousProtocol": client.Protocol(),
			})
			return
		}
		fn(true, 0, nil)
		return
	}

	// Handshake is GET only (server.ts:355-359).
	if er.req.Method != http.MethodGet {
		fn(false, ErrCodeBadHandshakeMethod, map[string]any{"method": er.req.Method})
		return
	}

	if transportName == "websocket" && !upgrade {
		fn(false, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR"})
		return
	}

	s.cbMu.RLock()
	allowFn := s.AllowRequest
	s.cbMu.RUnlock()
	if allowFn == nil {
		fn(true, 0, nil)
		return
	}

	allow, msg := allowFn(er.req)
	if !allow {
		fn(false, ErrCodeForbidden, map[string]any{"message": msg})
		return
	}
	fn(true, 0, nil)
}

// handleRequest translates official Server.handleRequest (server.ts:814-856).
func (s *Server) handleRequest(w http.ResponseWriter, er *engineRequest) {
	sid := er.query["sid"]
	if sid != "" {
		s.mu.RLock()
		client := s.clients[sid]
		s.mu.RUnlock()
		if client == nil {
			s.emitConnectionError(er, ErrCodeUnknownSID, map[string]any{"sid": sid})
			abortRequest(w, ErrCodeUnknownSID, map[string]any{"sid": sid})
			return
		}
		clientTrans := client.Transport()
		if clientTrans == nil {
			s.emitConnectionError(er, ErrCodeUnknownSID, map[string]any{"sid": sid})
			abortRequest(w, ErrCodeUnknownSID, map[string]any{"sid": sid})
			return
		}
		clientTrans.OnRequest(w, er.req)
		return
	}

	// Initial HTTP handshake.
	s.handshakePolling(w, er)
}

func (s *Server) handshakePolling(w http.ResponseWriter, er *engineRequest) {
	if s.isClosed() {
		abortRequest(w, ErrCodeForbidden, map[string]any{"message": ErrClosed.Error()})
		return
	}

	// Official server.ts:464-478: reject non-v4 (including missing EIO, EIO=abc, EIO=3).
	if er.protocol != Protocol {
		errCtx := map[string]any{"protocol": er.protocol}
		s.emitConnectionError(er, ErrCodeUnsupportedProtocolVersion, errCtx)
		abortRequest(w, ErrCodeUnsupportedProtocolVersion, errCtx)
		return
	}

	id, err := s.generateSocketID(er.req)
	if err != nil {
		errCtx := map[string]any{"name": "ID_GENERATION_ERROR", "error": err.Error()}
		s.emitConnectionError(er, ErrCodeBadRequest, errCtx)
		abortRequest(w, ErrCodeBadRequest, errCtx)
		return
	}

	opts := s.transportOpts()
	pollTrans := newPollingTransport(er.query, opts)
	sock := newSocket(id, s, pollTrans, er.req, er.protocol)

	// Register client BEFORE writing the open response so immediate subsequent requests see sid.
	if ok, limitExceeded := s.registerClientChecked(id, sock); !ok {
		sock.Close(true)
		if limitExceeded {
			errCtx := map[string]any{"name": "MAX_CONNECTIONS_EXCEEDED", "maxConnections": s.maxConnections}
			s.emitConnectionError(er, ErrCodeForbidden, errCtx)
			abortRequest(w, ErrCodeForbidden, errCtx)
			return
		}
		abortRequest(w, ErrCodeForbidden, map[string]any{"message": ErrClosed.Error()})
		return
	}
	sock.setInternalOnClose(func(CloseReason, error) {
		s.unregisterClient(id, sock)
	})
	// Official server.ts:533-543: deliver initial polling response (writing 0{...} and firing initial_headers/headers)
	// before emitting connection, while deferring any early incoming packets until OnConnection installs its handler.
	sock.beginDeferMessages()
	pollTrans.OnRequest(w, er.req)
	if sock.ReadyState() == SocketReadyClosed {
		sock.endDeferMessages()
		return
	}
	s.fireConnection(sock)
	sock.endDeferMessages()
}

// handleUpgrade translates official Server.handleUpgrade & onWebSocket (server.ts:861-977).
func (s *Server) handleUpgrade(w http.ResponseWriter, er *engineRequest) {
	transportName := er.query["transport"]
	if transportName != "websocket" {
		// Official server.ts:925-932: transport doesn't handle upgraded requests.
		conn, err := websocket.Accept(w, er.req, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err == nil {
			_ = conn.CloseNow()
		} else {
			s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR", "error": err.Error()})
		}
		return
	}

	sid := er.query["sid"]
	if sid != "" {
		s.mu.RLock()
		client := s.clients[sid]
		s.mu.RUnlock()
		if client == nil {
			// Official server.ts:941-951: accept upgrade and immediately close websocket
			// so the client observes a clean close event instead of an HTTP 400 handshake error.
			conn, err := websocket.Accept(w, er.req, &websocket.AcceptOptions{InsecureSkipVerify: true})
			if err == nil {
				closeWSNormal(conn)
			} else {
				s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR", "error": err.Error()})
			}
			return
		}
		if !client.tryStartUpgrading() {
			conn, err := websocket.Accept(w, er.req, &websocket.AcceptOptions{InsecureSkipVerify: true})
			if err == nil {
				closeWSNormal(conn)
			} else {
				s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR", "error": err.Error()})
			}
			return
		}

		// Validate RFC 6455 upgrade headers before writing custom headers or firing OnHeaders.
		if !isValidWebSocketUpgradeRequest(er.req) {
			client.cancelUpgrading()
			abortUpgrade(w, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR"})
			return
		}
		s.fireHeaders(w.Header(), er.req)

		conn, err := websocket.Accept(w, er.req, s.wsAcceptOptions())
		if err != nil {
			client.cancelUpgrading()
			s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR", "error": err.Error()})
			return
		}
		maxSize := s.opts.MaxHTTPBufferSize
		if maxSize > 0 {
			conn.SetReadLimit(maxSize)
		}

		wsTrans := newWebSocketTransport(conn, er.query)
		if client.maybeUpgrade(wsTrans) {
			wsTrans.enableRead()
		}
		return
	}

	// Direct WebSocket handshake (server.ts:963-971).
	if s.isClosed() {
		abortUpgrade(w, ErrCodeForbidden, map[string]any{"message": ErrClosed.Error()})
		return
	}
	if er.protocol != Protocol {
		errCtx := map[string]any{"protocol": er.protocol}
		s.emitConnectionError(er, ErrCodeUnsupportedProtocolVersion, errCtx)
		abortUpgrade(w, ErrCodeUnsupportedProtocolVersion, errCtx)
		return
	}
	if !isValidWebSocketUpgradeRequest(er.req) {
		s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR"})
		abortUpgrade(w, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR"})
		return
	}

	id, err := s.generateSocketID(er.req)
	if err != nil {
		errCtx := map[string]any{"name": "ID_GENERATION_ERROR", "error": err.Error()}
		s.emitConnectionError(er, ErrCodeBadRequest, errCtx)
		abortUpgrade(w, ErrCodeBadRequest, errCtx)
		return
	}

	// Check MaxConnections BEFORE setting handshake headers/cookies and websocket.Accept
	// so excess upgrades receive a clean aborted response without leaking a Set-Cookie or firing OnInitialHeaders/OnHeaders.
	if s.isMaxConnectionsExceeded() {
		errCtx := map[string]any{"name": "MAX_CONNECTIONS_EXCEEDED", "maxConnections": s.maxConnections}
		s.emitConnectionError(er, ErrCodeForbidden, errCtx)
		abortUpgrade(w, ErrCodeForbidden, errCtx)
		return
	}

	// Apply handshake headers before WebSocket 101 Switching Protocols (server.ts:752-769).
	// Note: CORS headers were already applied once in ServeHTTP after path check and before middlewares.
	if s.cookieCfg != nil {
		s.setHandshakeCookie(w.Header(), id)
	}
	s.fireInitialHeaders(w.Header(), er.req)
	s.fireHeaders(w.Header(), er.req)

	conn, err := websocket.Accept(w, er.req, s.wsAcceptOptions())
	if err != nil {
		s.emitConnectionError(er, ErrCodeBadRequest, map[string]any{"name": "TRANSPORT_HANDSHAKE_ERROR", "error": err.Error()})
		return
	}
	maxSize := s.opts.MaxHTTPBufferSize
	if maxSize > 0 {
		conn.SetReadLimit(maxSize)
	}

	wsTrans := newWebSocketTransport(conn, er.query)
	sock := initSocket(id, s, wsTrans, er.req, er.protocol)

	// Register client BEFORE writing the 0{...} open packet so immediate queries see sid.
	if ok, limitExceeded := s.registerClientChecked(id, sock); !ok {
		sock.Close(true)
		if limitExceeded {
			errCtx := map[string]any{"name": "MAX_CONNECTIONS_EXCEEDED", "maxConnections": s.maxConnections}
			s.emitConnectionError(er, ErrCodeForbidden, errCtx)
		}
		return
	}
	sock.setInternalOnClose(func(CloseReason, error) {
		s.unregisterClient(id, sock)
	})
	sock.beginDeferMessages()
	if !sock.onOpen() {
		sock.endDeferMessages()
		return
	}
	wsTrans.enableRead()
	s.fireConnection(sock)
	sock.endDeferMessages()
}

func (s *Server) registerClient(id string, sock *Socket) bool {
	ok, _ := s.registerClientChecked(id, sock)
	return ok
}

func (s *Server) isMaxConnectionsExceeded() bool {
	if s.maxConnections <= 0 {
		return false
	}
	s.mu.RLock()
	exceeded := s.maxConnections > 0 && s.clientsCount >= s.maxConnections
	s.mu.RUnlock()
	return exceeded
}

func (s *Server) registerClientChecked(id string, sock *Socket) (ok bool, limitExceeded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, false
	}
	if s.maxConnections > 0 && s.clientsCount >= s.maxConnections {
		return false, true
	}
	if _, exists := s.clients[id]; exists {
		return false, false
	}
	s.clients[id] = sock
	s.clientsCount++
	return true, false
}

// ResolveRemoteAddress resolves the client IP address from r honoring TrustProxyHeaders, TrustedProxies, and RemoteAddrFunc.
func (s *Server) ResolveRemoteAddress(r *http.Request) string {
	if s == nil {
		if r == nil {
			return ""
		}
		return stripHostPort(r.RemoteAddr)
	}
	return s.proxyTrust.extractRemoteAddr(r)
}

// IsRequestSecure reports whether r arrived over HTTPS/WSS honoring TrustProxyHeaders and TrustedProxies.
func (s *Server) IsRequestSecure(r *http.Request) bool {
	if s == nil {
		return r != nil && r.TLS != nil
	}
	return s.proxyTrust.isRequestSecure(r)
}

func (s *Server) unregisterClient(id string, sock *Socket) {
	s.mu.Lock()
	if cur, ok := s.clients[id]; ok && cur == sock {
		delete(s.clients, id)
		s.clientsCount--
	}
	s.mu.Unlock()
}

func (s *Server) generateSocketID(r *http.Request) (string, error) {
	s.cbMu.RLock()
	gen := s.GenerateID
	s.cbMu.RUnlock()
	if gen != nil {
		return gen(r)
	}
	return generateID(), nil
}

// SetOnConnection safely sets the connection callback.
func (s *Server) SetOnConnection(fn func(*Socket)) {
	s.cbMu.Lock()
	s.OnConnection = fn
	s.cbMu.Unlock()
}

// SetOnConnectionError safely sets the connection_error callback.
func (s *Server) SetOnConnectionError(fn func(*ConnectionError)) {
	s.cbMu.Lock()
	s.OnConnectionError = fn
	s.cbMu.Unlock()
}

// SetOnFlush safely sets the flush callback.
func (s *Server) SetOnFlush(fn func(*Socket, []Packet)) {
	s.cbMu.Lock()
	s.OnFlush = fn
	s.cbMu.Unlock()
}

// SetOnDrain safely sets the drain callback.
func (s *Server) SetOnDrain(fn func(*Socket)) {
	s.cbMu.Lock()
	s.OnDrain = fn
	s.cbMu.Unlock()
}

// SetOnInitialHeaders safely sets the initial_headers callback.
func (s *Server) SetOnInitialHeaders(fn func(http.Header, *http.Request)) {
	s.cbMu.Lock()
	s.OnInitialHeaders = fn
	s.cbMu.Unlock()
}

// SetOnHeaders safely sets the headers callback.
func (s *Server) SetOnHeaders(fn func(http.Header, *http.Request)) {
	s.cbMu.Lock()
	s.OnHeaders = fn
	s.cbMu.Unlock()
}

// SetAllowRequest safely sets the handshake allowRequest hook.
func (s *Server) SetAllowRequest(fn func(*http.Request) (allow bool, errMsg string)) {
	s.cbMu.Lock()
	s.AllowRequest = fn
	s.cbMu.Unlock()
}

// SetGenerateID safely sets the custom session ID generator.
func (s *Server) SetGenerateID(fn func(*http.Request) (string, error)) {
	s.cbMu.Lock()
	s.GenerateID = fn
	s.cbMu.Unlock()
}

func closeWSNormal(conn *websocket.Conn) {
	done := make(chan struct{})
	go func() {
		_ = conn.Close(websocket.StatusNoStatusRcvd, "")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		_ = conn.CloseNow()
		<-done
	}
}

func (s *Server) wsAcceptOptions() *websocket.AcceptOptions {
	opts := &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
	}
	if s.perMessageDeflate != nil && !s.perMessageDeflate.Disabled {
		if s.perMessageDeflate.NoContextTakeover {
			opts.CompressionMode = websocket.CompressionNoContextTakeover
		} else {
			opts.CompressionMode = websocket.CompressionContextTakeover
		}
		opts.CompressionThreshold = s.perMessageDeflate.Threshold
	}
	return opts
}

func (s *Server) transportOpts() TransportOptions {
	return TransportOptions{
		MaxHTTPBufferSize:        s.opts.MaxHTTPBufferSize,
		MaxBufferedChunks:        s.opts.MaxBufferedChunks,
		HTTPRequestBodyTimeout:   s.opts.HTTPRequestBodyTimeout,
		DisableHTTPCompression:   !s.httpCompressionEnabled,
		HTTPCompressionThreshold: s.httpCompressionThresh,
		HTTPCompressionLevel:     s.opts.HTTPCompressionLevel,
	}
}

func (s *Server) pingInterval() time.Duration   { return s.opts.PingInterval }
func (s *Server) pingTimeout() time.Duration    { return s.opts.PingTimeout }
func (s *Server) upgradeTimeout() time.Duration { return s.opts.UpgradeTimeout }
func (s *Server) pingIntervalMs() int64         { return s.opts.PingInterval.Milliseconds() }
func (s *Server) pingTimeoutMs() int64          { return s.opts.PingTimeout.Milliseconds() }
func (s *Server) maxHTTPBufferSize() int64      { return s.opts.MaxHTTPBufferSize }
func (s *Server) initialPacket() *Message       { return s.initialPkt }

func (s *Server) emitConnectionError(er *engineRequest, code ErrorCode, errCtx map[string]any) {
	s.cbMu.RLock()
	fn := s.OnConnectionError
	s.cbMu.RUnlock()
	if fn == nil {
		return
	}
	fn(&ConnectionError{
		Request: er.req,
		Code:    code,
		Message: errorMessages[code],
		Context: errCtx,
	})
}

func (s *Server) fireConnection(sock *Socket) {
	s.cbMu.RLock()
	fn := s.OnConnection
	s.cbMu.RUnlock()
	if fn != nil {
		fn(sock)
	}
}

func (s *Server) fireInitialHeaders(h http.Header, r *http.Request) {
	s.cbMu.RLock()
	fn := s.OnInitialHeaders
	s.cbMu.RUnlock()
	if fn != nil {
		fn(h, r)
	}
}

func (s *Server) fireHeaders(h http.Header, r *http.Request) {
	s.cbMu.RLock()
	fn := s.OnHeaders
	s.cbMu.RUnlock()
	if fn != nil {
		fn(h, r)
	}
}

func (s *Server) fireFlush(sock *Socket, buf []Packet) {
	s.cbMu.RLock()
	fn := s.OnFlush
	s.cbMu.RUnlock()
	if fn != nil {
		fn(sock, buf)
	}
}

func (s *Server) fireDrain(sock *Socket) {
	s.cbMu.RLock()
	fn := s.OnDrain
	s.cbMu.RUnlock()
	if fn != nil {
		fn(sock)
	}
}

func (s *Server) setHandshakeCookie(h http.Header, id string) {
	c := s.cookieCfg
	hc := &http.Cookie{
		Name:     c.Name,
		Value:    id,
		Path:     c.Path,
		Domain:   c.Domain,
		MaxAge:   c.MaxAge,
		Secure:   c.Secure,
		HttpOnly: c.HTTPOnly != nil && *c.HTTPOnly,
		SameSite: c.SameSite,
	}
	if serialized := hc.String(); serialized != "" {
		h.Add("Set-Cookie", serialized)
	}
}

// abortRequest translates official abortRequest (engine.io/lib/server.ts:1049-1076).
func abortRequest(w http.ResponseWriter, code ErrorCode, errCtx map[string]any) {
	if tw, ok := w.(*responseTrackingWriter); ok && tw.wrote {
		return
	}
	statusCode := http.StatusBadRequest
	if code == ErrCodeForbidden {
		statusCode = http.StatusForbidden
	}
	msg := abortMessage(code, errCtx)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(abortRequestResponse{
		Code:    code,
		Message: msg,
	})
}

// abortUpgrade translates official abortUpgrade (engine.io/lib/server.ts:1086-1106).
func abortUpgrade(w http.ResponseWriter, code ErrorCode, errCtx map[string]any) {
	if tw, ok := w.(*responseTrackingWriter); ok && tw.wrote {
		return
	}
	msg := abortMessage(code, errCtx)
	w.Header().Set("Connection", "close")
	w.Header().Set("Content-Type", "text/html")
	w.Header().Set("Content-Length", itoa(len(msg)))
	w.WriteHeader(http.StatusBadRequest)
	_, _ = w.Write([]byte(msg))
}

func abortMessage(code ErrorCode, errCtx map[string]any) string {
	if errCtx != nil {
		if m, ok := errCtx["message"].(string); ok && m != "" {
			return m
		}
	}
	return errorMessages[code]
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}
