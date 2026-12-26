package engineio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/Stevenhwang/go-socketio/internal/cors"
	"github.com/Stevenhwang/go-socketio/internal/idgen"
)

// Server implements an Engine.IO v4 server as an http.Handler.
type Server struct {
	rc resolvedConfig

	mu               sync.RWMutex
	clients          map[string]*Socket
	closed           bool
	baseCtx          context.Context
	baseCancel       context.CancelFunc
	connHandlers     []func(*Socket)
	connErrHandlers  []func(*http.Request, *ProtocolError)
	reqMiddlewares   []RequestMiddleware
	httpMiddlewares  []HTTPMiddleware
	initialHeaderFns []func(http.Header, *http.Request)
	headerFns        []func(http.Header, *http.Request)
	flushFns         []func(*Socket, []Packet)
	drainFns         []func(*Socket)
	ownedHTTPServer  *http.Server

	wg sync.WaitGroup
}

// NewServer creates a new Engine.IO v4 server with the given configuration.
func NewServer(cfg Config) *Server {
	var initHdrs []func(http.Header, *http.Request)
	if cfg.OnInitialHeaders != nil {
		initHdrs = append(initHdrs, cfg.OnInitialHeaders)
	}
	var hdrs []func(http.Header, *http.Request)
	if cfg.OnHeaders != nil {
		hdrs = append(hdrs, cfg.OnHeaders)
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	httpMws := append([]HTTPMiddleware(nil), cfg.HTTPMiddlewares...)
	return &Server{
		rc:               resolveConfig(cfg),
		clients:          make(map[string]*Socket),
		baseCtx:          baseCtx,
		baseCancel:       baseCancel,
		initialHeaderFns: initHdrs,
		headerFns:        hdrs,
		httpMiddlewares:  httpMws,
	}
}

// Context returns a context canceled when the server is shut down or closed.
func (s *Server) Context() context.Context {
	s.mu.RLock()
	ctx := s.baseCtx
	s.mu.RUnlock()
	return ctx
}

func (s *Server) requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	base := s.Context()
	if r == nil || r.Context() == nil {
		return base, func() {}
	}
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(base, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// OnConnection registers a callback invoked for each newly established Engine.IO session.
// Multiple callbacks may be registered.
func (s *Server) OnConnection(fn func(socket *Socket)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.connHandlers = append(s.connHandlers, fn)
	s.mu.Unlock()
}

// OnConnectionError registers a listener invoked when a handshake or connection error occurs.
// Multiple listeners may be registered and run after Config.OnConnectionError (if set).
func (s *Server) OnConnectionError(fn func(r *http.Request, err *ProtocolError)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.connErrHandlers = append(s.connErrHandlers, fn)
	s.mu.Unlock()
}

// Use registers a request middleware executed before Engine.IO handshake/session handling
// on both HTTP polling and WebSocket upgrade requests.
func (s *Server) Use(mw RequestMiddleware) {
	if mw == nil {
		return
	}
	s.mu.Lock()
	s.reqMiddlewares = append(s.reqMiddlewares, mw)
	s.mu.Unlock()
}

// UseHTTP registers an HTTP middleware with access to http.ResponseWriter executed after CORS
// and before RequestMiddleware/verify. Returning true halts request processing.
func (s *Server) UseHTTP(mw HTTPMiddleware) {
	if mw == nil {
		return
	}
	s.mu.Lock()
	s.httpMiddlewares = append(s.httpMiddlewares, mw)
	s.mu.Unlock()
}

// RunHTTPMiddlewares executes all registered HTTPMiddleware callbacks in order.
// It is intended for callers that handle custom HTTP routes before delegating to Server.ServeHTTP.
// Returns true if a middleware handled the response.
func (s *Server) RunHTTPMiddlewares(w http.ResponseWriter, r *http.Request) bool {
	s.mu.RLock()
	httpMws := append([]HTTPMiddleware(nil), s.httpMiddlewares...)
	s.mu.RUnlock()
	for _, mw := range httpMws {
		if mw(w, r) {
			return true
		}
	}
	return false
}

func (s *Server) isClosed() bool {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	return closed
}

// addWG increments s.wg under s.mu only while the server is open, preventing
// WaitGroup Add/Wait races against concurrent Shutdown calls.
func (s *Server) addWG() bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.wg.Add(1)
	s.mu.Unlock()
	return true
}

// Reset clears the closed flag after a prior Shutdown/Close so the Server handler can be reused.
func (s *Server) Reset() {
	s.mu.Lock()
	s.closed = false
	if s.baseCtx == nil || s.baseCtx.Err() != nil {
		s.baseCtx, s.baseCancel = context.WithCancel(context.Background())
	}
	s.mu.Unlock()
}

// OnInitialHeaders registers a callback invoked once per connection before initial response headers are written.
func (s *Server) OnInitialHeaders(fn func(header http.Header, r *http.Request)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.initialHeaderFns = append(s.initialHeaderFns, fn)
	s.mu.Unlock()
}

// OnHeaders registers a callback invoked before writing response headers on all Engine.IO requests.
func (s *Server) OnHeaders(fn func(header http.Header, r *http.Request)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.headerFns = append(s.headerFns, fn)
	s.mu.Unlock()
}

// OnFlush registers a callback invoked whenever any socket flushes buffered packets.
func (s *Server) OnFlush(fn func(socket *Socket, writeBuffer []Packet)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.flushFns = append(s.flushFns, fn)
	s.mu.Unlock()
}

// OnDrain registers a callback invoked whenever any socket's write buffer drains.
func (s *Server) OnDrain(fn func(socket *Socket)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.drainFns = append(s.drainFns, fn)
	s.mu.Unlock()
}

// ClientsCount returns the number of currently active sessions.
func (s *Server) ClientsCount() int {
	s.mu.RLock()
	n := len(s.clients)
	s.mu.RUnlock()
	return n
}

// GetClient returns the active Engine.IO session with the given sid.
func (s *Server) GetClient(sid string) (*Socket, bool) {
	return s.getClient(sid)
}

// Clients returns a snapshot slice of all currently connected Engine.IO sessions.
func (s *Server) Clients() []*Socket {
	s.mu.RLock()
	out := make([]*Socket, 0, len(s.clients))
	for _, c := range s.clients {
		out = append(out, c)
	}
	s.mu.RUnlock()
	return out
}

// ClientIDs returns a snapshot slice of all active session IDs.
func (s *Server) ClientIDs() []string {
	s.mu.RLock()
	out := make([]string, 0, len(s.clients))
	for id := range s.clients {
		out = append(out, id)
	}
	s.mu.RUnlock()
	return out
}

// Upgrades returns the list of allowed upgrade target transport names for from.
func (s *Server) Upgrades(from TransportName) []TransportName {
	if from != TransportPolling {
		return []TransportName{}
	}
	rc := s.configSnapshot()
	if !rc.allowUpgrades {
		return []TransportName{}
	}
	var out []TransportName
	if rc.allowWebSocket {
		out = append(out, TransportWebSocket)
	}
	return out
}

func (s *Server) configSnapshot() resolvedConfig {
	s.mu.RLock()
	rc := s.rc
	s.mu.RUnlock()
	return rc
}

// queryParamLast returns the last value for key in q, matching official engine.io's
// Object.fromEntries(url.searchParams.entries()) semantics for repeated query parameters.
func queryParamLast(q url.Values, key string) string {
	vals := q[key]
	if len(vals) == 0 {
		return ""
	}
	return vals[len(vals)-1]
}

func (s *Server) fireInitialHeaders(h http.Header, r *http.Request) {
	// Config.OnInitialHeaders is already appended to s.initialHeaderFns in NewServer;
	// invoke s.initialHeaderFns once so each callback fires exactly once per handshake.
	s.mu.RLock()
	fns := append([]func(http.Header, *http.Request){}, s.initialHeaderFns...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(h, r)
	}
}

func (s *Server) fireHeaders(h http.Header, r *http.Request) {
	// Config.OnHeaders is already appended to s.headerFns in NewServer;
	// invoke s.headerFns once so each callback fires exactly once per response.
	s.mu.RLock()
	fns := append([]func(http.Header, *http.Request){}, s.headerFns...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(h, r)
	}
}

func (s *Server) fireFlush(sock *Socket, pkts []Packet) {
	s.mu.RLock()
	fns := append([]func(*Socket, []Packet){}, s.flushFns...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(sock, pkts)
	}
}

func (s *Server) fireDrain(sock *Socket) {
	s.mu.RLock()
	fns := append([]func(*Socket){}, s.drainFns...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(sock)
	}
}

// ListenAndServe starts a standalone HTTP server serving Engine.IO on addr.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve starts a standalone HTTP server serving Engine.IO on ln.
func (s *Server) Serve(ln net.Listener) error {
	httpSrv := &http.Server{
		Handler: s,
	}
	s.mu.Lock()
	s.ownedHTTPServer = httpSrv
	s.mu.Unlock()

	err := httpSrv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully closes the HTTP server (if owned) and all active Engine.IO sessions.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	baseCancel := s.baseCancel
	httpSrv := s.ownedHTTPServer
	s.ownedHTTPServer = nil
	sockets := make([]*Socket, 0, len(s.clients))
	for _, c := range s.clients {
		sockets = append(sockets, c)
	}
	s.mu.Unlock()

	if baseCancel != nil {
		baseCancel()
	}

	for _, sock := range sockets {
		_ = sock.DisconnectWithReason(CloseReasonServerShutdown, true, nil)
	}

	var httpErr error
	if httpSrv != nil {
		httpErr = httpSrv.Shutdown(ctx)
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return httpErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close immediately closes all active Engine.IO sessions.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.Shutdown(ctx)
}

// Path returns the configured Engine.IO HTTP endpoint path.
func (s *Server) Path() string {
	s.mu.RLock()
	p := s.rc.cfg.Path
	if p == "" {
		p = DefaultPath
	}
	s.mu.RUnlock()
	return p
}

// SetPath dynamically updates the Engine.IO HTTP endpoint path (normalized with leading "/").
func (s *Server) SetPath(p string) {
	if p == "" {
		p = DefaultPath
	}
	if p[0] != '/' {
		p = "/" + p
	}
	s.mu.Lock()
	cfg := s.rc.cfg
	cfg.Path = p
	s.rc = resolveConfig(cfg)
	s.mu.Unlock()
}

// ServeHTTP handles Engine.IO v4 HTTP long-polling and WebSocket upgrade requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Capture an immutable config snapshot under RLock so concurrent SetPath calls are race-free.
	rc := s.configSnapshot()
	if !rc.PathMatches(r.URL.Path) {
		if (r.Header.Get("Upgrade") != "" && rc.allowWebSocket && rc.destroyUpgrade) &&
			(isWebSocketUpgrade(r) || strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade")) {
			s.destroyUpgradeConnection(w, r, rc)
			return
		}
		http.NotFound(w, r)
		return
	}

	// Validate Origin header syntax; if invalid, remove it and reject before preflight/handler execution,
	// applying safe CORS headers first when configured (matching official engine.io/lib/server.ts:245-247,313-322).
	origHeader := r.Header.Get("Origin")
	invalidOrigin := isInvalidOriginHeader(origHeader)
	if invalidOrigin {
		r.Header.Del("Origin")
	}

	// Apply CORS headers BEFORE running user middlewares (matching official engine.io/lib/server.ts:245-247)
	// so cross-origin responses rejected by middlewares still include Access-Control-Allow-Origin headers.
	if cors.Apply(w, r, rc.corsCfg) && !invalidOrigin {
		if rc.cfg.CheckOrigin != nil && !rc.cfg.CheckOrigin(r) {
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeForbidden, "Origin not allowed", map[string]any{"message": "Origin not allowed"}))
			return
		}
		status := http.StatusNoContent
		if rc.corsCfg != nil && rc.corsCfg.OptionsSuccessStatus > 0 {
			status = rc.corsCfg.OptionsSuccessStatus
		}
		w.WriteHeader(status)
		return
	}

	if invalidOrigin {
		errCtx := map[string]any{"name": "INVALID_ORIGIN", "origin": origHeader}
		if isWebSocketUpgrade(r) {
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", errCtx)
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", errCtx))
		return
	}

	// Run HTTP middlewares (with full access to ResponseWriter) after CORS and before RequestMiddleware/verify.
	if s.RunHTTPMiddlewares(w, r) {
		return
	}

	// Run registered request middlewares (matching official engine.use()).
	s.mu.RLock()
	mws := append([]RequestMiddleware(nil), s.reqMiddlewares...)
	s.mu.RUnlock()
	for _, mw := range mws {
		if err := mw(r); err != nil {
			msg := err.Error()
			if msg == "" {
				msg = defaultErrorMessages[ErrCodeBadRequest]
			}
			// Match official engine.io/lib/server.ts:851,903 (400 Bad request, code 3, MIDDLEWARE_FAILURE).
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, defaultErrorMessages[ErrCodeBadRequest], map[string]any{"name": "MIDDLEWARE_FAILURE", "message": msg})
			if isWebSocketUpgrade(r) {
				s.fireConnError(r, pe)
				abortUpgrade(w, pe)
				return
			}
			s.writeProtocolError(w, r, pe)
			return
		}
	}

	q := r.URL.Query()
	sid := queryParamLast(q, "sid")
	transportName := queryParamLast(q, "transport")
	eioParam := queryParamLast(q, "EIO")

	if isWebSocketUpgrade(r) {
		s.handleWSRequest(w, r, sid, transportName, eioParam, rc)
		return
	}

	// Matched-path requests with non-WebSocket Upgrade headers fall through to verify()
	// (matching official engine.io/lib/server.ts:1001-1012) instead of being destroyed prematurely.
	s.handlePollingRequest(w, r, sid, transportName, eioParam, rc)
}

func (s *Server) destroyUpgradeConnection(w http.ResponseWriter, r *http.Request, cfg ...resolvedConfig) {
	rc := http.NewResponseController(w)
	conn, _, err := rc.Hijack()
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	serverRC := s.configSnapshot()
	if len(cfg) > 0 {
		serverRC = cfg[0]
	}
	if !s.addWG() {
		_ = conn.Close()
		return
	}
	var closeOnce sync.Once
	closeConn := func() {
		closeOnce.Do(func() {
			_ = conn.Close()
		})
	}
	stopBase := context.AfterFunc(s.Context(), closeConn)
	timer := time.AfterFunc(serverRC.destroyUpgradeTO, closeConn)
	go func() {
		defer s.wg.Done()
		defer timer.Stop()
		defer stopBase()
		defer closeConn()
		_ = conn.SetReadDeadline(time.Now().Add(serverRC.destroyUpgradeTO))
		buf := make([]byte, 1)
		_, _ = conn.Read(buf)
	}()
	_ = r
}

func (s *Server) handlePollingRequest(w http.ResponseWriter, r *http.Request, sid, transportName, eioParam string, cfg ...resolvedConfig) {
	rc := s.configSnapshot()
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	// Existing session checks: unknown sid (code 1) FIRST, then transport/protocol mismatch (matching official server.ts:302-352).
	if sid != "" {
		sock, ok := s.getClient(sid)
		if !ok {
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnknownSID, "", map[string]any{"sid": sid}))
			return
		}
		if transportName == string(TransportWebSocket) && rc.allowWebSocket {
			prevTr := string(sock.Transport().Name())
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{
				"name":              "TRANSPORT_MISMATCH",
				"transport":         transportName,
				"previousTransport": prevTr,
			}))
			return
		}
		if !rc.allowPolling || transportName != string(TransportPolling) {
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnknownTransport, "", map[string]any{"transport": transportName}))
			return
		}
		if rc.cfg.CheckOrigin != nil && !rc.cfg.CheckOrigin(r) {
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeForbidden, "Origin not allowed", map[string]any{"message": "Origin not allowed"}))
			return
		}
		if eioParam != "4" {
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{
				"name":             "PROTOCOL_MISMATCH",
				"protocol":         eioParam,
				"previousProtocol": "4",
			}))
			return
		}
		switch r.Method {
		case http.MethodGet:
			s.servePollGet(w, r, sock, "", false, rc)
		case http.MethodPost:
			s.servePollPost(w, r, sock, rc)
		default:
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"method": r.Method}))
		}
		return
	}

	// New handshake checks: transport -> CheckOrigin -> GET method (code 2) -> EIO version (code 5) -> AllowRequest.
	if transportName == string(TransportWebSocket) && rc.allowWebSocket {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{
			"transport": transportName,
			"name":      "TRANSPORT_HANDSHAKE_ERROR",
		}))
		return
	}
	if !rc.allowPolling || transportName != string(TransportPolling) {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnknownTransport, "", map[string]any{"transport": transportName}))
		return
	}
	if rc.cfg.CheckOrigin != nil && !rc.cfg.CheckOrigin(r) {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeForbidden, "Origin not allowed", map[string]any{"message": "Origin not allowed"}))
		return
	}

	if r.Method != http.MethodGet {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadHandshakeMethod, "", map[string]any{"method": r.Method}))
		return
	}
	if rc.cfg.AllowRequestWithContext != nil {
		reqCtx, cancel := s.requestContext(r)
		err := rc.cfg.AllowRequestWithContext(reqCtx, r)
		reqErr := r.Context().Err()
		cancel()
		if err != nil {
			if errors.Is(err, context.Canceled) && reqErr != nil && s.Context().Err() == nil {
				return
			}
			msg := err.Error()
			if msg == "" {
				msg = "Forbidden"
			}
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeForbidden, msg, map[string]any{"message": msg}))
			return
		}
	}
	if rc.cfg.AllowRequest != nil {
		if err := rc.cfg.AllowRequest(r); err != nil {
			msg := err.Error()
			if msg == "" {
				msg = "Forbidden"
			}
			s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeForbidden, msg, map[string]any{"message": msg}))
			return
		}
	}
	if eioParam != "4" {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnsupportedProtocolVersion, "", map[string]any{"protocol": eioParam}))
		return
	}

	sock, err := s.createPollingSocket(r, rc)
	if err != nil {
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil && s.Context().Err() == nil {
			return
		}
		if errors.Is(err, ErrClosed) {
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Server is closed", map[string]any{"name": "SERVER_SHUTDOWN"})
			pe.Status = http.StatusServiceUnavailable
			s.writeProtocolError(w, r, pe)
			return
		}
		code := ErrCodeBadRequest
		errName := "ID_GENERATION_ERROR"
		if errors.Is(err, ErrDuplicateSID) {
			errName = "DUPLICATE_SID"
		}
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(code, "Bad request", map[string]any{"name": errName, "error": err.Error()}))
		return
	}
	// Match official engine.io/lib/socket.ts:148-155: arm pingIntervalTimer on open
	// before writing the initial open response so client sleep(PING_INTERVAL+PING_TIMEOUT)
	// never races ahead of the server's ping timeout timer.
	sock.startHeartbeat()
	s.servePollGet(w, r, sock, sock.id, true, rc)
}

func (s *Server) servePollGet(w http.ResponseWriter, r *http.Request, sock *Socket, cookieSID string, isInitial bool, cfg ...resolvedConfig) {
	if sock.ReadyState() == StateClosed {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnknownSID, "", map[string]any{"sid": sock.id}))
		return
	}
	if sock.upgradedAt.Load() || sock.pollingDiscarded || sock.Transport().Name() != TransportPolling {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"name": "TRANSPORT_MISMATCH"}))
		return
	}

	rc := s.configSnapshot()
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	compressCapable := rc.httpCompEnabled
	waiter := pollGetWaiter{
		respCh:          make(chan pollGetResp, 1),
		compressCapable: compressCapable,
		cookieSID:       cookieSID,
	}

	select {
	case sock.pollGetCh <- waiter:
	case <-sock.Done():
		if isInitial {
			_ = sock.Disconnect(true)
		}
		s.writeRawError(w, http.StatusBadRequest, "")
		return
	case <-r.Context().Done():
		if isInitial {
			// Initial polling GET aborted before delivery: immediately close the newly created session
			// so s.run(), s.dispatchLoop(), s.clients, and s.wg never leak.
			_ = sock.Disconnect(true)
		}
		return
	}

	select {
	case res := <-waiter.respCh:
		if res.err != nil {
			if isInitial {
				_ = sock.Disconnect(true)
			}
			var pe *ProtocolError
			if errors.As(res.err, &pe) {
				s.writeProtocolErrorNoConnErr(w, pe)
			} else {
				s.writeRawError(w, http.StatusBadRequest, "")
			}
			return
		}
		if isInitial {
			// Fire OnConnection BEFORE writing initial 0{...} response so OnMessage is registered
			// before the client receives open; any sock.Send() inside OnConnection queues in writeBuffer
			// without mutating res.data (already pre-encoded as immutable string) and flushes on next GET.
			s.fireConnectionOnce(sock)
		}
		writeErr := s.writePollResponse(w, r, res.data, res.compressAllowed, cookieSID, isInitial || res.wasInitial)
		if isInitial && writeErr != nil {
			_ = sock.Disconnect(true)
			return
		}
		if writeErr == nil {
			sock.firePollPostWriteHooks(res.sentFns, true)
		}
		select {
		case sock.pollDoneCh <- struct{}{}:
		default:
		}

	case <-sock.Done():
		select {
		case res := <-waiter.respCh:
			if res.err == nil {
				if isInitial {
					s.fireConnectionOnce(sock)
				}
				if s.writePollResponse(w, r, res.data, res.compressAllowed, cookieSID, isInitial || res.wasInitial) == nil {
					sock.firePollPostWriteHooks(res.sentFns, true)
				}
				select {
				case sock.pollDoneCh <- struct{}{}:
				default:
				}
				return
			}
		default:
		}
		s.writeRawError(w, http.StatusBadRequest, "")

	case <-r.Context().Done():
		select {
		case res := <-waiter.respCh:
			if res.err == nil {
				if isInitial {
					s.fireConnectionOnce(sock)
				}
				writeErr := s.writePollResponse(w, r, res.data, res.compressAllowed, cookieSID, isInitial || res.wasInitial)
				if isInitial && writeErr != nil {
					_ = sock.Disconnect(true)
					return
				}
				if writeErr == nil {
					sock.firePollPostWriteHooks(res.sentFns, true)
				}
				select {
				case sock.pollDoneCh <- struct{}{}:
				default:
				}
				return
			}
		default:
		}
		if isInitial {
			_ = sock.Disconnect(true)
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
		select {
		case sock.pollAbortCh <- &waiter:
		default:
		}
		s.writeRawError(w, http.StatusBadRequest, "")
	}
}

func (s *Server) servePollPost(w http.ResponseWriter, r *http.Request, sock *Socket, cfg ...resolvedConfig) {
	if sock.ReadyState() == StateClosed {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeUnknownSID, "", map[string]any{"sid": sock.id}))
		return
	}
	if sock.upgradedAt.Load() || sock.Transport().Name() != TransportPolling {
		s.writeProtocolError(w, r, NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"name": "TRANSPORT_MISMATCH"}))
		return
	}
	// Match official engine.io/lib/server.ts:325-342 & polling.ts:101-187:
	// while a polling session is orderly closing (StateClosing), still accept matching-transport
	// POST requests with HTTP 200 "ok" rather than returning a misleading TRANSPORT_MISMATCH.
	if sock.ReadyState() == StateClosing {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}

	rcCfg := s.configSnapshot()
	if len(cfg) > 0 {
		rcCfg = cfg[0]
	}

	// Check POST overlap FIRST, then Content-Type, matching official polling.ts:101-115.
	startResp := make(chan bool, 1)
	select {
	case sock.pollPostStartCh <- startResp:
	case <-sock.Done():
		s.writeRawError(w, http.StatusBadRequest, "")
		return
	case <-r.Context().Done():
		return
	}
	select {
	case ok := <-startResp:
		if !ok {
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
	case <-sock.Done():
		s.writeRawError(w, http.StatusBadRequest, "")
		return
	case <-r.Context().Done():
		// Client aborted right after activePost was granted: reset activePost and close session
		// (matching official polling.ts:140-143).
		sock.resetActivePost()
		if !sock.upgradedAt.Load() {
			_ = sock.disconnectWithReason(CloseReasonTransportError, true, errors.New("data request connection closed prematurely"))
		}
		return
	}

	if ct := r.Header.Get("Content-Type"); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if (err == nil && strings.EqualFold(mediaType, "application/octet-stream")) ||
			strings.EqualFold(strings.TrimSpace(ct), "application/octet-stream") {
			_ = sock.disconnectWithReason(CloseReasonTransportError, true, ErrInvalidContent)
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
	}

	// Enforce request body timeout with both SetReadDeadline (HTTP/1.x) and wall-clock timer fallback (HTTP/2 / custom ResponseWriter).
	var bodyTimedOut atomic.Bool
	rc := http.NewResponseController(w)
	bodyTimeout := rcCfg.cfg.HTTPRequestBodyTimeout
	if bodyTimeout > 0 {
		var bodyTimerMu sync.Mutex
		var bodyTimerDone bool
		_ = rc.SetReadDeadline(time.Now().Add(bodyTimeout))
		timer := time.AfterFunc(bodyTimeout, func() {
			bodyTimerMu.Lock()
			if bodyTimerDone {
				bodyTimerMu.Unlock()
				return
			}
			bodyTimedOut.Store(true)
			_ = rc.SetReadDeadline(time.Now())
			_ = r.Body.Close()
			bodyTimerMu.Unlock()
		})
		defer func() {
			bodyTimerMu.Lock()
			bodyTimerDone = true
			timer.Stop()
			_ = rc.SetReadDeadline(time.Time{})
			bodyTimerMu.Unlock()
		}()
	}

	// Cancel body read immediately if session closes OR upgrades to WebSocket while reading POST body.
	postAbortCh, postCancel := sock.setActivePostBodyCancel(func() {
		_ = r.Body.Close()
		_ = rc.SetReadDeadline(time.Now())
	})
	cancelActivePost := func() {
		if postCancel != nil {
			postCancel()
		}
		_ = rc.SetReadDeadline(time.Time{})
	}
	defer cancelActivePost()
	body, status, err := readLimitedBody(r, rcCfg.cfg.MaxHTTPBufferSize, rcCfg.cfg.MaxBufferedChunks, sock.Done(), postAbortCh)
	// Unregister active POST abort immediately once body has been fully read so subsequent
	// disconnectWithReason/finishCloseLocked cannot poison the HTTP/1.1 keep-alive connReader.
	cancelActivePost()
	if err != nil {
		if sock.upgradedAt.Load() || (errors.Is(err, ErrTransportClosed) && sock.ReadyState() == StateClosed) {
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
		if bodyTimedOut.Load() {
			status = http.StatusRequestTimeout
			err = ErrHTTPRequestTimeout
		}
		_ = sock.disconnectWithReason(CloseReasonTransportError, true, err)
		if status == http.StatusRequestEntityTooLarge {
			s.writeRawError(w, http.StatusRequestEntityTooLarge, "")
			return
		}
		if status == http.StatusRequestTimeout {
			s.writeRawError(w, http.StatusRequestTimeout, "")
			return
		}
		s.writeRawError(w, http.StatusBadRequest, "")
		return
	}

	packets, decodeErr := DecodePayload(string(body))
	if len(packets) > 0 {
		dataResp := make(chan error, 1)
		select {
		case sock.pollPostDataCh <- pollPostDataReq{packets: packets, resp: dataResp}:
		case <-sock.Done():
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}

		var respErr error
		select {
		case respErr = <-dataResp:
		default:
			select {
			case respErr = <-dataResp:
			case <-sock.Done():
				select {
				case respErr = <-dataResp:
				default:
					s.writeRawError(w, http.StatusBadRequest, "")
					return
				}
			}
		}
		if decodeErr != nil {
			_ = sock.disconnectWithReason(CloseReasonParseError, true, ErrInvalidPacket)
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
		if respErr != nil {
			s.writeRawError(w, http.StatusBadRequest, "")
			return
		}
	} else if decodeErr != nil {
		_ = sock.disconnectWithReason(CloseReasonParseError, true, ErrInvalidPacket)
		s.writeRawError(w, http.StatusBadRequest, "")
		return
	}
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	if ua := r.UserAgent(); strings.Contains(ua, ";MSIE") || strings.Contains(ua, "Trident/") {
		h.Set("X-XSS-Protection", "0")
	}
	h.Set("Content-Type", "text/html")
	h.Set("Content-Length", "2")
	s.fireHeaders(h, r)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) handleWSRequest(w http.ResponseWriter, r *http.Request, sid, transportName, eioParam string, cfg ...resolvedConfig) {
	rc := s.configSnapshot()
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	if !rc.allowWebSocket || transportName != string(TransportWebSocket) {
		pe := NewProtocolErrorWithContext(ErrCodeUnknownTransport, "", map[string]any{"transport": transportName})
		s.fireConnError(r, pe)
		abortUpgrade(w, pe)
		return
	}
	// Validate Origin header syntax for WS upgrades as well (matching official verify()).
	if isInvalidOriginHeader(r.Header.Get("Origin")) {
		orig := r.Header.Get("Origin")
		r.Header.Del("Origin")
		pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"name": "INVALID_ORIGIN", "origin": orig})
		s.fireConnError(r, pe)
		abortUpgrade(w, pe)
		return
	}
	if rc.cfg.CheckOrigin != nil && !rc.cfg.CheckOrigin(r) {
		pe := NewProtocolErrorWithContext(ErrCodeForbidden, "Origin not allowed", map[string]any{"message": "Origin not allowed"})
		s.fireConnError(r, pe)
		abortUpgrade(w, pe)
		return
	}

	// Match official engine.io/lib/transport.ts:109: supportsBinary = !(req._query && req._query.b64).
	// Any non-empty b64 query parameter (including b64=0, b64=1, b64=false) disables native binary frames.
	// Also respects official Object.fromEntries(url.searchParams.entries()) last-value-wins for repeated b64.
	q := r.URL.Query()
	b64Vals, hasB64 := q["b64"]
	supportsBin := !hasB64 || len(b64Vals) == 0 || b64Vals[len(b64Vals)-1] == ""
	validWSReq := r.Header.Get("Sec-WebSocket-Key") != ""

	if sid == "" {
		if s.isClosed() {
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Server is closed", map[string]any{"name": "SERVER_SHUTDOWN"})
			pe.Status = http.StatusServiceUnavailable
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}
		if rc.cfg.AllowRequestWithContext != nil {
			reqCtx, cancel := s.requestContext(r)
			err := rc.cfg.AllowRequestWithContext(reqCtx, r)
			reqErr := r.Context().Err()
			cancel()
			if err != nil {
				if errors.Is(err, context.Canceled) && reqErr != nil && s.Context().Err() == nil {
					return
				}
				msg := err.Error()
				if msg == "" {
					msg = "Forbidden"
				}
				pe := NewProtocolErrorWithContext(ErrCodeForbidden, msg, map[string]any{"message": msg})
				s.fireConnError(r, pe)
				abortUpgrade(w, pe)
				return
			}
		}
		if rc.cfg.AllowRequest != nil {
			if err := rc.cfg.AllowRequest(r); err != nil {
				msg := err.Error()
				if msg == "" {
					msg = "Forbidden"
				}
				pe := NewProtocolErrorWithContext(ErrCodeForbidden, msg, map[string]any{"message": msg})
				s.fireConnError(r, pe)
				abortUpgrade(w, pe)
				return
			}
		}
		if eioParam != "4" {
			pe := NewProtocolErrorWithContext(ErrCodeUnsupportedProtocolVersion, "", map[string]any{"protocol": eioParam})
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}

		reqCtx, reqCancel := s.requestContext(r)
		newSID, err := s.nextSID(reqCtx, r)
		reqErr := r.Context().Err()
		reqCancel()
		if err != nil {
			if errors.Is(err, context.Canceled) && reqErr != nil && s.Context().Err() == nil {
				return
			}
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"name": "ID_GENERATION_ERROR", "error": err.Error()})
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}

		openPkt, err := EncodeOpenPacket(OpenPayload{
			SID:          newSID,
			Upgrades:     []string{},
			PingInterval: rc.cfg.PingInterval.Milliseconds(),
			PingTimeout:  rc.cfg.PingTimeout.Milliseconds(),
			MaxPayload:   rc.maxPayloadWireValue(),
		})
		if err != nil {
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Bad request", map[string]any{"name": "ID_GENERATION_ERROR", "error": err.Error()})
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}

		if validWSReq {
			h := w.Header()
			if rc.cfg.Cookie != nil {
				if ck := s.buildSIDCookie(newSID); ck != nil {
					if prio := rc.cfg.Cookie.Priority; prio != "" {
						h.Add("Set-Cookie", ck.String()+"; Priority="+prio)
					} else {
						http.SetCookie(w, ck)
					}
				}
			}
			s.fireInitialHeaders(h, r)
			s.fireHeaders(h, r)
		}

		if s.isClosed() {
			pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "Server is closed", map[string]any{"name": "SERVER_SHUTDOWN"})
			pe.Status = http.StatusServiceUnavailable
			s.fireConnError(r, pe)
			abortUpgrade(w, pe)
			return
		}

		conn, err := acceptWebSocket(w, r, rc)
		if err != nil {
			s.fireConnError(r, NewProtocolError(ErrCodeBadRequest, err.Error()))
			return
		}

		var sockPtr atomic.Pointer[Socket]
		wsTr := newWSTransport(conn, supportsBin, rc.cfg.MaxHTTPBufferSize, rc.maxPayloadUnlimited,
			func(tr *wsTransport, pkt Packet) {
				if sock := sockPtr.Load(); sock != nil {
					select {
					case sock.pollPacketCh <- wsInboundPacket{fromUpgrade: false, ws: tr, pkt: pkt}:
					case <-sock.Done():
					}
				}
			},
			func(tr *wsTransport, err error) {
				if sock := sockPtr.Load(); sock != nil {
					select {
					case sock.wsClosedCh <- wsClosedEvent{fromUpgrade: false, ws: tr, err: err}:
					case <-sock.Done():
					}
				}
			},
			func(tr *wsTransport) {
				if sock := sockPtr.Load(); sock != nil {
					select {
					case sock.wsWritableCh <- tr:
					case <-sock.Done():
					}
				}
			},
		)

		initPkts := initPktsForConfig(rc, openPkt)

		sock := newSocket(newSID, s, r, wsTr, supportsBin, initPkts, true, rc)
		sock.initialWSPending = true
		sockPtr.Store(sock)

		if regErr := s.registerClient(sock); regErr != nil {
			_ = sock.Disconnect(true)
			<-wsTr.done
			s.fireConnError(r, NewProtocolError(ErrCodeBadRequest, regErr.Error()))
			return
		}
		wsTr.startReader()
		// Fire OnConnection while initialWSPending is true so handlers register lifecycle hooks
		// and any SendMessage inside OnConnection queues strictly after openPkt in writeBuffer.
		s.fireConnection(sock)
		sock.enqueueDispatch(dispatchEvent{kind: dispatchOpen})
		if err := sock.flushInitialWS(); err != nil {
			_ = sock.Disconnect(true)
			<-wsTr.done
			return
		}
		sock.startHeartbeat()
		<-wsTr.done
		return
	}

	// Upgrade WebSocket connection (sid != ""):
	// Check unknown sid (code 1) FIRST, then EIO version (code 3) — matching official server.ts:326-352.
	sock, ok := s.getClient(sid)
	if !ok {
		pe := NewProtocolErrorWithContext(ErrCodeUnknownSID, "", map[string]any{"sid": sid})
		s.fireConnError(r, pe)
		abortUpgrade(w, pe)
		return
	}
	if eioParam != "4" {
		pe := NewProtocolErrorWithContext(ErrCodeBadRequest, "", map[string]any{"name": "PROTOCOL_MISMATCH", "protocol": eioParam, "previousProtocol": "4"})
		s.fireConnError(r, pe)
		abortUpgrade(w, pe)
		return
	}

	if validWSReq && !sock.upgradedAt.Load() {
		s.fireHeaders(w.Header(), r)
	}
	conn, err := acceptWebSocket(w, r, rc)
	if err != nil {
		s.fireConnError(r, NewProtocolError(ErrCodeBadRequest, err.Error()))
		return
	}

	if sock.upgradedAt.Load() {
		// Duplicate WS for already-upgraded session: accept and close cleanly without disrupting active WS.
		_ = conn.Close(websocket.StatusNormalClosure, "")
		return
	}

	upgradeSupportsBin := sock.supportsBin && supportsBin
	wsTr := newWSTransport(conn, upgradeSupportsBin, rc.cfg.MaxHTTPBufferSize, rc.maxPayloadUnlimited,
		func(tr *wsTransport, pkt Packet) {
			select {
			case sock.pollPacketCh <- wsInboundPacket{fromUpgrade: true, ws: tr, pkt: pkt}:
			case <-sock.Done():
			}
		},
		func(tr *wsTransport, err error) {
			select {
			case sock.wsClosedCh <- wsClosedEvent{fromUpgrade: true, ws: tr, err: err}:
			case <-sock.Done():
			}
		},
		func(tr *wsTransport) {
			select {
			case sock.wsWritableCh <- tr:
			case <-sock.Done():
			}
		},
	)

	attachResp := make(chan bool, 1)
	select {
	case sock.attachWSCh <- sockAttachUpgradeReq{ws: wsTr, resp: attachResp}:
	case <-sock.Done():
		_ = wsTr.Close(false)
		<-wsTr.done
		return
	}

	var accepted bool
	select {
	case accepted = <-attachResp:
	case <-sock.Done():
		_ = wsTr.Close(false)
		<-wsTr.done
		return
	}

	if !accepted {
		_ = wsTr.Close(false)
		<-wsTr.done
		return
	}

	wsTr.startReader()
	<-wsTr.done
}

func (s *Server) createPollingSocket(r *http.Request, cfg ...resolvedConfig) (*Socket, error) {
	rc := s.configSnapshot()
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	reqCtx, reqCancel := s.requestContext(r)
	sid, err := s.nextSID(reqCtx, r)
	reqCancel()
	if err != nil {
		return nil, err
	}
	var upgrades []string
	if rc.allowUpgrades && rc.allowWebSocket {
		upgrades = []string{string(TransportWebSocket)}
	} else {
		upgrades = []string{}
	}
	openPkt, err := EncodeOpenPacket(OpenPayload{
		SID:          sid,
		Upgrades:     upgrades,
		PingInterval: rc.cfg.PingInterval.Milliseconds(),
		PingTimeout:  rc.cfg.PingTimeout.Milliseconds(),
		MaxPayload:   rc.maxPayloadWireValue(),
	})
	if err != nil {
		return nil, err
	}

	pt := &pollingTransport{}
	sock := newSocket(sid, s, r, pt, true, initPktsForConfig(rc, openPkt), false, rc)
	pt.sock = sock
	if regErr := s.registerClient(sock); regErr != nil {
		_ = sock.Disconnect(true)
		return nil, regErr
	}
	return sock, nil
}

func initPktsForConfig(rc resolvedConfig, openPkt Packet) []Packet {
	pkts := []Packet{openPkt}
	if rc.cfg.InitialPacket != "" {
		pkts = append(pkts, TextPacket(PacketMessage, rc.cfg.InitialPacket))
	}
	return pkts
}

func initPkts(s *Server, openPkt Packet) []Packet {
	return initPktsForConfig(s.configSnapshot(), openPkt)
}

type pollingTransport struct {
	state atomic.Int32
	sock  *Socket
}

func (p *pollingTransport) Name() TransportName  { return TransportPolling }
func (p *pollingTransport) SupportsBinary() bool { return false }
func (p *pollingTransport) ReadyState() TransportState {
	if p.sock != nil && p.state.Load() == int32(TransportOpen) && p.sock.ReadyState() == StateClosing {
		return TransportClosing
	}
	return TransportState(p.state.Load())
}
func (p *pollingTransport) IsWritable() bool {
	if p.sock != nil {
		return p.sock.IsWritable()
	}
	return false
}
func (p *pollingTransport) Send([]Packet) error { return nil }
func (p *pollingTransport) Close(bool) error {
	p.state.Store(int32(TransportClosed))
	return nil
}

func (s *Server) nextSID(ctx context.Context, r *http.Request) (string, error) {
	rc := s.configSnapshot()
	var sid string
	var err error
	if rc.cfg.GenerateIDWithContext != nil {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = s.requestContext(r)
			defer cancel()
		}
		sid, err = rc.cfg.GenerateIDWithContext(ctx, r)
	} else if rc.cfg.GenerateID != nil {
		sid, err = rc.cfg.GenerateID(r)
	} else {
		sid, err = idgen.NewID(), nil
	}
	if err != nil {
		return "", err
	}
	if sid == "" {
		return "", errors.New("empty session id generated")
	}
	return sid, nil
}

func (s *Server) registerClient(sock *Socket) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	if _, exists := s.clients[sock.id]; exists {
		s.mu.Unlock()
		return ErrDuplicateSID
	}
	s.clients[sock.id] = sock
	sock.registered.Store(true)
	s.mu.Unlock()
	return nil
}

func (s *Server) getClient(sid string) (*Socket, bool) {
	s.mu.RLock()
	sock, ok := s.clients[sid]
	s.mu.RUnlock()
	return sock, ok
}

func (s *Server) removeClient(sid string) {
	s.mu.Lock()
	delete(s.clients, sid)
	s.mu.Unlock()
}

func (s *Server) fireConnectionOnce(sock *Socket) {
	if sock.initialConnFired.CompareAndSwap(false, true) {
		s.fireConnection(sock)
		sock.enqueueDispatch(dispatchEvent{kind: dispatchOpen})
	}
}

func (s *Server) fireConnection(sock *Socket) {
	s.mu.RLock()
	fns := append([]func(*Socket){}, s.connHandlers...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(sock)
	}
}

func (s *Server) fireConnError(r *http.Request, err *ProtocolError) {
	// Match official engine.io/lib/server.ts:823-828,874-880: connection_error carries
	// the canonical protocol error message (defaultErrorMessages[code]) with custom detail in context.message.
	evtErr := err
	if err != nil {
		if canonical, ok := defaultErrorMessages[err.Code]; ok && canonical != "" {
			cp := *err
			cp.Message = canonical
			evtErr = &cp
		}
	}
	rc := s.configSnapshot()
	if rc.cfg.OnConnectionError != nil {
		rc.cfg.OnConnectionError(r, evtErr)
	}
	s.mu.RLock()
	fns := append([]func(*http.Request, *ProtocolError){}, s.connErrHandlers...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(r, evtErr)
	}
}

func (s *Server) buildSIDCookie(sid string, cfg ...resolvedConfig) *http.Cookie {
	rc := s.configSnapshot()
	if len(cfg) > 0 {
		rc = cfg[0]
	}
	cc := rc.cfg.Cookie
	name := cc.Name
	if name == "" {
		name = "io"
	}
	path := cc.Path
	if path == "" && !cc.DisablePath {
		path = "/"
	}
	httpOnly := true
	if cc.HTTPOnly != nil {
		httpOnly = *cc.HTTPOnly
	}
	sameSite := cc.SameSite
	if sameSite == 0 && !cc.DisableSameSite {
		sameSite = http.SameSiteLaxMode
	}
	return &http.Cookie{
		Name:        name,
		Value:       sid,
		Path:        path,
		Domain:      cc.Domain,
		MaxAge:      cc.MaxAge,
		Expires:     cc.Expires,
		Secure:      cc.Secure,
		HttpOnly:    httpOnly,
		SameSite:    sameSite,
		Partitioned: cc.Partitioned,
	}
}

func (s *Server) writeProtocolErrorNoConnErr(w http.ResponseWriter, pe *ProtocolError) {
	body, _ := json.Marshal(pe)
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(pe.Status)
	_, _ = w.Write(body)
}

func (s *Server) writeProtocolError(w http.ResponseWriter, r *http.Request, pe *ProtocolError) {
	s.fireConnError(r, pe)
	s.writeProtocolErrorNoConnErr(w, pe)
}

func (s *Server) writeRawError(w http.ResponseWriter, status int, msg string) {
	if msg == "" {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(msg))
}
