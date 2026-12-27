package socketio

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// NamespaceMatcher decides dynamically whether a client may connect to a namespace name
// given its Socket.IO auth payload.
type NamespaceMatcher func(name string, auth json.RawMessage) bool

// ParentNamespace manages dynamically matched child namespaces created via Server.OfRegExp or Server.OfMatch.
type ParentNamespace struct {
	server          *Server
	matchFn         NamespaceMatcher
	isRegExp        bool
	cleanupEmpty    bool
	cleanupEmptySet bool

	mu                  sync.RWMutex
	middlewares         []MiddlewareFunc
	connHandlers        []func(*Socket)
	serverSideListeners map[string][]serverSideListener
	children            map[string]*Namespace
}

// Use adds a connection middleware propagated to all future dynamic child namespaces.
func (p *ParentNamespace) Use(mw MiddlewareFunc) *ParentNamespace {
	if mw == nil {
		return p
	}
	p.mu.Lock()
	p.middlewares = append(p.middlewares, mw)
	p.mu.Unlock()
	return p
}

// OnConnection registers a connection callback propagated to all dynamic child namespaces.
func (p *ParentNamespace) OnConnection(fn func(s *Socket)) *ParentNamespace {
	if fn == nil {
		return p
	}
	p.mu.Lock()
	p.connHandlers = append(p.connHandlers, fn)
	p.mu.Unlock()
	return p
}

// OffConnection removes propagated connection handlers from this parent namespace.
// When no callbacks are supplied, all propagated connection handlers are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed.
func (p *ParentNamespace) OffConnection(fn ...func(s *Socket)) *ParentNamespace {
	p.mu.Lock()
	if len(fn) == 0 {
		p.connHandlers = nil
		p.mu.Unlock()
		return p
	}
	list := p.connHandlers
	for _, target := range fn {
		if target == nil {
			continue
		}
		for i, cur := range list {
			if sameFuncPtr(cur, target) {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
	}
	p.connHandlers = list
	p.mu.Unlock()
	return p
}

// OnServerSideEvent registers a server-side event handler propagated to all dynamic child namespaces.
func (p *ParentNamespace) OnServerSideEvent(event string, fn func(ev ServerSideEvent)) *ParentNamespace {
	if fn == nil {
		return p
	}
	p.mu.Lock()
	if p.serverSideListeners == nil {
		p.serverSideListeners = make(map[string][]serverSideListener)
	}
	p.serverSideListeners[event] = append(p.serverSideListeners[event], serverSideListener{fn: fn, once: false})
	p.mu.Unlock()
	return p
}

// SetCleanupEmpty configures whether empty dynamic child namespaces are removed once their last socket disconnects.
// Calling SetCleanupEmpty(false) explicitly overrides Server.Config.CleanupEmptyChildNamespaces == true.
func (p *ParentNamespace) SetCleanupEmpty(cleanup bool) *ParentNamespace {
	p.mu.Lock()
	p.cleanupEmpty = cleanup
	p.cleanupEmptySet = true
	p.mu.Unlock()
	return p
}

func (p *ParentNamespace) getCleanupEmpty() (val bool, explicit bool) {
	p.mu.RLock()
	val = p.cleanupEmpty
	explicit = p.cleanupEmptySet
	p.mu.RUnlock()
	return val, explicit
}

// Children returns a snapshot slice of active dynamic child namespaces created by this parent.
func (p *ParentNamespace) Children() []*Namespace {
	p.mu.RLock()
	out := make([]*Namespace, 0, len(p.children))
	for _, ch := range p.children {
		out = append(out, ch)
	}
	p.mu.RUnlock()
	return out
}

// Server implements a Socket.IO v5 server built on top of Engine.IO v4 (http.Handler).
type Server struct {
	rc  resolvedConfig
	eio *engineio.Server

	yeast Yeast

	closed            atomic.Bool
	cfgMu             sync.RWMutex
	cleanupEmptyChild bool
	connectTimeout    time.Duration
	pathVal           string
	adapterFac        AdapterFactory
	initErrMu         sync.RWMutex
	initErr           error

	mu              sync.RWMutex
	boundEio        *engineio.Server
	namespaces      map[string]*Namespace
	parents         []*ParentNamespace
	clients         map[*client]struct{}
	newNamespaceFns []func(*Namespace)
	sockets         *Namespace // default "/" namespace
	ownedHTTPServer *http.Server
}

func newServer(cfg Config) (*Server, error) {
	rc := resolveConfig(cfg)
	eio := engineio.NewServer(rc.cfg.Engine)

	s := &Server{
		rc:                rc,
		eio:               eio,
		boundEio:          eio,
		cleanupEmptyChild: rc.cfg.CleanupEmptyChildNamespaces,
		connectTimeout:    rc.cfg.ConnectTimeout,
		pathVal:           rc.cfg.Path,
		adapterFac:        rc.adapterFac,
		namespaces:        make(map[string]*Namespace),
		clients:           make(map[*client]struct{}),
	}
	var rootInitErr error
	s.sockets, rootInitErr = s.ofWithErr("/")
	if rootInitErr != nil {
		_ = eio.Close()
		return nil, rootInitErr
	}
	s.bindEngine(eio)
	return s, nil
}

// NewServerWithError creates a new Socket.IO v5 server and returns an error if the
// default namespace adapter fails to initialize (recommended for Redis/cluster setups).
func NewServerWithError(cfg Config) (*Server, error) {
	return newServer(cfg)
}

// NewServer creates a new Socket.IO v5 server with the given configuration.
// If the default namespace adapter fails to initialize, the error is logged and recorded
// on Server.InitError() and Server.Sockets().AdapterInitError(); use NewServerWithError
// to receive initialization failures directly as an error.
func NewServer(cfg Config) *Server {
	rc := resolveConfig(cfg)
	eio := engineio.NewServer(rc.cfg.Engine)

	s := &Server{
		rc:                rc,
		eio:               eio,
		boundEio:          eio,
		cleanupEmptyChild: rc.cfg.CleanupEmptyChildNamespaces,
		connectTimeout:    rc.cfg.ConnectTimeout,
		pathVal:           rc.cfg.Path,
		adapterFac:        rc.adapterFac,
		namespaces:        make(map[string]*Namespace),
		clients:           make(map[*client]struct{}),
	}
	var rootInitErr error
	s.sockets, rootInitErr = s.ofWithErr("/")
	if rootInitErr != nil {
		s.setInitErr(rootInitErr)
	}
	s.bindEngine(eio)
	return s
}

// InitError returns any adapter initialization error recorded on this server, or nil if healthy.
func (s *Server) InitError() error {
	s.initErrMu.RLock()
	err := s.initErr
	s.initErrMu.RUnlock()
	return err
}

func (s *Server) setInitErr(err error) {
	s.initErrMu.Lock()
	s.initErr = err
	s.initErrMu.Unlock()
}

func (s *Server) clearInitErr() {
	s.setInitErr(nil)
}

func (s *Server) isOpen() bool {
	return !s.closed.Load()
}

func (s *Server) bindEngine(eio *engineio.Server) {
	eio.OnConnection(func(eioSock *engineio.Socket) {
		c := newClient(s, eioSock)
		c.onCloseHook = func() {
			s.mu.Lock()
			delete(s.clients, c)
			s.mu.Unlock()
		}
		s.mu.Lock()
		s.clients[c] = struct{}{}
		s.mu.Unlock()
		eioSock.OnClose(func(_ engineio.CloseReason, _ error) {
			s.mu.Lock()
			delete(s.clients, c)
			s.mu.Unlock()
		})
		if eioSock.ReadyState() == engineio.StateClosed {
			s.mu.Lock()
			delete(s.clients, c)
			s.mu.Unlock()
		}
	})
}

// UseHTTP registers an HTTP middleware with access to http.ResponseWriter executed after CORS
// and before Engine.IO handshake/session handling. Returning true halts request processing.
func (s *Server) UseHTTP(mw engineio.HTTPMiddleware) *Server {
	if mw == nil {
		return s
	}
	s.mu.RLock()
	eio := s.eio
	s.mu.RUnlock()
	if eio != nil {
		eio.UseHTTP(mw)
	}
	return s
}

// Bind binds this Socket.IO server to an existing Engine.IO v4 server instance.
// Call Bind once before serving traffic; hot-rebinding while active connections exist
// is not supported and does not shut down the previously bound Engine.IO server.
func (s *Server) Bind(eio *engineio.Server) {
	if eio == nil {
		return
	}
	s.cfgMu.Lock()
	s.mu.Lock()
	if s.boundEio == eio {
		s.eio = eio
		s.pathVal = eio.Path()
		s.mu.Unlock()
		s.cfgMu.Unlock()
		return
	}
	s.eio = eio
	s.boundEio = eio
	s.pathVal = eio.Path()
	s.mu.Unlock()
	s.cfgMu.Unlock()
	s.bindEngine(eio)
}

// HTTPServer returns the owned *http.Server created by ListenAndServe/Serve, or nil if mounted via ServeHTTP.
func (s *Server) HTTPServer() *http.Server {
	s.mu.RLock()
	srv := s.ownedHTTPServer
	s.mu.RUnlock()
	return srv
}

// ConnectTimeout returns the current namespace connect timeout.
func (s *Server) ConnectTimeout() time.Duration {
	s.cfgMu.RLock()
	d := s.connectTimeout
	s.cfgMu.RUnlock()
	return d
}

// SetConnectTimeout dynamically updates the timeout for clients completing their first namespace CONNECT.
func (s *Server) SetConnectTimeout(d time.Duration) {
	s.cfgMu.Lock()
	s.connectTimeout = d
	s.cfgMu.Unlock()
}

func normalizeSocketIOPath(p string) string {
	if p == "" {
		p = DefaultPath
	}
	if p[0] != '/' {
		p = "/" + p
	}
	trimmed := p
	for len(trimmed) > 1 && trimmed[len(trimmed)-1] == '/' {
		trimmed = trimmed[:len(trimmed)-1]
	}
	return trimmed
}

// SetPath dynamically updates the Socket.IO endpoint path (normalized with leading "/")
// and propagates it to the underlying Engine.IO server.
func (s *Server) SetPath(p string) {
	trimmed := normalizeSocketIOPath(p)

	s.cfgMu.Lock()
	s.pathVal = trimmed
	s.mu.RLock()
	eio := s.eio
	if eio != nil {
		eio.SetPath(trimmed)
	}
	s.mu.RUnlock()
	s.cfgMu.Unlock()
}

// Adapter returns the configured AdapterFactory.
func (s *Server) Adapter() AdapterFactory {
	s.cfgMu.RLock()
	fac := s.adapterFac
	s.cfgMu.RUnlock()
	return fac
}

// SetAdapter dynamically replaces the AdapterFactory and re-initializes existing namespaces.
// If any new adapter fails Init(), all newly created adapters are closed, existing adapters
// remain intact, and the error is returned.
func (s *Server) SetAdapter(fac AdapterFactory) error {
	if fac == nil {
		fac = func(nsp *Namespace) Adapter { return NewMemoryAdapter(nsp) }
	}

	s.mu.RLock()
	nsps := make([]*Namespace, 0, len(s.namespaces))
	for _, n := range s.namespaces {
		nsps = append(nsps, n)
	}
	s.mu.RUnlock()

	type preparedSwap struct {
		nsp  *Namespace
		next Adapter
	}
	prepared := make([]preparedSwap, 0, len(nsps))
	for _, n := range nsps {
		next := fac(n)
		if next == nil {
			next = NewMemoryAdapter(n)
		}
		if err := next.Init(); err != nil {
			_ = next.Close()
			for _, p := range prepared {
				_ = p.next.Close()
			}
			return fmt.Errorf("%w: nsp=%s: %w", ErrAdapterInitFailed, n.Name(), err)
		}
		prepared = append(prepared, preparedSwap{nsp: n, next: next})
	}

	s.cfgMu.Lock()
	s.adapterFac = fac
	s.cfgMu.Unlock()

	var toClose []Adapter
	s.mu.Lock()
	if !s.isOpen() {
		s.mu.Unlock()
		for _, p := range prepared {
			_ = p.next.Close()
		}
		return ErrSocketClosed
	}
	for _, p := range prepared {
		old := p.nsp.swapAdapter(p.next)
		p.nsp.clearInitErr()
		if old != nil {
			toClose = append(toClose, old)
		}
	}
	s.mu.Unlock()

	for _, old := range toClose {
		_ = old.Close()
	}
	s.clearInitErr()
	return nil
}

// Engine returns the underlying Engine.IO v4 server instance.
func (s *Server) Engine() *engineio.Server {
	s.mu.RLock()
	eio := s.eio
	s.mu.RUnlock()
	return eio
}

// Sockets returns the default "/" Namespace.
func (s *Server) Sockets() *Namespace  { return s.sockets }
func (s *Server) AllSockets() []string { return s.sockets.AllSockets() }

// Namespaces returns a snapshot slice of all currently registered namespaces.
func (s *Server) Namespaces() []*Namespace {
	s.mu.RLock()
	out := make([]*Namespace, 0, len(s.namespaces))
	for _, nsp := range s.namespaces {
		out = append(out, nsp)
	}
	s.mu.RUnlock()
	return out
}

// OnNewNamespace registers a callback invoked whenever a new non-"/" namespace is created.
func (s *Server) OnNewNamespace(fn func(nsp *Namespace)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.newNamespaceFns = append(s.newNamespaceFns, fn)
	s.mu.Unlock()
}

// OffNewNamespace removes new-namespace handlers registered on this server.
// When no callbacks are supplied, all new-namespace handlers are removed.
// When one or more callbacks are supplied, the first matching occurrence of each callback is removed
// (matching official server.off("new_namespace", fn)).
func (s *Server) OffNewNamespace(fn ...func(nsp *Namespace)) {
	s.mu.Lock()
	if len(fn) == 0 {
		s.newNamespaceFns = nil
		s.mu.Unlock()
		return
	}
	list := s.newNamespaceFns
	for _, target := range fn {
		if target == nil {
			continue
		}
		for i, cur := range list {
			if sameFuncPtr(cur, target) {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
	}
	s.newNamespaceFns = list
	s.mu.Unlock()
}

func (s *Server) fireNewNamespace(nsp *Namespace) {
	s.mu.RLock()
	fns := append([]func(*Namespace){}, s.newNamespaceFns...)
	s.mu.RUnlock()
	for _, fn := range fns {
		fn(nsp)
	}
}

// CleanupEmptyChildNamespaces reports whether empty dynamic child namespaces are automatically removed.
func (s *Server) CleanupEmptyChildNamespaces() bool {
	s.cfgMu.RLock()
	v := s.cleanupEmptyChild
	s.cfgMu.RUnlock()
	return v
}

// SetCleanupEmptyChildNamespaces dynamically toggles automatic cleanup of empty dynamic child namespaces.
func (s *Server) SetCleanupEmptyChildNamespaces(v bool) {
	s.cfgMu.Lock()
	s.cleanupEmptyChild = v
	s.cfgMu.Unlock()
}

// Of returns (creating if necessary) the Namespace identified by name.
// "" normalizes to "/", and "admin" normalizes to "/admin".
// Optional onConn callbacks are registered immediately if provided.
func (s *Server) Of(name string, onConn ...func(*Socket)) *Namespace {
	nsp, initErr := s.ofWithErr(name, onConn...)
	if initErr != nil {
		s.setInitErr(initErr)
	}
	return nsp
}

func (s *Server) ofWithErr(name string, onConn ...func(*Socket)) (*Namespace, error) {
	norm := NormalizeNamespace(name)
	s.mu.RLock()
	if existing, ok := s.namespaces[norm]; ok {
		s.mu.RUnlock()
		for _, fn := range onConn {
			existing.OnConnection(fn)
		}
		return existing, nil
	}
	var regexParents []*ParentNamespace
	if norm != "/" {
		for _, p := range s.parents {
			if p.isRegExp {
				regexParents = append(regexParents, p)
			}
		}
	}
	s.mu.RUnlock()

	var matchedParent *ParentNamespace
	for _, p := range regexParents {
		if p.matchFn != nil && p.matchFn(norm, nil) {
			matchedParent = p
			break
		}
	}

	nsp, initErr := newNamespace(norm, s)
	if initErr != nil && matchedParent != nil {
		if oldAdapter := nsp.getAdapter(); oldAdapter != nil {
			_ = oldAdapter.Close()
		}
		return nil, initErr
	}
	if matchedParent != nil {
		nsp.isDynamic = true
		nsp.parent = matchedParent
		matchedParent.mu.RLock()
		mws := append([]MiddlewareFunc(nil), matchedParent.middlewares...)
		handlers := append([]func(*Socket){}, matchedParent.connHandlers...)
		ssListeners := make(map[string][]serverSideListener, len(matchedParent.serverSideListeners))
		for k, v := range matchedParent.serverSideListeners {
			ssListeners[k] = append([]serverSideListener(nil), v...)
		}
		matchedParent.mu.RUnlock()
		nsp.middlewares = mws
		nsp.connHandlers = handlers
		nsp.serverSideListeners = ssListeners
	}

	s.mu.Lock()
	if existing, ok := s.namespaces[norm]; ok {
		s.mu.Unlock()
		if oldAdapter := nsp.getAdapter(); oldAdapter != nil {
			_ = oldAdapter.Close()
		}
		for _, fn := range onConn {
			existing.OnConnection(fn)
		}
		return existing, nil
	}
	s.namespaces[norm] = nsp
	if matchedParent != nil {
		matchedParent.mu.Lock()
		matchedParent.children[norm] = nsp
		matchedParent.mu.Unlock()
	}
	s.mu.Unlock()

	for _, fn := range onConn {
		nsp.OnConnection(fn)
	}
	if norm != "/" {
		s.rc.logger.Debug("socketio: namespace created", "nsp", norm)
		s.fireNewNamespace(nsp)
	}
	return nsp, initErr
}

// OfRegExp registers a dynamic parent namespace matching any namespace name against re.
// Optional onConn callbacks are registered immediately on the parent namespace.
func (s *Server) OfRegExp(re *regexp.Regexp, onConn ...func(*Socket)) *ParentNamespace {
	return s.registerParent(func(name string, _ json.RawMessage) bool {
		return re != nil && re.MatchString(name)
	}, true, onConn...)
}

// OfMatch registers a dynamic parent namespace whose match function authorizes child namespace creation.
// Optional onConn callbacks are registered immediately on the parent namespace.
func (s *Server) OfMatch(fn NamespaceMatcher, onConn ...func(*Socket)) *ParentNamespace {
	return s.registerParent(fn, false, onConn...)
}

func (s *Server) registerParent(fn NamespaceMatcher, isRegExp bool, onConn ...func(*Socket)) *ParentNamespace {
	pn := &ParentNamespace{
		server:   s,
		matchFn:  fn,
		isRegExp: isRegExp,
		children: make(map[string]*Namespace),
	}
	for _, cb := range onConn {
		pn.OnConnection(cb)
	}
	s.mu.Lock()
	s.parents = append(s.parents, pn)
	s.mu.Unlock()
	return pn
}

func (s *Server) getNamespace(norm string) *Namespace {
	s.mu.RLock()
	nsp := s.namespaces[norm]
	s.mu.RUnlock()
	return nsp
}

func (s *Server) getOrCreateNamespace(norm string, auth json.RawMessage) *Namespace {
	s.mu.RLock()
	nsp := s.namespaces[norm]
	parents := append([]*ParentNamespace(nil), s.parents...)
	s.mu.RUnlock()
	if nsp != nil {
		return nsp
	}

	for _, p := range parents {
		if p.matchFn != nil && p.matchFn(norm, auth) {
			child, initErr := newNamespace(norm, s)
			if initErr != nil {
				if oldAdapter := child.getAdapter(); oldAdapter != nil {
					_ = oldAdapter.Close()
				}
				return nil
			}
			child.isDynamic = true
			child.parent = p

			p.mu.RLock()
			mws := append([]MiddlewareFunc(nil), p.middlewares...)
			handlers := append([]func(*Socket){}, p.connHandlers...)
			ssListeners := make(map[string][]serverSideListener, len(p.serverSideListeners))
			for k, v := range p.serverSideListeners {
				ssListeners[k] = append([]serverSideListener(nil), v...)
			}
			p.mu.RUnlock()

			child.middlewares = mws
			child.connHandlers = handlers
			child.serverSideListeners = ssListeners

			s.mu.Lock()
			if existing, ok := s.namespaces[norm]; ok {
				s.mu.Unlock()
				if oldAdapter := child.getAdapter(); oldAdapter != nil {
					_ = oldAdapter.Close()
				}
				return existing
			}
			s.namespaces[norm] = child
			p.mu.Lock()
			p.children[norm] = child
			p.mu.Unlock()
			s.mu.Unlock()

			s.rc.logger.Debug("socketio: dynamic namespace created", "nsp", norm)
			s.fireNewNamespace(child)
			return child
		}
	}
	return nil
}

func (s *Server) cleanupEmptyChildNamespace(nsp *Namespace) {
	if !nsp.isEmptyForCleanup() {
		return
	}

	s.mu.Lock()
	cur, ok := s.namespaces[nsp.name]
	if !ok || cur != nsp || !nsp.isEmptyForCleanup() {
		s.mu.Unlock()
		return
	}
	delete(s.namespaces, nsp.name)
	parent := nsp.parent
	if parent != nil {
		parent.mu.Lock()
		if parent.children[nsp.name] == nsp {
			delete(parent.children, nsp.name)
		}
		parent.mu.Unlock()
	}
	s.mu.Unlock()

	if a := nsp.getAdapter(); a != nil {
		_ = a.Close()
	}
	s.rc.logger.Debug("socketio: cleaned up empty dynamic namespace", "nsp", nsp.name)
}

func (s *Server) nextOffset() string {
	return s.yeast.Next()
}

// Path returns the configured Socket.IO HTTP endpoint path (e.g. "/socket.io").
func (s *Server) Path() string {
	s.cfgMu.RLock()
	s.mu.RLock()
	eio := s.eio
	s.mu.RUnlock()
	var p string
	if eio != nil {
		p = eio.Path()
	} else {
		p = s.pathVal
	}
	s.cfgMu.RUnlock()
	return p
}

// RecoveryMaxDisconnectionDuration returns the configured Connection State Recovery retention window.
func (s *Server) RecoveryMaxDisconnectionDuration() time.Duration {
	if s.rc.recoveryMaxDur > 0 {
		return s.rc.recoveryMaxDur
	}
	return DefaultRecoveryMaxDisconnectionDuration
}

// RecoveryMaxBufferedPackets returns the configured max recovery packet buffer limit (0 = unlimited).
func (s *Server) RecoveryMaxBufferedPackets() int {
	return s.rc.recoveryMaxBuf
}

// ServeHTTP handles Engine.IO v4 HTTP long-polling and WebSocket upgrade requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	eio := s.eio
	s.mu.RUnlock()
	eio.ServeHTTP(w, r)
}

// ListenAndServe starts a standalone HTTP server serving Socket.IO on addr.
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve starts a standalone HTTP server serving Socket.IO on ln.
func (s *Server) Serve(ln net.Listener) error {
	httpSrv := &http.Server{
		Handler: s,
	}
	s.mu.Lock()
	s.ownedHTTPServer = httpSrv
	s.mu.Unlock()

	err := httpSrv.Serve(ln)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown gracefully closes all Socket.IO clients with ReasonServerShutdown,
// closes namespace adapters, shuts down the owned HTTP server (if any), and shuts down Engine.IO.
func (s *Server) Shutdown(ctx context.Context) error {
	s.rc.logger.Debug("socketio: server shutting down")
	s.closed.Store(true)

	s.mu.Lock()
	nsps := make([]*Namespace, 0, len(s.namespaces))
	for _, nsp := range s.namespaces {
		nsps = append(nsps, nsp)
	}
	clients := make([]*client, 0, len(s.clients))
	for c := range s.clients {
		clients = append(clients, c)
	}
	eio := s.eio
	httpSrv := s.ownedHTTPServer
	s.ownedHTTPServer = nil
	s.mu.Unlock()

	// Disconnect all Socket.IO clients with ReasonServerShutdown (without sending DISCONNECT packets).
	for _, c := range clients {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		c.disconnectAllWithReason(ReasonServerShutdown, false)
	}
	// Always close EVERY namespace adapter regardless of ctx cancellation/deadline
	// (matching official socket.io/lib/index.ts:837-848 and documented Shutdown semantics)
	// so Redis buses, heartbeat loops, and cloned connections never leak.
	var adapterWG sync.WaitGroup
	for _, nsp := range nsps {
		if a := nsp.getAdapter(); a != nil {
			adapterWG.Add(1)
			go func(ad Adapter) {
				defer adapterWG.Done()
				_ = ad.Close()
			}(a)
		}
	}
	adapterWG.Wait()

	// Close Engine.IO sessions BEFORE http.Server.Shutdown so hijacked WS and pending
	// long-polling requests terminate immediately instead of blocking http.Server.Shutdown.
	var eioErr error
	if eio != nil {
		eioErr = eio.Shutdown(ctx)
	}
	var httpErr error
	if httpSrv != nil {
		httpErr = httpSrv.Shutdown(ctx)
	}
	if httpErr != nil {
		return httpErr
	}
	return eioErr
}

// Close immediately closes all active connections and adapters.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.Shutdown(ctx)
}

// Convenience methods delegating to the default "/" Namespace.

func (s *Server) Use(mw MiddlewareFunc)                     { s.sockets.Use(mw) }
func (s *Server) OnConnection(fn func(*Socket))             { s.sockets.OnConnection(fn) }
func (s *Server) OffConnection(fn ...func(*Socket)) *Server { s.sockets.OffConnection(fn...); return s }
func (s *Server) OnServerSideEvent(event string, fn func(ev ServerSideEvent)) *Server {
	s.sockets.OnServerSideEvent(event, fn)
	return s
}
func (s *Server) OnceServerSideEvent(event string, fn func(ev ServerSideEvent)) *Server {
	s.sockets.OnceServerSideEvent(event, fn)
	return s
}
func (s *Server) OffServerSideEvent(event string) *Server {
	s.sockets.OffServerSideEvent(event)
	return s
}
func (s *Server) ServerSideEmit(event string, args ...any) error {
	return s.sockets.ServerSideEmit(event, args...)
}
func (s *Server) ServerSideEmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	return s.sockets.ServerSideEmitWithAck(ctx, event, args...)
}
func (s *Server) Emit(event string, args ...any) error { return s.sockets.Emit(event, args...) }
func (s *Server) EmitWithAck(ctx context.Context, event string, args ...any) ([]AckResult, error) {
	return s.sockets.EmitWithAck(ctx, event, args...)
}
func (s *Server) Send(args ...any) error  { return s.sockets.Send(args...) }
func (s *Server) Write(args ...any) error { return s.sockets.Write(args...) }
func (s *Server) SendWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return s.sockets.SendWithAck(ctx, args...)
}
func (s *Server) WriteWithAck(ctx context.Context, args ...any) ([]AckResult, error) {
	return s.sockets.WriteWithAck(ctx, args...)
}
func (s *Server) To(rooms ...string) *BroadcastOperator         { return s.sockets.To(rooms...) }
func (s *Server) In(rooms ...string) *BroadcastOperator         { return s.sockets.In(rooms...) }
func (s *Server) Except(rooms ...string) *BroadcastOperator     { return s.sockets.Except(rooms...) }
func (s *Server) Local() *BroadcastOperator                     { return s.sockets.Local() }
func (s *Server) Volatile() *BroadcastOperator                  { return s.sockets.Volatile() }
func (s *Server) Compress(compress bool) *BroadcastOperator     { return s.sockets.Compress(compress) }
func (s *Server) Timeout(d time.Duration) *BroadcastOperator    { return s.sockets.Timeout(d) }
func (s *Server) SocketsJoin(rooms ...string) error             { return s.sockets.SocketsJoin(rooms...) }
func (s *Server) SocketsLeave(rooms ...string) error            { return s.sockets.SocketsLeave(rooms...) }
func (s *Server) OnCreateRoom(fn func(room string)) *Server     { s.sockets.OnCreateRoom(fn); return s }
func (s *Server) OnDeleteRoom(fn func(room string)) *Server     { s.sockets.OnDeleteRoom(fn); return s }
func (s *Server) OnJoinRoom(fn func(room, sid string)) *Server  { s.sockets.OnJoinRoom(fn); return s }
func (s *Server) OnLeaveRoom(fn func(room, sid string)) *Server { s.sockets.OnLeaveRoom(fn); return s }
func (s *Server) DisconnectSockets(closeTransport bool) error {
	return s.sockets.DisconnectSockets(closeTransport)
}
func (s *Server) FetchSockets(ctx context.Context) ([]*RemoteSocket, error) {
	return s.sockets.FetchSockets(ctx)
}
