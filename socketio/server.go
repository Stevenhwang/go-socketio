// Package socketio implements a Socket.IO v5 server in idiomatic Go,
// translated 1:1 from official socket.io-parser, socket.io-adapter, and socket.io v5 sources
// in ./socket.io/packages/.
package socketio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// Direct translation of socket.io/packages/socket.io/lib/index.ts.

const (
	defaultPath                = "/socket.io"
	defaultConnectTimeout      = 45 * time.Second
	defaultRecoveryMaxDuration = 2 * time.Minute
	defaultRecoveryMaxPackets  = 1000
	defaultReadHeaderTimeout   = 10 * time.Second
)

// AdapterFactory creates an Adapter bound to a Namespace (matching official AdapterConstructor, index.ts:73).
type AdapterFactory func(nsp *Namespace) Adapter

// RecoveryConfig translates official opts.connectionStateRecovery (index.ts:112-125).
type RecoveryConfig struct {
	Enabled                  bool
	MaxDisconnectionDuration time.Duration // 0 defaults to 2m; negative (e.g. -1) clamps to 0 (immediate expiry)
	SkipMiddlewares          *bool         // default: true when nil
	// MaxPacketsPerNamespace caps in-memory broadcast packets retained by SessionAwareAdapter
	// for Connection State Recovery replay (0 defaults to 1000; negative disables trimming).
	MaxPacketsPerNamespace int
}

// CORSConfig mirrors engineio.CORSConfig so callers only need to import package socketio.
type CORSConfig = engineio.CORSConfig

// CookieConfig mirrors engineio.CookieConfig so callers only need to import package socketio.
type CookieConfig = engineio.CookieConfig

// PerMessageDeflateConfig mirrors engineio.PerMessageDeflateConfig so callers only need to import package socketio.
type PerMessageDeflateConfig = engineio.PerMessageDeflateConfig

// Config translates official ServerOptions + Engine.IO options (index.ts:81-131).
type Config struct {
	// Engine.IO & Attach options (forwarded to internal engineio.Server).
	Path                     string                     // default: "/socket.io"
	PingTimeout              time.Duration              // default: 20s
	PingInterval             time.Duration              // default: 25s
	UpgradeTimeout           time.Duration              // default: 10s
	MaxHTTPBufferSize        int64                      // default: 1_000_000
	MaxBufferedChunks        int                        // default: 10_000
	HTTPRequestBodyTimeout   time.Duration              // default: 30s
	ReadHeaderTimeout        time.Duration              // used by ListenAndServe / ListenAndServeTLS: 0 defaults to 10s; negative disables
	IdleTimeout              time.Duration              // used by ListenAndServe / ListenAndServeTLS: 0 uses net/http default; negative clamps to 0
	MaxConnections           int                        // maximum concurrent Engine.IO connections (0 = unlimited)
	TrustProxyHeaders        bool                       // when true, trusts X-Forwarded-For / X-Real-IP / X-Forwarded-Proto from any peer
	TrustedProxies           []string                   // IP/CIDR list (plus "loopback" / "private") whose X-Forwarded-* headers are trusted
	RemoteAddrFunc           func(*http.Request) string // optional custom extractor for client IP address
	Transports               []string                   // default: ["polling", "websocket"]
	DisableUpgrades          bool
	DisableHTTPCompression   bool
	HTTPCompressionThreshold int
	HTTPCompressionLevel     *int
	PerMessageDeflate        *PerMessageDeflateConfig
	InitialPacket            *engineio.Message
	IgnorePath               bool // when true, ServeHTTP skips Path matching (ideal with http.StripPrefix)
	DisableTrailingSlash     bool
	DisableDestroyUpgrade    bool
	DestroyUpgradeTimeout    time.Duration
	CORS                     *CORSConfig
	Cookie                   *CookieConfig
	OnOpen                   func(*engineio.Socket)
	AllowRequest             func(*http.Request) (allow bool, errMsg string)
	OnInitialHeaders         func(http.Header, *http.Request)
	OnHeaders                func(http.Header, *http.Request)
	OnConnectionError        func(*engineio.ConnectionError)
	OnFlush                  func(*engineio.Socket, []engineio.Packet)
	OnDrain                  func(*engineio.Socket)
	GenerateID               func(*http.Request) (string, error)

	// Socket.IO Server options.
	ConnectTimeout              time.Duration // default: 45s (<0 clamps to 0)
	MaxNamespacesPerClient      int           // maximum simultaneous namespaces per client connection (0 = unlimited)
	ConnectionStateRecovery     RecoveryConfig
	CleanupEmptyChildNamespaces bool
	Adapter                     AdapterFactory
	Parser                      Parser // default: DefaultParser{}
	DecoderOptions              DecoderOptions
	Logger                      *slog.Logger
}

type parentNspEntry struct {
	matchFn      func(name string, auth map[string]any) bool
	asyncMatchFn func(name string, auth map[string]any, done func(err error, allow bool))
	regexp       *regexp.Regexp
	parent       *ParentNamespace
}

// Server translates official Socket.IO Server (socket.io/packages/socket.io/lib/index.ts:159-1219).
type Server struct {
	cfg                    Config
	pathVal                string
	ignorePath             bool
	readHeaderTimeout      time.Duration
	idleTimeout            time.Duration
	maxNamespacesPerClient int
	connectTO              time.Duration
	skipRecMW              bool
	logger                 *slog.Logger
	parser                 Parser
	decoderOpts            DecoderOptions

	adapterMu   sync.RWMutex
	adapterFac  AdapterFactory
	initErrMu   sync.RWMutex
	initErr     error
	nspCreateMu sync.Mutex

	mu         sync.RWMutex
	boundEio   *engineio.Server
	httpServer *http.Server
	nsps       map[string]*Namespace
	parentNsps []*parentNspEntry
	closed     bool

	// Default "/" namespace (matching official io.sockets).
	sockets *Namespace
}

// NewServer constructs a Socket.IO v5 Server with cfg (matching official new Server(opts)).
// If a custom Adapter fails Init() during construction, use NewServerWithError to observe the error.
func NewServer(cfg Config) *Server {
	s, err := newServer(cfg, true)
	if err != nil {
		s.setInitErr(err)
	}
	return s
}

// NewServerWithError constructs a Socket.IO v5 Server and returns an error if the initial
// namespace adapter fails to initialize.
func NewServerWithError(cfg Config) (*Server, error) {
	return newServer(cfg, true)
}

// New constructs a Socket.IO v5 Server with default configuration.
func New() *Server {
	return NewServer(Config{})
}

func newServer(cfg Config, createRoot bool) (*Server, error) {
	if cfg.Path == "" {
		cfg.Path = defaultPath
	}
	cfg.Path = strings.TrimSuffix(cfg.Path, "/")

	// Official index.ts:324: opts.connectTimeout || 45000 (<0 clamps to 0 immediate close).
	connectTO := cfg.ConnectTimeout
	if connectTO == 0 {
		connectTO = defaultConnectTimeout
	} else if connectTO < 0 {
		connectTO = 0
	}

	skipMW := true
	if cfg.ConnectionStateRecovery.SkipMiddlewares != nil {
		skipMW = *cfg.ConnectionStateRecovery.SkipMiddlewares
	}
	if cfg.ConnectionStateRecovery.Enabled {
		if cfg.ConnectionStateRecovery.MaxDisconnectionDuration == 0 {
			cfg.ConnectionStateRecovery.MaxDisconnectionDuration = defaultRecoveryMaxDuration
		} else if cfg.ConnectionStateRecovery.MaxDisconnectionDuration < 0 {
			cfg.ConnectionStateRecovery.MaxDisconnectionDuration = 0
		}
		if cfg.ConnectionStateRecovery.MaxPacketsPerNamespace == 0 {
			cfg.ConnectionStateRecovery.MaxPacketsPerNamespace = defaultRecoveryMaxPackets
		}
	}

	readHeaderTO := cfg.ReadHeaderTimeout
	if readHeaderTO < 0 {
		readHeaderTO = 0
	} else if readHeaderTO == 0 {
		readHeaderTO = defaultReadHeaderTimeout
	}
	if cfg.IdleTimeout < 0 {
		cfg.IdleTimeout = 0
	}
	if cfg.MaxConnections < 0 {
		cfg.MaxConnections = 0
	}
	if cfg.MaxNamespacesPerClient < 0 {
		cfg.MaxNamespacesPerClient = 0
	}
	if cfg.TrustedProxies != nil {
		cfg.TrustedProxies = append([]string(nil), cfg.TrustedProxies...)
	}

	adapterFac := cfg.Adapter
	if adapterFac == nil {
		if cfg.ConnectionStateRecovery.Enabled {
			maxDur := cfg.ConnectionStateRecovery.MaxDisconnectionDuration
			maxPkts := cfg.ConnectionStateRecovery.MaxPacketsPerNamespace
			adapterFac = func(nsp *Namespace) Adapter {
				ad := NewSessionAwareAdapter(nsp, maxDur)
				ad.SetMaxPacketsPerNamespace(maxPkts)
				return ad
			}
		} else {
			adapterFac = func(nsp *Namespace) Adapter {
				return NewMemoryAdapter(nsp)
			}
		}
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	parser := cfg.Parser
	if parser == nil {
		parser = DefaultParser{}
	}

	s := &Server{
		cfg:                    cfg,
		pathVal:                cfg.Path,
		ignorePath:             cfg.IgnorePath,
		readHeaderTimeout:      readHeaderTO,
		idleTimeout:            cfg.IdleTimeout,
		maxNamespacesPerClient: cfg.MaxNamespacesPerClient,
		connectTO:              connectTO,
		skipRecMW:              skipMW,
		logger:                 logger,
		parser:                 parser,
		decoderOpts:            cfg.DecoderOptions,
		adapterFac:             adapterFac,
		nsps:                   make(map[string]*Namespace),
	}

	if createRoot {
		root := newNamespace(s, "/")
		s.nsps["/"] = root
		s.sockets = root
		if ad := root.getAdapter(); ad != nil {
			// Ensure initial adapter was initialized (newNamespace -> initAdapter already called Init() once).
			if s.InitError() != nil {
				_ = ad.Close()
				return s, fmt.Errorf("socketio: initialize adapter for namespace %q: %w", "/", s.InitError())
			}
		}
	}

	return s, nil
}

// Sockets returns the default "/" Namespace (matching official io.sockets, index.ts:233).
func (s *Server) Sockets() *Namespace { return s.sockets }

// Engine returns the bound Engine.IO v4 server, initializing it on demand so callers can
// configure middlewares or callbacks before starting the HTTP server (matching official io.engine, index.ts:246).
func (s *Server) Engine() *engineio.Server {
	return s.ensureEngine()
}

// HTTPServer returns the http.Server created by ListenAndServe/ListenAndServeTLS, if any.
func (s *Server) HTTPServer() *http.Server {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.httpServer
}

// AdapterFactory returns the active AdapterFactory configured on this server.
func (s *Server) AdapterFactory() AdapterFactory {
	return s.getAdapterFactory()
}

// Parser returns the Parser configured on this server (defaulting to DefaultParser{}).
func (s *Server) Parser() Parser {
	s.mu.RLock()
	p := s.parser
	s.mu.RUnlock()
	if p == nil {
		return DefaultParser{}
	}
	return p
}

// SetParser updates the Socket.IO parser used by this server and its namespaces.
// Passing nil resets the parser to DefaultParser{}.
func (s *Server) SetParser(p Parser) {
	s.mu.Lock()
	if p == nil {
		s.parser = DefaultParser{}
	} else {
		s.parser = p
	}
	s.mu.Unlock()
}

// InitError returns any adapter initialization error recorded during startup or namespace creation.
func (s *Server) InitError() error {
	s.initErrMu.RLock()
	defer s.initErrMu.RUnlock()
	return s.initErr
}

func (s *Server) setInitErr(err error) {
	if err == nil {
		return
	}
	s.initErrMu.Lock()
	if s.initErr == nil {
		s.initErr = err
	}
	s.initErrMu.Unlock()
}

func (s *Server) getAdapterFactory() AdapterFactory {
	s.adapterMu.RLock()
	defer s.adapterMu.RUnlock()
	return s.adapterFac
}

// SetAdapter replaces the AdapterFactory and initializes all existing namespaces with the new adapter.
// If initialization fails on any namespace, the previously active adapters are preserved and an error is returned.
func (s *Server) SetAdapter(f AdapterFactory) error {
	if f == nil {
		return errors.New("socketio: nil adapter factory")
	}

	s.nspCreateMu.Lock()
	defer s.nspCreateMu.Unlock()

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrClosed
	}
	nsps := make([]*Namespace, 0, len(s.nsps))
	for _, n := range s.nsps {
		nsps = append(nsps, n)
	}
	s.mu.RUnlock()

	// Snapshot connected sockets and their current rooms before swapping so they can be re-registered on the new adapter.
	type socketRoomsSnap struct {
		sock  *Socket
		rooms map[Room]struct{}
	}

	// Prepare and initialize all candidate adapters before mutating existing ones.
	type swap struct {
		nsp     *Namespace
		old     Adapter
		new     Adapter
		sockets []socketRoomsSnap
	}
	swaps := make([]swap, 0, len(nsps))
	for _, n := range nsps {
		next := f(n)
		if next != nil {
			if err := next.Init(); err != nil {
				_ = next.Close()
				for _, sw := range swaps {
					if sw.new != nil {
						_ = sw.new.Close()
					}
				}
				return fmt.Errorf("socketio: initialize adapter for namespace %q: %w", n.name, err)
			}
		}
		old := n.getAdapter()
		var sockSnaps []socketRoomsSnap
		for _, sock := range n.allSockets() {
			rooms := make(map[Room]struct{})
			if old != nil {
				for _, r := range old.SocketRooms(sock.id) {
					rooms[r] = struct{}{}
				}
			}
			rooms[sock.id] = struct{}{}
			sockSnaps = append(sockSnaps, socketRoomsSnap{sock: sock, rooms: rooms})
		}
		swaps = append(swaps, swap{nsp: n, old: old, new: next, sockets: sockSnaps})
	}

	s.adapterMu.Lock()
	s.adapterFac = f
	s.adapterMu.Unlock()

	for _, sw := range swaps {
		sw.nsp.setAdapter(sw.new)
		if sw.new != nil {
			for _, snap := range sw.sockets {
				_ = sw.new.AddAll(snap.sock.id, snap.rooms)
			}
		}
		if sw.old != nil {
			_ = sw.old.Close()
		}
	}
	return nil
}

func (s *Server) skipRecoveryMiddlewares() bool {
	return s.skipRecMW
}

// Path returns the Socket.IO HTTP path (e.g. "/socket.io", matching index.ts:424-425).
func (s *Server) Path() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.boundEio != nil {
		return strings.TrimSuffix(s.boundEio.Path(), "/")
	}
	return s.pathVal
}

// SetPath updates the Socket.IO HTTP path (matching index.ts:427).
func (s *Server) SetPath(p string) {
	norm := strings.TrimSuffix(p, "/")
	if norm == "" {
		norm = defaultPath
	}
	s.mu.Lock()
	s.pathVal = norm
	eio := s.boundEio
	s.mu.Unlock()
	if eio != nil {
		eio.SetPath(norm)
	}
}

// ConnectTimeout returns the delay after which an unconnected client is closed (matching index.ts:440).
func (s *Server) ConnectTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connectTO
}

// SetConnectTimeout updates the connect timeout (<=0 closes immediately, matching index.ts:436-443).
func (s *Server) SetConnectTimeout(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.mu.Lock()
	s.connectTO = d
	s.mu.Unlock()
}

func (s *Server) getConnectTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.connectTO
}

func (s *Server) getMaxNamespacesPerClient() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxNamespacesPerClient
}

func (s *Server) isRequestSecure(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	s.mu.RLock()
	eio := s.boundEio
	s.mu.RUnlock()
	if eio != nil {
		return eio.IsRequestSecure(r)
	}
	return false
}

// Bind binds this Socket.IO server to an existing Engine.IO v4 server instance
// (matching official Server.bind, index.ts:735-741). Call once during startup before serving traffic.
func (s *Server) Bind(eio *engineio.Server) *Server {
	if eio == nil {
		return s
	}
	s.mu.Lock()
	if s.boundEio == eio {
		s.mu.Unlock()
		return s
	}
	s.boundEio = eio
	s.pathVal = strings.TrimSuffix(eio.Path(), "/")
	s.mu.Unlock()

	prev := eio.OnConnection
	eio.SetOnConnection(func(conn *engineio.Socket) {
		if prev != nil {
			prev(conn)
		}
		s.onConnection(conn)
	})
	return s
}

func (s *Server) ensureEngine() *engineio.Server {
	s.mu.Lock()
	if s.boundEio != nil {
		eio := s.boundEio
		s.mu.Unlock()
		return eio
	}
	eioCfg := s.engineConfigLocked()
	eio := engineio.NewServer(eioCfg)
	if s.cfg.AllowRequest != nil {
		eio.SetAllowRequest(s.cfg.AllowRequest)
	}
	if s.cfg.OnInitialHeaders != nil {
		eio.SetOnInitialHeaders(s.cfg.OnInitialHeaders)
	}
	if s.cfg.OnHeaders != nil {
		eio.SetOnHeaders(s.cfg.OnHeaders)
	}
	if s.cfg.OnConnectionError != nil {
		eio.SetOnConnectionError(s.cfg.OnConnectionError)
	}
	if s.cfg.OnFlush != nil {
		eio.SetOnFlush(s.cfg.OnFlush)
	}
	if s.cfg.OnDrain != nil {
		eio.SetOnDrain(s.cfg.OnDrain)
	}
	if s.cfg.GenerateID != nil {
		eio.SetGenerateID(s.cfg.GenerateID)
	}
	eio.SetOnConnection(s.onConnection)
	s.boundEio = eio
	s.mu.Unlock()
	return eio
}

func (s *Server) engineConfigLocked() engineio.Config {
	return engineio.Config{
		Path:                     s.pathVal,
		IgnorePath:               s.ignorePath,
		PingTimeout:              s.cfg.PingTimeout,
		PingInterval:             s.cfg.PingInterval,
		UpgradeTimeout:           s.cfg.UpgradeTimeout,
		MaxHTTPBufferSize:        s.cfg.MaxHTTPBufferSize,
		MaxBufferedChunks:        s.cfg.MaxBufferedChunks,
		HTTPRequestBodyTimeout:   s.cfg.HTTPRequestBodyTimeout,
		ReadHeaderTimeout:        s.readHeaderTimeout,
		IdleTimeout:              s.idleTimeout,
		MaxConnections:           s.cfg.MaxConnections,
		TrustProxyHeaders:        s.cfg.TrustProxyHeaders,
		TrustedProxies:           s.cfg.TrustedProxies,
		RemoteAddrFunc:           s.cfg.RemoteAddrFunc,
		Transports:               s.cfg.Transports,
		DisableUpgrades:          s.cfg.DisableUpgrades,
		DisableHTTPCompression:   s.cfg.DisableHTTPCompression,
		HTTPCompressionThreshold: s.cfg.HTTPCompressionThreshold,
		HTTPCompressionLevel:     s.cfg.HTTPCompressionLevel,
		PerMessageDeflate:        s.cfg.PerMessageDeflate,
		InitialPacket:            s.cfg.InitialPacket,
		DisableTrailingSlash:     s.cfg.DisableTrailingSlash,
		DisableDestroyUpgrade:    s.cfg.DisableDestroyUpgrade,
		DestroyUpgradeTimeout:    s.cfg.DestroyUpgradeTimeout,
		CORS:                     s.cfg.CORS,
		Cookie:                   s.cfg.Cookie,
		OnOpen:                   s.cfg.OnOpen,
		Logger:                   s.logger,
	}
}

// ServeHTTP implements http.Handler by delegating to the underlying Engine.IO v4 server.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.InitError() != nil {
		http.Error(w, s.InitError().Error(), http.StatusServiceUnavailable)
		return
	}
	eio := s.ensureEngine()
	eio.ServeHTTP(w, r)
}

// ListenAndServe starts an http.Server bound to addr serving this Socket.IO server.
// ReadHeaderTimeout defaults to 10s unless overridden via Config.ReadHeaderTimeout.
func (s *Server) ListenAndServe(addr string) error {
	if err := s.InitError(); err != nil {
		return err
	}
	_ = s.ensureEngine()
	s.mu.RLock()
	rht := s.readHeaderTimeout
	idle := s.idleTimeout
	s.mu.RUnlock()
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           s,
		ReadHeaderTimeout: rht,
		IdleTimeout:       idle,
	}
	s.mu.Lock()
	s.httpServer = httpSrv
	s.mu.Unlock()

	err := httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ListenAndServeTLS starts an HTTPS http.Server bound to addr serving this Socket.IO server.
// ReadHeaderTimeout defaults to 10s unless overridden via Config.ReadHeaderTimeout.
func (s *Server) ListenAndServeTLS(addr, certFile, keyFile string) error {
	if err := s.InitError(); err != nil {
		return err
	}
	_ = s.ensureEngine()
	s.mu.RLock()
	rht := s.readHeaderTimeout
	idle := s.idleTimeout
	s.mu.RUnlock()
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           s,
		ReadHeaderTimeout: rht,
		IdleTimeout:       idle,
	}
	s.mu.Lock()
	s.httpServer = httpSrv
	s.mu.Unlock()

	err := httpSrv.ListenAndServeTLS(certFile, keyFile)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// onConnection translates official Server.onconnection (index.ts:750-759).
func (s *Server) onConnection(conn *engineio.Socket) {
	_ = newClient(s, conn)
}

// Of returns (creating if necessary) the Namespace identified by name (matching index.ts:779-830).
func (s *Server) Of(name string, fn ...func(*Socket)) *Namespace {
	if name == "" {
		name = "/"
	}
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}

	// Serialize creation under nspCreateMu (without holding s.mu during AdapterFactory/Init/matchFn)
	// so concurrent Of()/checkNamespace()/SetAdapter() calls never create duplicate namespaces or deadlock.
	s.nspCreateMu.Lock()
	s.mu.RLock()
	nsp := s.nsps[name]
	var parentEntries []*parentNspEntry
	if nsp == nil && len(s.parentNsps) > 0 {
		parentEntries = make([]*parentNspEntry, len(s.parentNsps))
		copy(parentEntries, s.parentNsps)
	}
	s.mu.RUnlock()

	var matchedParent *ParentNamespace
	if nsp == nil && len(parentEntries) > 0 {
		for _, pe := range parentEntries {
			if pe.regexp != nil && pe.regexp.MatchString(name) {
				matchedParent = pe.parent
				break
			}
			if pe.matchFn != nil && pe.matchFn(name, nil) {
				matchedParent = pe.parent
				break
			}
		}
	}

	if nsp == nil && matchedParent != nil {
		// Re-check s.nsps[name] in case a concurrent caller created it while matchFn ran.
		s.mu.RLock()
		nsp = s.nsps[name]
		s.mu.RUnlock()
	}

	if nsp != nil {
		s.nspCreateMu.Unlock()
		for _, cb := range fn {
			nsp.OnConnection(cb)
		}
		return nsp
	}
	if matchedParent != nil {
		nsp = matchedParent.CreateChild(name)
		s.nspCreateMu.Unlock()
		for _, cb := range fn {
			nsp.OnConnection(cb)
		}
		return nsp
	}
	s.mu.RLock()
	closedBeforeCreate := s.closed
	s.mu.RUnlock()
	if closedBeforeCreate {
		s.nspCreateMu.Unlock()
		return nil
	}
	nsp = newNamespace(s, name)
	registered, cur := s.tryRegisterNamespace(name, nsp)
	if !registered {
		if ad := nsp.getAdapter(); ad != nil {
			_ = ad.Close()
		}
		s.nspCreateMu.Unlock()
		if cur != nil {
			for _, cb := range fn {
				cur.OnConnection(cb)
			}
			return cur
		}
		return nil
	}
	s.nspCreateMu.Unlock()

	if name != "/" && s.sockets != nil {
		s.sockets.emitNewNamespace(nsp)
	}
	for _, cb := range fn {
		nsp.OnConnection(cb)
	}
	return nsp
}

// OfRegexp registers a dynamic parent namespace matched by re (matching index.ts:769-807).
func (s *Server) OfRegexp(re *regexp.Regexp, fn ...func(*Socket)) *ParentNamespace {
	if re == nil {
		return nil
	}
	parent := newParentNamespace(s)
	matchFn := func(name string, _ map[string]any) bool {
		return re.MatchString(name)
	}
	s.mu.Lock()
	s.parentNsps = append(s.parentNsps, &parentNspEntry{
		matchFn: matchFn,
		regexp:  re,
		parent:  parent,
	})
	s.mu.Unlock()
	for _, cb := range fn {
		parent.OnConnection(cb)
	}
	return parent
}

// OfFunc registers a dynamic parent namespace matched by matchFn (matching index.ts:785-807).
func (s *Server) OfFunc(matchFn func(name string, auth map[string]any) bool, fn ...func(*Socket)) *ParentNamespace {
	if matchFn == nil {
		return nil
	}
	parent := newParentNamespace(s)
	s.mu.Lock()
	s.parentNsps = append(s.parentNsps, &parentNspEntry{
		matchFn: matchFn,
		parent:  parent,
	})
	s.mu.Unlock()
	for _, cb := range fn {
		parent.OnConnection(cb)
	}
	return parent
}

// OfFuncAsync registers a dynamic parent namespace matched by an asynchronous callback function
// (matching official ParentNspNameMatchFn, socket.io/lib/index.ts:67-71, 379-413).
func (s *Server) OfFuncAsync(matchFn func(name string, auth map[string]any, done func(err error, allow bool)), fn ...func(*Socket)) *ParentNamespace {
	if matchFn == nil {
		return nil
	}
	parent := newParentNamespace(s)
	s.mu.Lock()
	s.parentNsps = append(s.parentNsps, &parentNspEntry{
		asyncMatchFn: matchFn,
		parent:       parent,
	})
	s.mu.Unlock()
	for _, cb := range fn {
		parent.OnConnection(cb)
	}
	return parent
}

func (s *Server) hasNamespace(name string) bool {
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	s.mu.RLock()
	_, ok := s.nsps[name]
	s.mu.RUnlock()
	return ok
}

func (s *Server) tryRegisterNamespace(name string, nsp *Namespace) (registered bool, existing *Namespace) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, nil
	}
	if cur := s.nsps[name]; cur != nil {
		return false, cur
	}
	s.nsps[name] = nsp
	return true, nsp
}

func (s *Server) cleanupPreConnectForClient(client *Client) {
	s.mu.RLock()
	nsps := make([]*Namespace, 0, len(s.nsps))
	for _, n := range s.nsps {
		nsps = append(nsps, n)
	}
	s.mu.RUnlock()
	for _, n := range nsps {
		n.cleanupPreConnectForClient(client)
	}
}

func (s *Server) getOrCreateDynamicChild(parent *ParentNamespace, name string) *Namespace {
	s.nspCreateMu.Lock()
	defer s.nspCreateMu.Unlock()

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil
	}
	existing := s.nsps[name]
	s.mu.RUnlock()
	if existing != nil {
		return existing
	}
	return parent.CreateChild(name)
}

// checkNamespace translates official Server._checkNamespace (index.ts:379-413),
// supporting both synchronous (OfFunc/OfRegexp) and asynchronous (OfFuncAsync) matchers.
func (s *Server) checkNamespace(name string, auth map[string]any, fn func(*Namespace)) {
	if !strings.HasPrefix(name, "/") {
		name = "/" + name
	}
	if fn == nil {
		return
	}
	s.mu.RLock()
	if existing := s.nsps[name]; existing != nil {
		s.mu.RUnlock()
		fn(existing)
		return
	}
	entries := make([]*parentNspEntry, len(s.parentNsps))
	copy(entries, s.parentNsps)
	s.mu.RUnlock()

	if len(entries) == 0 {
		fn(nil)
		return
	}

	var run func(idx int)
	run = func(idx int) {
		for idx < len(entries) {
			pe := entries[idx]
			if pe.asyncMatchFn != nil {
				var once sync.Once
				pe.asyncMatchFn(name, auth, func(err error, allow bool) {
					once.Do(func() {
						if err != nil || !allow {
							run(idx + 1)
							return
						}
						fn(s.getOrCreateDynamicChild(pe.parent, name))
					})
				})
				return
			}
			matched := false
			if pe.matchFn != nil {
				matched = pe.matchFn(name, auth)
			}
			if matched {
				fn(s.getOrCreateDynamicChild(pe.parent, name))
				return
			}
			idx++
		}
		fn(nil)
	}
	run(0)
}

// Use registers a connection middleware on the root "/" namespace (matching index.ts:879-887).
func (s *Server) Use(fn NamespaceMiddleware) *Server {
	s.sockets.Use(fn)
	return s
}

// OnConnection registers a connection handler on the root "/" namespace (matching index.ts:1198-1202).
func (s *Server) OnConnection(fn func(*Socket)) *Server {
	s.sockets.OnConnection(fn)
	return s
}

// OffConnection removes connection handlers on the root "/" namespace.
// When no handler is provided, all connection handlers are removed.
// When one or more handlers are provided, only matching handlers are removed.
func (s *Server) OffConnection(fn ...func(*Socket)) *Server {
	s.sockets.OffConnection(fn...)
	return s
}

// ConnectionListenerCount returns the number of registered connection handlers on the root "/" namespace.
func (s *Server) ConnectionListenerCount() int {
	return s.sockets.ConnectionListenerCount()
}

// OnceServerSideEvent registers a one-time listener on the root "/" namespace for an incoming serverSideEmit event.
func (s *Server) OnceServerSideEvent(event string, fn EventHandler) *Server {
	s.sockets.OnceServerSideEvent(event, fn)
	return s
}

// HasServerSideListeners reports whether any serverSideEmit listeners are registered for event on the root "/" namespace.
func (s *Server) HasServerSideListeners(event string) bool {
	return s.sockets.HasServerSideListeners(event)
}

// OnServerSideEvent registers a listener on the root "/" namespace for incoming serverSideEmit events
// (matching official io.on("event", fn), index.ts:1198-1202).
func (s *Server) OnServerSideEvent(event string, fn EventHandler) *Server {
	s.sockets.OnServerSideEvent(event, fn)
	return s
}

// OffServerSideEvent removes serverSideEmit listeners for event on the root "/" namespace.
func (s *Server) OffServerSideEvent(event string) *Server {
	s.sockets.OffServerSideEvent(event)
	return s
}

// OnNewNamespace registers a callback invoked whenever a new namespace is created
// (matching official io.of("/").on("new_namespace"), index.ts:54-61, 825).
func (s *Server) OnNewNamespace(fn func(*Namespace)) *Server {
	s.sockets.OnNewNamespace(fn)
	return s
}

// OffNewNamespace removes all new_namespace callbacks on the root "/" namespace.
func (s *Server) OffNewNamespace() *Server {
	s.sockets.OffNewNamespace()
	return s
}

// Root namespace convenience methods (delegating to s.sockets, matching index.ts:905-1185).

func (s *Server) To(rooms ...Room) *BroadcastOperator        { return s.sockets.To(rooms...) }
func (s *Server) In(rooms ...Room) *BroadcastOperator        { return s.sockets.In(rooms...) }
func (s *Server) Except(rooms ...Room) *BroadcastOperator    { return s.sockets.Except(rooms...) }
func (s *Server) Compress(c bool) *BroadcastOperator         { return s.sockets.Compress(c) }
func (s *Server) Volatile() *BroadcastOperator               { return s.sockets.Volatile() }
func (s *Server) Local() *BroadcastOperator                  { return s.sockets.Local() }
func (s *Server) Timeout(d time.Duration) *BroadcastOperator { return s.sockets.Timeout(d) }
func (s *Server) Emit(event string, args ...any) error       { return s.sockets.Emit(event, args...) }
func (s *Server) EmitWithAck(ctx context.Context, event string, args ...any) ([]any, error) {
	return s.sockets.EmitWithAck(ctx, event, args...)
}
func (s *Server) Send(args ...any) error                     { return s.sockets.Send(args...) }
func (s *Server) Write(args ...any) error                    { return s.sockets.Write(args...) }
func (s *Server) AllSockets() (map[SocketID]struct{}, error) { return s.sockets.AllSockets() }
func (s *Server) FetchSockets() ([]*RemoteSocket, error)     { return s.sockets.FetchSockets() }
func (s *Server) FetchSocketsContext(ctx context.Context) ([]*RemoteSocket, error) {
	return s.sockets.FetchSocketsContext(ctx)
}
func (s *Server) SocketsJoin(rooms ...Room) error  { return s.sockets.SocketsJoin(rooms...) }
func (s *Server) SocketsLeave(rooms ...Room) error { return s.sockets.SocketsLeave(rooms...) }
func (s *Server) DisconnectSockets(closeConn ...bool) error {
	return s.sockets.DisconnectSockets(closeConn...)
}
func (s *Server) ServerSideEmit(event string, args ...any) error {
	return s.sockets.ServerSideEmit(event, args...)
}
func (s *Server) ServerSideEmitWithAck(ctx context.Context, event string, timeout time.Duration, args ...any) ([]any, error) {
	return s.sockets.ServerSideEmitWithAck(ctx, event, timeout, args...)
}

func (s *Server) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// Close closes all connected sockets with ReasonServerShutdown, closes ALL namespace adapters,
// closes Engine.IO, and closes any http.Server started by ListenAndServe (matching index.ts:837-866).
func (s *Server) Close() error {
	return s.Shutdown(context.Background())
}

// Shutdown disconnects all active Socket.IO sockets with ReasonServerShutdown, ALWAYS closes every
// namespace adapter (even if ctx is cancelled or expired), and shuts down Engine.IO and http.Server.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.nspCreateMu.Lock()
	s.mu.Lock()
	s.closed = true
	nsps := make([]*Namespace, 0, len(s.nsps))
	for _, n := range s.nsps {
		nsps = append(nsps, n)
	}
	eio := s.boundEio
	httpSrv := s.httpServer
	s.mu.Unlock()
	s.nspCreateMu.Unlock()

	// Official index.ts:838-846: disconnect all sockets in each namespace, then close EVERY adapter.
	for _, nsp := range nsps {
		for _, sock := range nsp.allSockets() {
			sock.onClose(ReasonServerShutdown, nil)
		}
		nsp.mu.RLock()
		pre := make([]*Socket, 0, len(nsp.preConnectSockets))
		for _, sock := range nsp.preConnectSockets {
			pre = append(pre, sock)
		}
		nsp.mu.RUnlock()
		for _, sock := range pre {
			sock.cleanup()
		}
		if ad := nsp.getAdapter(); ad != nil {
			_ = ad.Close()
		}
	}

	var firstErr error
	if eio != nil {
		if err := eio.Shutdown(ctx); err != nil {
			firstErr = err
		}
	}
	if httpSrv != nil {
		if err := httpSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
