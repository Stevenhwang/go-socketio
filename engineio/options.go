package engineio

import (
	"compress/gzip"
	"context"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/Stevenhwang/go-socketio/internal/cors"
)

// Default configuration values matching Engine.IO v4 specification and API docs.
const (
	DefaultPath                       = "/engine.io"
	DefaultPingInterval               = 25 * time.Second
	DefaultPingTimeout                = 20 * time.Second
	DefaultUpgradeTimeout             = 10 * time.Second
	DefaultMaxHTTPBufferSize          = int64(1_000_000)
	DefaultMaxBufferedChunks          = 10_000
	DefaultHTTPRequestBodyTimeout     = 30 * time.Second
	DefaultCompressionThreshold       = 1024
	DefaultPerMessageDeflateThreshold = 1024
	DefaultDestroyUpgradeTimeout      = time.Second
)

// TransportName identifies an Engine.IO v4 transport.
type TransportName string

const (
	TransportPolling   TransportName = "polling"
	TransportWebSocket TransportName = "websocket"
)

// Ptr returns a pointer to t.
func (t TransportName) Ptr() *TransportName { return &t }

// PerMessageDeflateConfig configures WebSocket permessage-deflate compression.
type PerMessageDeflateConfig struct {
	// Threshold is the minimum message size in bytes to compress (default 1024).
	Threshold int
	// NoContextTakeover disables sliding window context takeover per message.
	NoContextTakeover bool
}

// HTTPCompressionConfig configures HTTP long-polling response compression.
type HTTPCompressionConfig struct {
	// Threshold is the minimum payload size in bytes to compress (0 compresses all payloads).
	Threshold int
	// Level is the zlib/gzip compression level (0 uses default compression level).
	Level int
}

// CORSConfig configures CORS headers and OPTIONS preflight handling.
type CORSConfig struct {
	AllowOrigins         []string
	AllowMethods         []string
	AllowHeaders         []string
	ExposeHeaders        []string
	AllowCredentials     bool
	MaxAge               time.Duration
	OptionsSuccessStatus int
	AllowOriginFunc      func(origin string) (bool, error)
	AllowAnyOrigin       bool
	AllowPrivateNetwork  bool
}

func (c *CORSConfig) toInternal() *cors.Config {
	if c == nil {
		return nil
	}
	return &cors.Config{
		AllowOrigins:         c.AllowOrigins,
		AllowMethods:         c.AllowMethods,
		AllowHeaders:         c.AllowHeaders,
		ExposeHeaders:        c.ExposeHeaders,
		AllowCredentials:     c.AllowCredentials,
		MaxAge:               c.MaxAge,
		OptionsSuccessStatus: c.OptionsSuccessStatus,
		AllowOriginFunc:      c.AllowOriginFunc,
		AllowAnyOrigin:       c.AllowAnyOrigin,
		AllowPrivateNetwork:  c.AllowPrivateNetwork,
	}
}

// CookieConfig configures the optional sticky-session cookie set during initial handshake.
type CookieConfig struct {
	Name            string
	Path            string
	Domain          string
	MaxAge          int
	Secure          bool
	HTTPOnly        *bool // nil defaults to true
	SameSite        http.SameSite
	DisableSameSite bool // true omits SameSite attribute
	DisablePath     bool // true omits Path attribute
	Expires         time.Time
	Partitioned     bool
	Priority        string // optional cookie Priority attribute ("Low", "Medium", "High")
}

// RequestMiddleware runs before Engine.IO handshake/session processing on both HTTP polling
// and WebSocket upgrade requests. Returning a non-nil error rejects the request with 400 Bad Request
// and MIDDLEWARE_FAILURE context (with CORS headers already applied).
type RequestMiddleware func(r *http.Request) error

// HTTPMiddleware inspects and optionally handles an HTTP request (with access to http.ResponseWriter)
// before Engine.IO handshake/session processing, after CORS headers are applied.
// Returning true indicates the middleware already wrote the HTTP response and halts processing;
// returning false continues handling.
type HTTPMiddleware func(w http.ResponseWriter, r *http.Request) bool

// Config configures an Engine.IO v4 Server. Zero value yields safe spec defaults.
type Config struct {
	Path                     string
	AddTrailingSlash         *bool
	DestroyUpgrade           *bool
	DestroyUpgradeTimeout    time.Duration
	PingInterval             time.Duration // 0 = default 25s; < 0 = disabled
	PingTimeout              time.Duration // 0 = default 20s; < 0 = disabled
	UpgradeTimeout           time.Duration // 0 = default 10s; < 0 = disabled
	MaxHTTPBufferSize        int64         // 0 = default 1_000_000; < 0 = unlimited
	MaxBufferedChunks        int           // 0 = default 10_000; < 0 = unlimited
	HTTPRequestBodyTimeout   time.Duration // 0 = default 30s; < 0 = disabled
	AllowUpgrades            *bool
	Transports               []TransportName
	DisableHTTPCompression   bool
	CompressionThreshold     int                    // 0 = default 1024; < 0 disables; > 0 explicit
	HTTPCompression          *HTTPCompressionConfig // optional explicit compression config (supports Threshold: 0)
	PerMessageDeflate        bool
	PerMessageDeflateOptions *PerMessageDeflateConfig
	CORS                     *CORSConfig
	Cookie                   *CookieConfig
	CheckOrigin              func(r *http.Request) bool
	AllowRequest             func(r *http.Request) error
	AllowRequestWithContext  func(ctx context.Context, r *http.Request) error
	GenerateID               func(r *http.Request) (string, error)
	GenerateIDWithContext    func(ctx context.Context, r *http.Request) (string, error)
	HTTPMiddlewares          []HTTPMiddleware
	Logger                   *slog.Logger
	InitialPacket            string // optional Engine.IO message packet sent immediately after open
	OnConnectionError        func(r *http.Request, err *ProtocolError)
	OnInitialHeaders         func(header http.Header, r *http.Request)
	OnHeaders                func(header http.Header, r *http.Request)
}

type resolvedConfig struct {
	cfg                  Config
	normalizedPath       string // always has trailing slash unless addTrailingSlash is false
	pathNoSlash          string
	addTrailingSlash     bool
	allowUpgrades        bool
	allowPolling         bool
	allowWebSocket       bool
	httpCompEnabled      bool
	httpCompThreshold    int
	httpCompLevel        int
	deflateEnabled       bool
	deflateDisabled      bool
	deflateThreshold     int
	deflateNoCtxTakeover bool
	destroyUpgrade       bool
	destroyUpgradeTO     time.Duration
	maxPayloadUnlimited  bool
	corsCfg              *cors.Config
}

func resolveConfig(in Config) resolvedConfig {
	cfg := in
	if cfg.Path == "" {
		cfg.Path = DefaultPath
	}
	addSlash := true
	if cfg.AddTrailingSlash != nil {
		addSlash = *cfg.AddTrailingSlash
	}

	trimmed := strings.TrimRight(cfg.Path, "/")
	if trimmed == "" {
		trimmed = "/"
	} else if trimmed[0] != '/' {
		trimmed = "/" + trimmed
	}
	var normalized string
	if addSlash {
		if trimmed == "/" {
			normalized = "/"
		} else {
			normalized = trimmed + "/"
		}
	} else {
		normalized = trimmed
	}

	if cfg.PingInterval == 0 {
		cfg.PingInterval = DefaultPingInterval
	} else if cfg.PingInterval < 0 {
		// Match official engine.io setTimeout(..., <0): clamp negative duration to 0 (immediate trigger).
		cfg.PingInterval = 0
	}
	if cfg.PingTimeout == 0 {
		cfg.PingTimeout = DefaultPingTimeout
	} else if cfg.PingTimeout < 0 {
		cfg.PingTimeout = 0
	}
	if cfg.UpgradeTimeout == 0 {
		cfg.UpgradeTimeout = DefaultUpgradeTimeout
	} else if cfg.UpgradeTimeout < 0 {
		cfg.UpgradeTimeout = 0
	}
	maxPayloadUnlimited := false
	if cfg.MaxHTTPBufferSize == 0 {
		cfg.MaxHTTPBufferSize = DefaultMaxHTTPBufferSize
	} else if cfg.MaxHTTPBufferSize < 0 {
		cfg.MaxHTTPBufferSize = 0
		maxPayloadUnlimited = true
	}
	if cfg.MaxBufferedChunks == 0 {
		cfg.MaxBufferedChunks = DefaultMaxBufferedChunks
	} else if cfg.MaxBufferedChunks < 0 {
		cfg.MaxBufferedChunks = 0
	}
	if cfg.HTTPRequestBodyTimeout == 0 {
		cfg.HTTPRequestBodyTimeout = DefaultHTTPRequestBodyTimeout
	} else if cfg.HTTPRequestBodyTimeout < 0 {
		cfg.HTTPRequestBodyTimeout = 0
	}

	destroyUpgrade := true
	if cfg.DestroyUpgrade != nil {
		destroyUpgrade = *cfg.DestroyUpgrade
	}
	destroyUpgradeTO := cfg.DestroyUpgradeTimeout
	if destroyUpgradeTO <= 0 {
		destroyUpgradeTO = DefaultDestroyUpgradeTimeout
	}

	allowUpgrades := true
	if cfg.AllowUpgrades != nil {
		allowUpgrades = *cfg.AllowUpgrades
	}

	transports := cfg.Transports
	if len(transports) == 0 {
		transports = []TransportName{TransportPolling, TransportWebSocket}
		cfg.Transports = transports
	}
	var allowPolling, allowWebSocket bool
	for _, tr := range transports {
		switch tr {
		case TransportPolling:
			allowPolling = true
		case TransportWebSocket:
			allowWebSocket = true
		}
	}

	// HTTP compression resolution
	httpCompEnabled := !cfg.DisableHTTPCompression
	httpCompThreshold := DefaultCompressionThreshold
	httpCompLevel := gzip.DefaultCompression
	if cfg.HTTPCompression != nil {
		httpCompEnabled = !cfg.DisableHTTPCompression
		httpCompThreshold = cfg.HTTPCompression.Threshold
		if httpCompThreshold < 0 {
			httpCompEnabled = false
		}
		if cfg.HTTPCompression.Level > 0 {
			httpCompLevel = cfg.HTTPCompression.Level
		}
	} else if cfg.CompressionThreshold < 0 {
		httpCompEnabled = false
	} else if cfg.CompressionThreshold > 0 {
		httpCompThreshold = cfg.CompressionThreshold
	}

	// WebSocket permessage-deflate resolution
	deflateEnabled := cfg.PerMessageDeflate || cfg.PerMessageDeflateOptions != nil
	deflateDisabled := false
	deflateThreshold := DefaultPerMessageDeflateThreshold
	deflateNoCtxTakeover := false
	if cfg.PerMessageDeflateOptions != nil {
		if cfg.PerMessageDeflateOptions.Threshold > 0 {
			deflateThreshold = cfg.PerMessageDeflateOptions.Threshold
		} else if cfg.PerMessageDeflateOptions.Threshold == 0 {
			// Explicit zero compresses all non-empty frames (coder/websocket treats 0 as default 128/512).
			deflateThreshold = 1
		} else {
			// Negative threshold disables permessage-deflate.
			deflateDisabled = true
		}
		deflateNoCtxTakeover = cfg.PerMessageDeflateOptions.NoContextTakeover
	}

	return resolvedConfig{
		cfg:                  cfg,
		normalizedPath:       normalized,
		pathNoSlash:          trimmed,
		addTrailingSlash:     addSlash,
		allowUpgrades:        allowUpgrades,
		allowPolling:         allowPolling,
		allowWebSocket:       allowWebSocket,
		httpCompEnabled:      httpCompEnabled,
		httpCompThreshold:    httpCompThreshold,
		httpCompLevel:        httpCompLevel,
		deflateEnabled:       deflateEnabled,
		deflateDisabled:      deflateDisabled,
		deflateThreshold:     deflateThreshold,
		deflateNoCtxTakeover: deflateNoCtxTakeover,
		destroyUpgrade:       destroyUpgrade,
		destroyUpgradeTO:     destroyUpgradeTO,
		maxPayloadUnlimited:  maxPayloadUnlimited,
		corsCfg:              cfg.CORS.toInternal(),
	}
}

func (rc resolvedConfig) maxPayloadWireValue() int64 {
	if rc.maxPayloadUnlimited {
		return math.MaxInt32
	}
	return rc.cfg.MaxHTTPBufferSize
}

// PathMatches reports whether reqPath targets this server's configured endpoint.
// When AddTrailingSlash is true (default), reqPath must begin with the trailing-slash path
// (e.g. "/engine.io/"), matching official engine.io/lib/server.ts:268-277,989-992.
func (rc resolvedConfig) PathMatches(reqPath string) bool {
	if rc.addTrailingSlash {
		if rc.normalizedPath == "/" {
			return strings.HasPrefix(reqPath, "/")
		}
		return strings.HasPrefix(reqPath, rc.normalizedPath)
	}
	if rc.pathNoSlash == "/" {
		return strings.HasPrefix(reqPath, "/")
	}
	return reqPath == rc.normalizedPath || strings.HasPrefix(reqPath, rc.normalizedPath+"/")
}
