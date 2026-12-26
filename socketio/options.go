package socketio

import (
	"log/slog"
	"time"

	"github.com/Stevenhwang/go-socketio/engineio"
)

// Default configuration values for Socket.IO v5 server.
const (
	DefaultPath                             = "/socket.io"
	DefaultConnectTimeout                   = 45 * time.Second
	DefaultRecoveryMaxDisconnectionDuration = 2 * time.Minute
	DefaultRecoveryMaxBufferedPackets       = 10_000
)

// ConnectionStateRecoveryConfig configures Socket.IO v4.6+ / v5 connection state recovery.
type ConnectionStateRecoveryConfig struct {
	Enabled                  bool
	MaxDisconnectionDuration time.Duration // default 2 minutes
	MaxBufferedPackets       int           // default 10_000; < 0 = unlimited
	SkipMiddlewares          *bool         // nil defaults to true
}

// AdapterFactory constructs an Adapter for a Namespace.
type AdapterFactory func(nsp *Namespace) Adapter

// MiddlewareFunc runs during a namespace CONNECT handshake before granting access.
// Returning a non-nil error rejects the connection with a Socket.IO CONNECT_ERROR packet.
// Return *ConnectError to include structured error data in the client error payload.
type MiddlewareFunc func(s *Socket) error

// Config configures a Socket.IO v5 Server. Zero value yields safe protocol defaults.
type Config struct {
	Path                        string
	ConnectTimeout              time.Duration
	MaxHTTPBufferSize           int64
	CORS                        *engineio.CORSConfig
	HTTPMiddlewares             []engineio.HTTPMiddleware
	Engine                      engineio.Config
	AdapterFactory              AdapterFactory
	MaxAttachments              int
	MaxPayloadElements          int
	MaxBinaryDepth              int
	CleanupEmptyChildNamespaces bool
	ConnectionStateRecovery     *ConnectionStateRecoveryConfig
	Logger                      *slog.Logger
}

type resolvedConfig struct {
	cfg             Config
	parserCfg       ParserConfig
	logger          *slog.Logger
	adapterFac      AdapterFactory
	recoveryEnabled bool
	recoveryMaxDur  time.Duration
	recoveryMaxBuf  int
	recoverySkipMW  bool
}

func resolveConfig(in Config) resolvedConfig {
	cfg := in
	if cfg.Path == "" {
		cfg.Path = DefaultPath
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = DefaultConnectTimeout
	} else if cfg.ConnectTimeout < 0 {
		// Match official setTimeout(..., <0): clamp negative duration to 0 (immediate timeout).
		cfg.ConnectTimeout = 0
	}
	if cfg.MaxAttachments <= 0 {
		cfg.MaxAttachments = DefaultMaxAttachments
	}
	if cfg.MaxPayloadElements <= 0 {
		cfg.MaxPayloadElements = DefaultMaxPayloadElements
	}
	if cfg.MaxBinaryDepth <= 0 {
		cfg.MaxBinaryDepth = DefaultMaxBinaryDepth
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	trimmed := cfg.Path
	if len(trimmed) > 0 && trimmed[0] != '/' {
		trimmed = "/" + trimmed
	}
	for len(trimmed) > 1 && trimmed[len(trimmed)-1] == '/' {
		trimmed = trimmed[:len(trimmed)-1]
	}
	cfg.Path = trimmed

	engineCfg := cfg.Engine
	if engineCfg.Path == "" {
		engineCfg.Path = cfg.Path
	}
	if cfg.MaxHTTPBufferSize != 0 && engineCfg.MaxHTTPBufferSize == 0 {
		engineCfg.MaxHTTPBufferSize = cfg.MaxHTTPBufferSize
	}
	if engineCfg.CORS == nil && cfg.CORS != nil {
		engineCfg.CORS = cfg.CORS
	}
	if cfg.CORS == nil && engineCfg.CORS != nil {
		cfg.CORS = engineCfg.CORS
	}
	if len(cfg.HTTPMiddlewares) > 0 {
		engineCfg.HTTPMiddlewares = append(append([]engineio.HTTPMiddleware(nil), cfg.HTTPMiddlewares...), engineCfg.HTTPMiddlewares...)
	}
	if engineCfg.Logger == nil {
		engineCfg.Logger = logger
	}
	cfg.Engine = engineCfg

	adapterFac := cfg.AdapterFactory
	if adapterFac == nil {
		adapterFac = func(nsp *Namespace) Adapter {
			return NewMemoryAdapter(nsp)
		}
	}

	var recoveryEnabled, recoverySkipMW bool
	recoveryMaxDur := DefaultRecoveryMaxDisconnectionDuration
	recoveryMaxBuf := DefaultRecoveryMaxBufferedPackets
	if cfg.ConnectionStateRecovery != nil && cfg.ConnectionStateRecovery.Enabled {
		recoveryEnabled = true
		recoverySkipMW = true
		if cfg.ConnectionStateRecovery.MaxDisconnectionDuration > 0 {
			recoveryMaxDur = cfg.ConnectionStateRecovery.MaxDisconnectionDuration
		}
		if cfg.ConnectionStateRecovery.MaxBufferedPackets > 0 {
			recoveryMaxBuf = cfg.ConnectionStateRecovery.MaxBufferedPackets
		} else if cfg.ConnectionStateRecovery.MaxBufferedPackets < 0 {
			recoveryMaxBuf = 0 // unlimited
		}
		if cfg.ConnectionStateRecovery.SkipMiddlewares != nil {
			recoverySkipMW = *cfg.ConnectionStateRecovery.SkipMiddlewares
		}
	}

	return resolvedConfig{
		cfg: cfg,
		parserCfg: ParserConfig{
			MaxAttachments:     cfg.MaxAttachments,
			MaxPayloadElements: cfg.MaxPayloadElements,
			MaxBinaryDepth:     cfg.MaxBinaryDepth,
		},
		logger:          logger,
		adapterFac:      adapterFac,
		recoveryEnabled: recoveryEnabled,
		recoveryMaxDur:  recoveryMaxDur,
		recoveryMaxBuf:  recoveryMaxBuf,
		recoverySkipMW:  recoverySkipMW,
	}
}
