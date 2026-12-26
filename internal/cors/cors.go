package cors

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Config configures Cross-Origin Resource Sharing behavior.
type Config struct {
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

// Apply sets CORS headers on w when cfg is enabled and reports whether r is an
// handled CORS OPTIONS preflight request (caller should respond 204 No Content or OptionsSuccessStatus).
func Apply(w http.ResponseWriter, r *http.Request, cfg *Config) (isPreflight bool) {
	if cfg == nil || (!cfg.AllowAnyOrigin && cfg.AllowOriginFunc == nil && len(cfg.AllowOrigins) == 0) {
		return false
	}

	origin := r.Header.Get("Origin")
	allowed, allowAll := matchOrigin(origin, cfg)

	h := w.Header()
	if origin != "" {
		switch {
		case allowed && cfg.AllowCredentials:
			h.Set("Access-Control-Allow-Origin", origin)
			addVary(h, "Origin")
		case allowed && (cfg.AllowAnyOrigin || cfg.AllowOriginFunc != nil):
			h.Set("Access-Control-Allow-Origin", origin)
			addVary(h, "Origin")
		case allowed && allowAll:
			h.Set("Access-Control-Allow-Origin", "*")
		case allowed:
			h.Set("Access-Control-Allow-Origin", origin)
			addVary(h, "Origin")
		default:
			// Per Fetch/CORS & Express cors middleware, always emit Vary: Origin when
			// Origin is present and not unconditionally "*" (including disallowed origins).
			if !allowAll || cfg.AllowCredentials || cfg.AllowAnyOrigin || cfg.AllowOriginFunc != nil {
				addVary(h, "Origin")
			}
		}
		if allowed {
			if cfg.AllowCredentials {
				h.Set("Access-Control-Allow-Credentials", "true")
			}
			if len(cfg.ExposeHeaders) > 0 {
				h.Set("Access-Control-Expose-Headers", strings.Join(cfg.ExposeHeaders, ", "))
			}
		}
	}

	if r.Method == http.MethodOptions && (origin != "" || r.Header.Get("Access-Control-Request-Method") != "") {
		// When Origin was supplied and rejected, do not emit Allow-Methods / Allow-Headers
		// on the preflight response (Vary: Origin was already recorded above).
		if origin != "" && !allowed {
			return true
		}
		methods := cfg.AllowMethods
		if len(methods) == 0 {
			methods = []string{http.MethodGet, http.MethodPost, http.MethodOptions}
		}
		h.Set("Access-Control-Allow-Methods", strings.Join(methods, ", "))

		if len(cfg.AllowHeaders) > 0 {
			h.Set("Access-Control-Allow-Headers", strings.Join(cfg.AllowHeaders, ", "))
		} else {
			if reqHeaders := r.Header.Get("Access-Control-Request-Headers"); reqHeaders != "" {
				h.Set("Access-Control-Allow-Headers", reqHeaders)
			} else {
				h.Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			}
			addVary(h, "Access-Control-Request-Headers")
		}

		if allowed && cfg.AllowPrivateNetwork && strings.EqualFold(r.Header.Get("Access-Control-Request-Private-Network"), "true") {
			h.Set("Access-Control-Allow-Private-Network", "true")
			addVary(h, "Access-Control-Request-Private-Network")
		}

		if cfg.MaxAge > 0 {
			secs := int(cfg.MaxAge.Seconds())
			if secs < 1 {
				secs = 1
			}
			h.Set("Access-Control-Max-Age", strconv.Itoa(secs))
		}
		return true
	}

	return false
}

func hasInvalidOriginChars(origin string) bool {
	for _, r := range origin {
		if (r < 0x20 && r != 0x09) || r >= 0x7f {
			return true
		}
	}
	return false
}

func matchOrigin(origin string, cfg *Config) (matched bool, allowAll bool) {
	if origin == "" {
		return false, slices.Contains(cfg.AllowOrigins, "*")
	}
	if hasInvalidOriginChars(origin) {
		return false, false
	}
	if cfg.AllowAnyOrigin {
		return true, false
	}
	if cfg.AllowOriginFunc != nil {
		ok, err := cfg.AllowOriginFunc(origin)
		if err == nil && ok {
			return true, false
		}
	}
	if slices.Contains(cfg.AllowOrigins, "*") {
		return true, true
	}
	if slices.Contains(cfg.AllowOrigins, origin) {
		return true, false
	}
	return false, false
}

// IsOriginAllowed reports whether origin is permitted by cfg.
// Syntactically invalid Origin header values are always rejected.
// If cfg has no origin rules configured, any valid origin is allowed.
func IsOriginAllowed(origin string, cfg *Config) bool {
	if origin == "" {
		return true
	}
	if hasInvalidOriginChars(origin) {
		return false
	}
	if cfg == nil || (!cfg.AllowAnyOrigin && cfg.AllowOriginFunc == nil && len(cfg.AllowOrigins) == 0) {
		return true
	}
	allowed, _ := matchOrigin(origin, cfg)
	return allowed
}

func addVary(h http.Header, value string) {
	for _, existing := range h.Values("Vary") {
		for _, part := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(part), value) {
				return
			}
		}
	}
	h.Add("Vary", value)
}
