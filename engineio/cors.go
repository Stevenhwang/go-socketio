package engineio

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Direct translation of Express cors v2.8.5 behavior as used by
// socket.io/packages/engine.io/lib/server.ts:150, 245-247.

// CORSConfig configures Cross-Origin Resource Sharing headers.
type CORSConfig struct {
	AllowOrigins     []string
	AllowMethods     []string
	AllowHeaders     []string
	ExposeHeaders    []string
	AllowCredentials bool
	MaxAge           time.Duration
}

// applyCORS writes CORS response headers for w and r according to cfg (matching Express cors).
// It returns true when r is a CORS OPTIONS preflight request that has been handled
// and should terminate with http.StatusNoContent (204).
func applyCORS(w http.ResponseWriter, r *http.Request, cfg *CORSConfig) (isPreflight bool) {
	if cfg == nil || len(cfg.AllowOrigins) == 0 {
		return false
	}

	origin := r.Header.Get("Origin")
	allowed, allowAll := matchOrigin(origin, cfg.AllowOrigins)
	h := w.Header()

	if origin != "" {
		switch {
		case allowed && cfg.AllowCredentials:
			h.Set("Access-Control-Allow-Origin", origin)
			addVary(h, "Origin")
		case allowed && allowAll:
			h.Set("Access-Control-Allow-Origin", "*")
		case allowed:
			h.Set("Access-Control-Allow-Origin", origin)
			addVary(h, "Origin")
		default:
			if !allowAll || cfg.AllowCredentials {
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
		// Disallowed Origin omits Allow-Methods / Allow-Headers (Vary: Origin is set above).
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
		if (r < 0x20 && r != 0x09) || r == 0x7f {
			return true
		}
	}
	return false
}

func matchOrigin(origin string, allowOrigins []string) (matched bool, allowAll bool) {
	if origin == "" {
		return false, slices.Contains(allowOrigins, "*")
	}
	if hasInvalidOriginChars(origin) {
		return false, false
	}
	if slices.Contains(allowOrigins, "*") {
		return true, true
	}
	if slices.Contains(allowOrigins, origin) {
		return true, false
	}
	return false, false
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
