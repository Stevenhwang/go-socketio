package engineio

import (
	"net/http"
	"net/url"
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
	// AllowOriginFunc optionally overrides AllowOrigins with a per-request dynamic check
	// (matching Express cors delegate function). Returning (true, true) allows any origin ("*");
	// returning (true, false) echoes the request Origin header and adds Vary: Origin.
	AllowOriginFunc func(r *http.Request, origin string) (allowed bool, allowAll bool)
	// EnforceOrigin, when true alongside a non-empty Origin header that does not match
	// AllowOrigins (or AllowOriginFunc), rejects the HTTP/WebSocket request immediately with 403 Forbidden
	// (including WebSocket upgrades, protecting against Cross-Site WebSocket Hijacking).
	// Defaults to false to match official Engine.IO CORS behavior (header-only omission).
	EnforceOrigin bool
}

// applyCORSChecked writes CORS response headers for w and r according to cfg (matching Express cors v2.8.5),
// reports whether r is a CORS OPTIONS preflight request, and reports whether EnforceOrigin rejected
// a disallowed Origin header.
func applyCORSChecked(w http.ResponseWriter, r *http.Request, cfg *CORSConfig) (isPreflight bool, originRejected bool) {
	if cfg == nil {
		return false, false
	}

	origin := r.Header.Get("Origin")
	// Express cors v2.8.5: requests without an Origin header are not CORS requests.
	if origin == "" {
		return false, false
	}

	var allowed, allowAll bool
	if cfg.AllowOriginFunc != nil {
		allowed, allowAll = cfg.AllowOriginFunc(r, origin)
	} else {
		allowOrigins := cfg.AllowOrigins
		if len(allowOrigins) == 0 {
			// Non-nil &CORSConfig{} defaults to wildcard origin "*", matching cors({}) / cors(true).
			allowOrigins = []string{"*"}
		}
		allowed, allowAll = matchOrigin(origin, allowOrigins)
	}
	h := w.Header()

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

	if !allowed && cfg.EnforceOrigin {
		return false, true
	}

	if r.Method == http.MethodOptions && (origin != "" || r.Header.Get("Access-Control-Request-Method") != "") {
		// Disallowed Origin omits Allow-Methods / Allow-Headers (Vary: Origin is set above).
		if !allowed {
			return true, false
		}
		methods := cfg.AllowMethods
		if len(methods) == 0 {
			// Express cors v2.8.5 default allowed methods.
			methods = []string{"GET", "HEAD", "PUT", "PATCH", "POST", "DELETE"}
		}
		h.Set("Access-Control-Allow-Methods", strings.Join(methods, ", "))

		if len(cfg.AllowHeaders) > 0 {
			h.Set("Access-Control-Allow-Headers", strings.Join(cfg.AllowHeaders, ", "))
		} else if reqHeaders := r.Header.Get("Access-Control-Request-Headers"); reqHeaders != "" {
			h.Set("Access-Control-Allow-Headers", reqHeaders)
			addVary(h, "Access-Control-Request-Headers")
		}

		if cfg.MaxAge > 0 {
			secs := max(1, int(cfg.MaxAge.Seconds()))
			h.Set("Access-Control-Max-Age", strconv.Itoa(secs))
		}
		return true, false
	}

	return false, false
}

func abortOriginRejected(w http.ResponseWriter, isUpgrade bool, origin string) {
	errCtx := map[string]any{"name": "INVALID_ORIGIN", "origin": origin}
	if isUpgrade {
		abortUpgrade(w, ErrCodeForbidden, errCtx)
		return
	}
	abortRequest(w, ErrCodeForbidden, errCtx)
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
	for _, pat := range allowOrigins {
		if matchWildcardOrigin(origin, pat) {
			return true, false
		}
	}
	return false, false
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	switch strings.ToLower(u.Scheme) {
	case "https", "wss":
		return "443"
	case "http", "ws":
		return "80"
	default:
		return ""
	}
}

// matchWildcardOrigin matches patterns of the form "<scheme>://*.<domain>[:port]" (e.g. "https://*.example.com").
func matchWildcardOrigin(origin, pattern string) bool {
	schemeSep := strings.Index(pattern, "://*.")
	if schemeSep <= 0 {
		return false
	}
	origURL, err := url.Parse(origin)
	if err != nil || origURL.User != nil || origURL.Path != "" || origURL.RawQuery != "" || origURL.Fragment != "" {
		return false
	}
	patURL, err := url.Parse(pattern)
	if err != nil || patURL.User != nil || patURL.Path != "" || patURL.RawQuery != "" || patURL.Fragment != "" {
		return false
	}
	if !strings.EqualFold(origURL.Scheme, patURL.Scheme) || effectivePort(origURL) != effectivePort(patURL) {
		return false
	}
	patHost := strings.ToLower(patURL.Hostname())
	if !strings.HasPrefix(patHost, "*.") || len(patHost) <= 2 {
		return false
	}
	suffix := patHost[1:] // ".example.com"
	origHost := strings.ToLower(origURL.Hostname())
	if strings.HasPrefix(origHost, ".") {
		return false
	}
	return strings.HasSuffix(origHost, suffix) && len(origHost) > len(suffix)
}

func addVary(h http.Header, value string) {
	for _, existing := range h.Values("Vary") {
		for part := range strings.SplitSeq(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(part), value) {
				return
			}
		}
	}
	h.Add("Vary", value)
}
