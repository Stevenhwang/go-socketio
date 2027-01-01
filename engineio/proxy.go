package engineio

import (
	"net"
	"net/http"
	"slices"
	"strings"
)

// proxyTrustConfig encapsulates trusted reverse-proxy settings for extracting real client IP
// and TLS status from forwarded headers (X-Forwarded-For, X-Real-IP, X-Forwarded-Proto).
type proxyTrustConfig struct {
	trustAll       bool
	nets           []*net.IPNet
	remoteAddrFunc func(*http.Request) string
}

func newProxyTrustConfig(trustAll bool, trustedProxies []string, remoteAddrFunc func(*http.Request) string) proxyTrustConfig {
	cfg := proxyTrustConfig{
		trustAll:       trustAll,
		remoteAddrFunc: remoteAddrFunc,
	}
	for _, raw := range trustedProxies {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		switch strings.ToLower(entry) {
		case "loopback":
			cfg.nets = append(cfg.nets,
				&net.IPNet{IP: net.IPv4(127, 0, 0, 0), Mask: net.CIDRMask(8, 32)},
				&net.IPNet{IP: net.IPv6loopback, Mask: net.CIDRMask(128, 128)},
			)
		case "private", "private_ranges":
			cfg.nets = append(cfg.nets,
				&net.IPNet{IP: net.IPv4(127, 0, 0, 0), Mask: net.CIDRMask(8, 32)},
				&net.IPNet{IP: net.IPv4(10, 0, 0, 0), Mask: net.CIDRMask(8, 32)},
				&net.IPNet{IP: net.IPv4(172, 16, 0, 0), Mask: net.CIDRMask(12, 32)},
				&net.IPNet{IP: net.IPv4(192, 168, 0, 0), Mask: net.CIDRMask(16, 32)},
				&net.IPNet{IP: net.IPv4(169, 254, 0, 0), Mask: net.CIDRMask(16, 32)},
				&net.IPNet{IP: net.IPv6loopback, Mask: net.CIDRMask(128, 128)},
				&net.IPNet{IP: net.ParseIP("fc00::"), Mask: net.CIDRMask(7, 128)},
				&net.IPNet{IP: net.ParseIP("fe80::"), Mask: net.CIDRMask(10, 128)},
			)
		default:
			if _, ipNet, err := net.ParseCIDR(entry); err == nil && ipNet != nil {
				cfg.nets = append(cfg.nets, ipNet)
				continue
			}
			if ip := net.ParseIP(entry); ip != nil {
				if v4 := ip.To4(); v4 != nil {
					cfg.nets = append(cfg.nets, &net.IPNet{IP: v4, Mask: net.CIDRMask(32, 32)})
				} else {
					cfg.nets = append(cfg.nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)})
				}
			}
		}
	}
	return cfg
}

func stripHostPort(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return strings.Trim(host, "[]")
	}
	return strings.Trim(addr, "[]")
}

func parseHostIP(addr string) net.IP {
	host := stripHostPort(addr)
	if host == "" {
		return nil
	}
	return net.ParseIP(host)
}

func (p *proxyTrustConfig) isTrustedProxyIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	for _, n := range p.nets {
		if n != nil && n.Contains(ip) {
			return true
		}
	}
	return false
}

func (p *proxyTrustConfig) shouldTrustHeaders(peerIP net.IP) bool {
	if p.trustAll {
		return true
	}
	return len(p.nets) > 0 && p.isTrustedProxyIP(peerIP)
}

// extractRemoteAddr resolves the effective client IP address for r.
func (p *proxyTrustConfig) extractRemoteAddr(r *http.Request) string {
	if r == nil {
		return ""
	}
	if p.remoteAddrFunc != nil {
		if custom := stripHostPort(p.remoteAddrFunc(r)); custom != "" {
			return custom
		}
	}

	directIPStr := stripHostPort(r.RemoteAddr)
	directIP := parseHostIP(directIPStr)
	if !p.shouldTrustHeaders(directIP) {
		return directIPStr
	}

	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		var parsedIPs []net.IP
		var rawStrs []string
		for _, part := range parts {
			tok := stripHostPort(part)
			if tok == "" {
				continue
			}
			if ip := net.ParseIP(tok); ip != nil {
				parsedIPs = append(parsedIPs, ip)
				rawStrs = append(rawStrs, tok)
			}
		}
		if len(parsedIPs) > 0 {
			if p.trustAll || len(p.nets) == 0 {
				return rawStrs[0]
			}
			// Walk right-to-left skipping trusted proxies; return the first untrusted client IP.
			for i, ip := range slices.Backward(parsedIPs) {
				if !p.isTrustedProxyIP(ip) {
					return rawStrs[i]
				}
			}
			return rawStrs[0]
		}
	}

	if xri := stripHostPort(r.Header.Get("X-Real-IP")); xri != "" && net.ParseIP(xri) != nil {
		return xri
	}

	return directIPStr
}

// isRequestSecure reports whether the client connected over HTTPS/WSS, honoring trusted reverse proxy headers.
func (p *proxyTrustConfig) isRequestSecure(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	peerIP := parseHostIP(r.RemoteAddr)
	if !p.shouldTrustHeaders(peerIP) {
		return false
	}
	if xfp := r.Header.Get("X-Forwarded-Proto"); xfp != "" {
		first, _, _ := strings.Cut(xfp, ",")
		if strings.EqualFold(strings.TrimSpace(first), "https") {
			return true
		}
	}
	if xfssl := strings.TrimSpace(r.Header.Get("X-Forwarded-Ssl")); strings.EqualFold(xfssl, "on") {
		return true
	}
	return false
}
