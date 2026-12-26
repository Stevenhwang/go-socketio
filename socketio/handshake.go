package socketio

import (
	"encoding/json"
	"net/http"
	"net/url"
	"time"
)

// Handshake captures immutable connection metadata from the originating HTTP/WS
// handshake and the Socket.IO v5 CONNECT packet.
type Handshake struct {
	Headers    http.Header
	Query      url.Values
	Auth       json.RawMessage
	RemoteAddr string
	Secure     bool
	XDomain    bool
	Time       time.Time
	URL        string
	Issued     int64
	Request    *http.Request `json:"-"`
}

// DecodeAuth unmarshals the JSON auth payload from the CONNECT packet into dst.
func (h Handshake) DecodeAuth(dst any) error {
	raw := h.Auth
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	return json.Unmarshal(raw, dst)
}
