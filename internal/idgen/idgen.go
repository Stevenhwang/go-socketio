package idgen

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"sync/atomic"
)

var seq atomic.Uint32

// NewID generates a 20-character URL-safe cryptographically random session ID
// using the same 15-byte layout as Engine.IO / Socket.IO (11 random bytes +
// 4-byte big-endian monotonic sequence number, raw URL-safe base64).
func NewID() string {
	var b [15]byte
	_, _ = rand.Read(b[:11])
	binary.BigEndian.PutUint32(b[11:15], seq.Add(1))
	return base64.RawURLEncoding.EncodeToString(b[:])
}
