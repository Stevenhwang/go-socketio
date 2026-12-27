package engineio

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"sync/atomic"
)

// Direct translation of socket.io/packages/engine.io/lib/contrib/base64id.ts.

var base64IDSeq atomic.Int32

// generateID mirrors official base64id.generateId() (base64id.ts:84-103):
// 15 bytes (11 random bytes + 4-byte big-endian sequence number) encoded as URL-safe base64.
func generateID() string {
	var buf [15]byte
	seq := base64IDSeq.Add(1)
	binary.BigEndian.PutUint32(buf[11:15], uint32(seq))
	_, _ = rand.Read(buf[:11])

	encoded := base64.StdEncoding.EncodeToString(buf[:])
	// Replace '+' and '/' with '-' and '_' (URL-safe, matching base64id.ts:102).
	out := make([]byte, len(encoded))
	for i := 0; i < len(encoded); i++ {
		switch encoded[i] {
		case '+':
			out[i] = '-'
		case '/':
			out[i] = '_'
		default:
			out[i] = encoded[i]
		}
	}
	return string(out)
}
