package socketio

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"sync/atomic"
)

// Direct translation of socket.io/packages/socket.io/lib/contrib/base64id.ts.

var socketBase64IDSeq atomic.Int32

// generateID mirrors official base64id.generateId():
// 15 bytes (11 random + 4-byte big-endian sequence) encoded as URL-safe base64 (20 chars).
func generateID() string {
	var buf [15]byte
	seq := socketBase64IDSeq.Add(1)
	binary.BigEndian.PutUint32(buf[11:15], uint32(seq))
	_, _ = rand.Read(buf[:11])

	encoded := base64.StdEncoding.EncodeToString(buf[:])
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
