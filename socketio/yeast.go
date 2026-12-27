package socketio

import (
	"strings"
	"sync"
	"time"
)

// Direct translation of socket.io/packages/socket.io-adapter/lib/contrib/yeast.ts.

const yeastAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"

var (
	yeastMu   sync.Mutex
	yeastSeed uint64
	yeastPrev string
)

var yeastDecodeMap = func() [256]int {
	var m [256]int
	for i := 0; i < len(yeastAlphabet); i++ {
		m[yeastAlphabet[i]] = i
	}
	return m
}()

// yeastEncode translates yeast.ts:21-30.
func yeastEncode(num uint64) string {
	var buf [16]byte
	i := len(buf)
	for {
		i--
		buf[i] = yeastAlphabet[num%64]
		num /= 64
		if num == 0 {
			break
		}
	}
	return string(buf[i:])
}

// yeastDecode translates yeast.ts:39-47.
func yeastDecode(str string) uint64 {
	var decoded uint64
	for i := 0; i < len(str); i++ {
		decoded = decoded*64 + uint64(yeastDecodeMap[str[i]])
	}
	return decoded
}

// yeastID translates yeast.ts:55-60.
func yeastID() string {
	now := yeastEncode(uint64(time.Now().UnixMilli()))
	yeastMu.Lock()
	defer yeastMu.Unlock()
	if now != yeastPrev {
		yeastSeed = 0
		yeastPrev = now
		return now
	}
	seed := yeastSeed
	yeastSeed++
	var b strings.Builder
	b.WriteString(now)
	b.WriteByte('.')
	b.WriteString(yeastEncode(seed))
	return b.String()
}
