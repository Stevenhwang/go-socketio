package socketio

import (
	"sync"
	"time"
)

const yeastAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"

// Yeast generates compact, lexicographically increasing URL-safe offset IDs
// compatible with official Socket.IO's `yeast` module.
type Yeast struct {
	mu   sync.Mutex
	prev int64
	seed int64
}

// Next returns a unique, monotonically increasing offset string.
func (y *Yeast) Next() string {
	y.mu.Lock()
	defer y.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	if nowMs < 0 {
		nowMs = 0
	}
	if y.prev != 0 && nowMs <= y.prev {
		s := y.seed
		y.seed++
		return encodeYeast(y.prev) + "." + encodeYeast(s)
	}
	y.prev = nowMs
	y.seed = 0
	return encodeYeast(nowMs)
}

func encodeYeast(num int64) string {
	if num == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for num > 0 {
		i--
		buf[i] = yeastAlphabet[num%64]
		num /= 64
	}
	return string(buf[i:])
}
