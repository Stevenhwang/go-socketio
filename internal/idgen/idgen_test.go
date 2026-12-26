package idgen

import (
	"encoding/base64"
	"sync"
	"testing"
)

func TestNewIDFormatAndUniqueness(t *testing.T) {
	const goroutines = 16
	const perG = 200

	ids := make(chan string, goroutines*perG)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				ids <- NewID()
			}
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]struct{}, goroutines*perG)
	for id := range ids {
		if len(id) != 20 {
			t.Fatalf("expected 20-char id, got %q (len=%d)", id, len(id))
		}
		raw, err := base64.RawURLEncoding.DecodeString(id)
		if err != nil {
			t.Fatalf("id %q is not valid raw URL-safe base64: %v", id, err)
		}
		if len(raw) != 15 {
			t.Fatalf("expected 15 decoded bytes, got %d", len(raw))
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate id generated: %q", id)
		}
		seen[id] = struct{}{}
	}
}
