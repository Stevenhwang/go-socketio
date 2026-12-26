package redisadapter

import "time"

// SlotCountForTest returns the current number of tracked subscription slots in Bus.slots.
func (b *Bus) SlotCountForTest() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.slots)
}

// XReadBlockForTest returns the effective XReadBlock configured on Bus.
func (b *Bus) XReadBlockForTest() time.Duration {
	return b.cfg.XReadBlock
}
