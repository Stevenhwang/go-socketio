package redisadapter

// SlotCountForTest returns the current number of tracked subscription slots in Bus.slots.
func (b *Bus) SlotCountForTest() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.slots)
}
