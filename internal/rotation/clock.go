package rotation

import (
	"sync"
	"time"
)

// Clock is the sole source of logical time for state decisions.
type Clock interface {
	Slot() int64
	Now() time.Time
}

// SystemClock expresses logical slots as Unix seconds.
type SystemClock struct{}

func (SystemClock) Slot() int64    { return time.Now().UTC().Unix() }
func (SystemClock) Now() time.Time { return time.Now().UTC() }

// ManualClock supports deterministic deadline, retry and activation tests.
type ManualClock struct {
	mu   sync.RWMutex
	slot int64
	base time.Time
}

func NewManualClock(slot int64) *ManualClock {
	return &ManualClock{slot: slot, base: time.Unix(slot, 0).UTC()}
}

func (c *ManualClock) Slot() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.slot
}

func (c *ManualClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.base.Add(time.Duration(c.slot-c.base.Unix()) * time.Second)
}

// Advance moves forward monotonically and returns false for a backward request.
func (c *ManualClock) Advance(slot int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot < c.slot {
		return false
	}
	c.slot = slot
	return true
}
