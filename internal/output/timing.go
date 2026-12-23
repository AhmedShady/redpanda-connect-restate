package output

import (
	"sync"
	"time"
)

// Measure the tail after the final dispatch, including slots left idle as
// workers finish. A new dispatch means the previous tail was not the last.
type batchTiming struct {
	mu                 sync.Mutex
	active             int
	lastStart, changed time.Time
	idle               time.Duration
	capacity           int
}

type batchTimingKey struct{}

func (b *batchTiming) start() {
	b.mu.Lock()
	b.lastStart = time.Now()
	b.changed = b.lastStart
	b.active++
	b.idle = 0
	b.mu.Unlock()
}

func (b *batchTiming) finish() {
	b.mu.Lock()
	now := time.Now()
	b.idle += now.Sub(b.changed) * time.Duration(b.capacity-b.active)
	b.changed = now
	b.active--
	b.mu.Unlock()
}
