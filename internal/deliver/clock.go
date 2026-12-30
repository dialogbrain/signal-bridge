package deliver

import (
	"context"
	"time"
)

// clock is the time the pauses are measured by; tests replace it.
type clock struct {
	now   func() time.Time
	after func(time.Duration) <-chan time.Time
}

var realClock = clock{now: time.Now, after: time.After}

// sleep waits for d, and says false when ctx ended first.
func (c clock) sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-c.after(d):
		return true
	case <-ctx.Done():
		return false
	}
}
