package udpdataplane

import (
	"context"
	"runtime"
	"time"
)

const (
	// maxPaceCredit is how far behind schedule the pacer may fall before it
	// forgets the difference, so a pause is not followed by a burst.
	maxPaceCredit = time.Millisecond
	// spinBelow is where the pacer stops sleeping and spins: timers wake up
	// too late for sub-millisecond gaps.
	spinBelow = 200 * time.Microsecond
)

// pacer spaces sends so they leave at a given rate.
type pacer struct {
	next time.Time // when the next send may start
}

// wait blocks until bytes may be sent at rate (bytes per second), then books
// their time. A rate of 0 never waits.
func (p *pacer) wait(ctx context.Context, bytes int, rate float64) error {
	if rate <= 0 || bytes <= 0 {
		p.next = time.Time{}
		return nil
	}
	now := time.Now()
	if p.next.Before(now.Add(-maxPaceCredit)) {
		p.next = now.Add(-maxPaceCredit)
	}
	if d := p.next.Sub(now); d > spinBelow {
		t := time.NewTimer(d - spinBelow)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
	for time.Now().Before(p.next) {
		runtime.Gosched()
	}
	p.next = p.next.Add(time.Duration(float64(bytes) / rate * float64(time.Second)))
	return nil
}
