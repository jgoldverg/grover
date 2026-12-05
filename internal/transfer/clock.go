package transfer

import (
	"io"
	"sync/atomic"
	"time"
)

// receiveClock splits one receiving goroutine's time into waiting for data,
// writing, and syncing. What is left over is processing.
type receiveClock struct {
	start             time.Time
	elapsed           atomic.Int64 // nanoseconds, once stopped
	wait, write, sync atomic.Int64
}

func (c *receiveClock) stop() { c.elapsed.CompareAndSwap(0, int64(time.Since(c.start))) }

// timed runs fn and adds its duration to a part of the clock.
func timed(part *atomic.Int64, fn func() error) error {
	start := time.Now()
	err := fn()
	part.Add(int64(time.Since(start)))
	return err
}

func (c *receiveClock) read() (wait, process, write, sync time.Duration) {
	total := time.Duration(c.elapsed.Load())
	if total == 0 {
		total = time.Since(c.start)
	}
	wait, write, sync = time.Duration(c.wait.Load()), time.Duration(c.write.Load()), time.Duration(c.sync.Load())
	return wait, max(total-wait-write-sync, 0), write, sync
}

// timedReader adds time spent in Read to a counter.
type timedReader struct {
	r  io.Reader
	on func(time.Duration)
}

func (t timedReader) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := t.r.Read(p)
	t.on(time.Since(start))
	return n, err
}

// timedWriter adds time spent in Write to a counter.
type timedWriter struct {
	w  io.Writer
	on func(time.Duration)
}

func (t timedWriter) Write(p []byte) (int, error) {
	start := time.Now()
	n, err := t.w.Write(p)
	t.on(time.Since(start))
	return n, err
}
