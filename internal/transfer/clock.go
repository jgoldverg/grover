package transfer

import (
	"io"
	"sync/atomic"
	"time"
)

// receiveClock splits the receiving goroutines' time into waiting for data,
// writing, and syncing. What is left over is processing. With several
// goroutines (one per UDP stream) the parts are goroutine-seconds.
type receiveClock struct {
	start             time.Time
	elapsed           atomic.Int64 // nanoseconds, once stopped
	wait, write, sync atomic.Int64
	goroutines        atomic.Int64 // sharing the clock; 0 means 1
}

func (c *receiveClock) stop() { c.elapsed.CompareAndSwap(0, int64(time.Since(c.start))) }

// waited adds time spent waiting for data, until the clock stops: lingering
// for retransmissions after the file is done is not part of receiving it.
func (c *receiveClock) waited(d time.Duration) {
	if c.elapsed.Load() == 0 {
		c.wait.Add(int64(d))
	}
}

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
	total *= time.Duration(max(c.goroutines.Load(), 1))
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
