package udpdataplane

import (
	"strings"
	"time"
)

// window decides how much may be in flight.
type window interface {
	full(packets int, bytes int64) bool
	bytes() int64 // current limit
	ackTimeout() time.Duration
	// onAck is called for every newly acknowledged packet; rtt is zero
	// unless the packet gives a valid sample.
	onAck(bytes int, rtt time.Duration)
}

func newWindow(cfg SendConfig, payloadSize int) window {
	if strings.EqualFold(strings.TrimSpace(cfg.FlowControl), "bbr") {
		return &bbrWindow{}
	}
	return fixedWindow{packets: cfg.WindowPackets, size: int64(cfg.WindowPackets) * int64(payloadSize)}
}

// fixedWindow never changes.
type fixedWindow struct {
	packets int
	size    int64
}

func (w fixedWindow) full(packets int, bytes int64) bool {
	return packets >= w.packets || bytes >= w.size
}
func (w fixedWindow) bytes() int64            { return w.size }
func (fixedWindow) ackTimeout() time.Duration { return 200 * time.Millisecond }
func (fixedWindow) onAck(int, time.Duration)  {}

// bbrWindow grows to the estimated bandwidth × minimum RTT and shrinks as the
// RTT rises above its minimum. It has no startup phase, pacing, or upper bound.
type bbrWindow struct {
	minRTT, srtt time.Duration
	bandwidth    float64 // bytes per second
	lastAck      time.Time
}

const bbrMinWindow = 10 << 20

func (w *bbrWindow) full(_ int, bytes int64) bool { return bytes >= w.bytes() }

func (w *bbrWindow) bytes() int64 {
	size := float64(bbrMinWindow)
	if w.bandwidth > 0 && w.minRTT > 0 {
		size = max(size, w.bandwidth*w.minRTT.Seconds())
	}
	if w.srtt > 0 && w.minRTT > 0 {
		size *= min(max(float64(w.minRTT)/float64(w.srtt), 0.5), 1.5)
	}
	return int64(max(size, bbrMinWindow))
}

func (w *bbrWindow) ackTimeout() time.Duration {
	if w.srtt == 0 {
		return 200 * time.Millisecond
	}
	return min(max(5*w.srtt, 20*time.Millisecond), 2*time.Second)
}

func (w *bbrWindow) onAck(bytes int, rtt time.Duration) {
	now := time.Now()
	if rtt > 0 {
		if w.minRTT == 0 || rtt < w.minRTT {
			w.minRTT = rtt
		}
		if w.srtt == 0 {
			w.srtt = rtt
		} else {
			w.srtt += (rtt - w.srtt) / 8
		}
	}
	if !w.lastAck.IsZero() {
		if dt := now.Sub(w.lastAck); dt > 0 {
			rate := float64(bytes) / dt.Seconds()
			if rate > w.bandwidth {
				w.bandwidth = rate
			} else {
				w.bandwidth = w.bandwidth*0.95 + rate*0.05
			}
		}
	} else if rtt > 0 {
		w.bandwidth = float64(bytes) / rtt.Seconds()
	}
	w.lastAck = now
}
