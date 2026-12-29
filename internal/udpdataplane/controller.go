package udpdataplane

import (
	"time"
)

// controller decides how much may be in flight and how fast to send it.
type controller interface {
	full(inflight int64) bool
	bytes() int64        // current limit
	pacingRate() float64 // bytes per second; 0 sends as fast as the window allows
	ackTimeout() time.Duration
	// onLoss is called for each packet newly found lost, before the onAck
	// of the ACK that revealed it.
	onLoss(lossSample)
	// onAck is called once per ACK that acknowledges something new.
	onAck(ackSample)
}

// ackSample is what one ACK says about the path.
type ackSample struct {
	at       time.Time
	acked    int           // payload bytes newly acknowledged
	rtt      time.Duration // zero when the newest acked packet was resent
	rate     float64       // delivery rate in bytes per second; zero if unknown
	interval time.Duration // what rate was measured over
	inflight int64         // payload bytes unacknowledged and not known lost
	// From the newest acknowledged packet: in-flight bytes when it was sent,
	// bytes found lost since, and whether the sender had run out of data.
	txInFlight int64
	lost       int64
	appLimited bool
	recovering bool // some packets are known lost and not yet resent

	// delivered is the total acknowledged so far; priorDelivered was the
	// total when the newest acked packet was sent. A round trip ends when
	// priorDelivered passes the total at the start of the round.
	delivered, priorDelivered int64
}

func newController(cfg SendConfig, payloadSize int) controller {
	if cfg.FlowControl == "bbr" {
		return newBBR(cfg, payloadSize)
	}
	return fixedWindow{size: int64(cfg.WindowPackets) * int64(payloadSize)}
}

// lossSample describes one packet found lost.
type lossSample struct {
	size       int   // payload bytes
	txInFlight int64 // in-flight bytes, this packet included, when it was sent
	lost       int64 // bytes found lost since it was sent, itself included
	appLimited bool
	delivered  int64 // the sender's delivered total now
}

// fixedWindow never changes.
type fixedWindow struct {
	size int64
}

func (w fixedWindow) full(inflight int64) bool { return inflight >= w.size }
func (w fixedWindow) bytes() int64             { return w.size }
func (fixedWindow) pacingRate() float64        { return 0 }
func (fixedWindow) ackTimeout() time.Duration  { return 200 * time.Millisecond }
func (fixedWindow) onAck(ackSample)            {}
func (fixedWindow) onLoss(lossSample)          {}
