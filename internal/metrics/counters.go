// Package metrics holds lock-free transfer counters shared by every stream of a
// job. Hot paths (per chunk, per packet) only do atomic adds; RTT smoothing
// takes a small lock once per ACK.
package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// Counters is safe for concurrent use. A nil *Counters ignores all updates.
type Counters struct {
	bytesSent       atomic.Uint64
	bytesRetransmit atomic.Uint64
	bytesReceived   atomic.Uint64 // new payload bytes accepted by a receiver
	networkReceived atomic.Uint64 // all payload bytes seen on the wire, including duplicates
	diskRead        atomic.Uint64
	diskWrite       atomic.Uint64
	packetsSent     atomic.Uint64
	packetsReceived atomic.Uint64
	retransmits     atomic.Uint64

	rttMu                           sync.Mutex
	rttAvg, rttMin, rttMax, rttLast float64 // milliseconds

	confirmed         atomic.Uint64
	inflight, window  atomic.Int64
	pacingRate        atomic.Int64 // bytes per second, summed over streams
	resentGap         atomic.Uint64
	resentTimeout     atomic.Uint64
	acksIn, ackInB    atomic.Uint64
	acksOut, ackOutB  atomic.Uint64
	dupes, outOfOrder atomic.Uint64
	gaps              atomic.Int64
	phase             [numPhases]atomic.Int64 // nanoseconds
}

// Phase is what a stream's time was spent on.
type Phase int

const (
	Source  Phase = iota // reading the source
	Send                 // socket writes
	Window               // window full, waiting for acknowledgements
	Pacing               // held back to send at the pacing rate
	Confirm              // waiting for the receiver to confirm
	numPhases
)

// Spent adds time to a phase. Streams add concurrently, so phases are
// stream-seconds.
func (c *Counters) Spent(p Phase, d time.Duration) {
	if c != nil && d > 0 {
		c.phase[p].Add(int64(d))
	}
}

// ObserveConfirmed records payload bytes the receiver acknowledged.
func (c *Counters) ObserveConfirmed(n int) {
	if c != nil && n > 0 {
		c.confirmed.Add(uint64(n))
	}
}

// AddFlight adjusts bytes in flight and the window; each stream reports changes.
func (c *Counters) AddFlight(inflight, window int64) {
	if c != nil {
		c.inflight.Add(inflight)
		c.window.Add(window)
	}
}

// AddPacing changes the summed pacing rate (bytes per second) by delta.
func (c *Counters) AddPacing(delta int64) {
	if c != nil {
		c.pacingRate.Add(delta)
	}
}

// ObserveResend attributes one retransmission to its cause.
func (c *Counters) ObserveResend(timeout bool) {
	if c == nil {
		return
	}
	if timeout {
		c.resentTimeout.Add(1)
	} else {
		c.resentGap.Add(1)
	}
}

// ObserveAckIn and ObserveAckOut count acknowledgement packets.
func (c *Counters) ObserveAckIn(n int) {
	if c != nil {
		c.acksIn.Add(1)
		c.ackInB.Add(uint64(n))
	}
}

func (c *Counters) ObserveAckOut(n int) {
	if c != nil {
		c.acksOut.Add(1)
		c.ackOutB.Add(uint64(n))
	}
}

func (c *Counters) ObserveDuplicate() {
	if c != nil {
		c.dupes.Add(1)
	}
}

func (c *Counters) ObserveOutOfOrder() {
	if c != nil {
		c.outOfOrder.Add(1)
	}
}

// AddGaps adjusts the number of holes currently open.
func (c *Counters) AddGaps(n int) {
	if c != nil && n != 0 {
		c.gaps.Add(int64(n))
	}
}

// Snapshot is a point-in-time copy of the counters.
type Snapshot struct {
	BytesSent       uint64
	BytesRetransmit uint64
	BytesReceived   uint64
	NetworkReceived uint64
	DiskRead        uint64
	DiskWrite       uint64
	PacketsSent     uint64
	PacketsReceived uint64
	Retransmits     uint64
	RTTMs           float64

	RTTMinMs, RTTMaxMs, RTTLastMs float64
	Confirmed                     uint64
	Inflight, Window              uint64
	PacingRate                    uint64 // bytes per second; 0 when not pacing
	ResentGap, ResentTimeout      uint64
	AcksIn, AckInBytes            uint64
	AcksOut, AckOutBytes          uint64
	Duplicates, OutOfOrder, Gaps  uint64
	Phases                        [numPhases]time.Duration
}

func (c *Counters) ObserveSend(n int, retransmit bool) {
	if c == nil || n <= 0 {
		return
	}
	if retransmit {
		c.bytesRetransmit.Add(uint64(n))
		c.retransmits.Add(1)
		return
	}
	c.bytesSent.Add(uint64(n))
}

func (c *Counters) ObserveReceive(n int) {
	if c != nil && n > 0 {
		c.bytesReceived.Add(uint64(n))
	}
}

func (c *Counters) ObserveNetworkReceive(n int) {
	if c != nil && n > 0 {
		c.networkReceived.Add(uint64(n))
	}
}

func (c *Counters) ObserveDiskRead(n int) {
	if c != nil && n > 0 {
		c.diskRead.Add(uint64(n))
	}
}

func (c *Counters) ObserveDiskWrite(n int) {
	if c != nil && n > 0 {
		c.diskWrite.Add(uint64(n))
	}
}

func (c *Counters) ObservePacketSend() {
	if c != nil {
		c.packetsSent.Add(1)
	}
}

func (c *Counters) ObservePacketReceive() {
	if c != nil {
		c.packetsReceived.Add(1)
	}
}

// ObserveAck records one RTT sample.
func (c *Counters) ObserveAck(rtt time.Duration) {
	if c == nil || rtt <= 0 {
		return
	}
	ms := float64(rtt) / float64(time.Millisecond)
	c.rttMu.Lock()
	c.rttLast = ms
	if c.rttMin == 0 || ms < c.rttMin {
		c.rttMin = ms
	}
	c.rttMax = max(c.rttMax, ms)
	if c.rttAvg == 0 {
		c.rttAvg = ms
	} else {
		c.rttAvg = 0.875*c.rttAvg + 0.125*ms
	}
	c.rttMu.Unlock()
}

func (c *Counters) Snapshot() Snapshot {
	if c == nil {
		return Snapshot{}
	}
	c.rttMu.Lock()
	rtt, rttMin, rttMax, rttLast := c.rttAvg, c.rttMin, c.rttMax, c.rttLast
	c.rttMu.Unlock()
	var phases [numPhases]time.Duration
	for i := range phases {
		phases[i] = time.Duration(c.phase[i].Load())
	}
	return Snapshot{
		RTTMinMs: rttMin, RTTMaxMs: rttMax, RTTLastMs: rttLast,
		Confirmed: c.confirmed.Load(), Inflight: gauge(&c.inflight), Window: gauge(&c.window),
		PacingRate: gauge(&c.pacingRate),
		ResentGap:  c.resentGap.Load(), ResentTimeout: c.resentTimeout.Load(),
		AcksIn: c.acksIn.Load(), AckInBytes: c.ackInB.Load(),
		AcksOut: c.acksOut.Load(), AckOutBytes: c.ackOutB.Load(),
		Duplicates: c.dupes.Load(), OutOfOrder: c.outOfOrder.Load(), Gaps: gauge(&c.gaps),
		Phases: phases,

		BytesSent:       c.bytesSent.Load(),
		BytesRetransmit: c.bytesRetransmit.Load(),
		BytesReceived:   c.bytesReceived.Load(),
		NetworkReceived: c.networkReceived.Load(),
		DiskRead:        c.diskRead.Load(),
		DiskWrite:       c.diskWrite.Load(),
		PacketsSent:     c.packetsSent.Load(),
		PacketsReceived: c.packetsReceived.Load(),
		Retransmits:     c.retransmits.Load(),
		RTTMs:           rtt,
	}
}

func gauge(v *atomic.Int64) uint64 { return uint64(max(v.Load(), 0)) }
