package udpdataplane

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
)

// simLink is one direction of a simulated path: a bottleneck of some rate
// with a drop-tail queue, then a fixed delay. A rate of 0 is unlimited.
type simLink struct {
	delay time.Duration
	queue int // bytes the bottleneck may hold

	mu        sync.Mutex
	rate      float64 // bytes per second
	busyUntil time.Time
	drops     int

	pending chan simPacket
	out     chan []byte
}

type simPacket struct {
	data []byte
	at   time.Time
}

func newSimLink(rate float64, delay time.Duration, queue int) *simLink {
	l := &simLink{rate: rate, delay: delay, queue: queue,
		pending: make(chan simPacket, 1<<16), out: make(chan []byte, 1<<16)}
	go func() {
		for p := range l.pending {
			time.Sleep(time.Until(p.at))
			l.out <- p.data
		}
	}()
	return l
}

func (l *simLink) setRate(rate float64) {
	l.mu.Lock()
	l.rate = rate
	l.mu.Unlock()
}

func (l *simLink) send(p []byte) {
	l.mu.Lock()
	now := time.Now()
	leave := now
	if l.rate > 0 {
		start := now
		if l.busyUntil.After(now) {
			start = l.busyUntil
		}
		if backlog := start.Sub(now).Seconds() * l.rate; int(backlog)+len(p) > l.queue {
			l.drops++
			l.mu.Unlock()
			return
		}
		l.busyUntil = start.Add(time.Duration(float64(len(p)) / l.rate * float64(time.Second)))
		leave = l.busyUntil
	}
	l.mu.Unlock()
	l.pending <- simPacket{data: bytes.Clone(p), at: leave.Add(l.delay)}
}

func (l *simLink) dropped() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.drops
}

// simEnd is one end of a simulated path, as a Transport.
type simEnd struct {
	in       <-chan []byte
	out      *simLink
	deadline time.Time
}

var simAddr = &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 9}

func (e *simEnd) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	select {
	case p := <-e.in:
		return copy(buf, p), simAddr, nil
	default:
	}
	if e.deadline.IsZero() {
		return copy(buf, <-e.in), simAddr, nil
	}
	t := time.NewTimer(time.Until(e.deadline))
	defer t.Stop()
	select {
	case p := <-e.in:
		return copy(buf, p), simAddr, nil
	case <-t.C:
		return 0, nil, timeoutErr{}
	}
}

func (e *simEnd) WritePacket(p []byte, _ *net.UDPAddr) (int, error) {
	e.out.send(p)
	return len(p), nil
}

func (e *simEnd) SetReadDeadline(t time.Time) error { e.deadline = t; return nil }
func (*simEnd) SetWriteDeadline(time.Time) error    { return nil }

type linkResult struct {
	elapsed time.Duration
	drops   int
	resent  uint64
	sent    uint64
}

// sendOverLink sends size bytes on one stream over a simulated path. change,
// if set, runs once halfway through the expected time at the starting rate.
func sendOverLink(t *testing.T, flow string, window int, data *simLink, size int, change func()) linkResult {
	t.Helper()
	acks := newSimLink(0, data.delay, 0)
	sendEnd := &simEnd{in: acks.out, out: data}
	recvEnd := &simEnd{in: data.out, out: acks}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	recvErr := make(chan error, 1)
	go func() {
		recvErr <- Receive(ctx, ReceiveConfig{Streams: map[uint32]Transport{1: recvEnd}, SessionKey: 7,
			ExpectedSize: uint64(size), Collector: new(metrics.Counters), Linger: -1}, discardAt{})
	}()
	if change != nil {
		half := time.Duration(float64(size) / data.rate / 2 * float64(time.Second))
		timer := time.AfterFunc(half, change)
		defer timer.Stop()
	}
	sendStats := new(metrics.Counters)
	start := time.Now()
	n, err := Send(ctx, SendConfig{Transport: sendEnd, SessionKey: 7, StreamID: 1, MTU: 1500,
		FlowControl: flow, WindowPackets: window, Collector: sendStats}, OneChunk(0, bytes.NewReader(make([]byte, size))))
	if err != nil || n != uint64(size) {
		t.Fatalf("%s: sent %d of %d: %v", flow, n, size, err)
	}
	if err := <-recvErr; err != nil {
		t.Fatalf("%s: receive: %v", flow, err)
	}
	snap := sendStats.Snapshot()
	return linkResult{elapsed: time.Since(start), drops: data.dropped(), resent: snap.ResentGap + snap.ResentTimeout, sent: snap.PacketsSent}
}

const (
	simRate  = 25e6 // bytes per second (200 Mb/s)
	simDelay = 10 * time.Millisecond
	simBDP   = 500_000 // at a 20 ms RTT
	simSize  = 16 << 20
)

// BBR is never told the link rate; it should find it about as well as a
// fixed window sized by hand to the bandwidth-delay product, without drops.
func TestBBRFindsAnUnknownLinkRate(t *testing.T) {
	if testing.Short() {
		t.Skip("runs in real time")
	}
	bbrRun := sendOverLink(t, "bbr", 1<<16, newSimLink(simRate, simDelay, 2*simBDP), simSize, nil)
	ideal := time.Duration(simSize / simRate * float64(time.Second))
	t.Logf("ideal %v | bbr %v, %d drops, %d resent of %d", ideal, bbrRun.elapsed, bbrRun.drops, bbrRun.resent, bbrRun.sent)
	if bbrRun.elapsed > ideal*3/2 {
		t.Errorf("bbr took %v, ideal %v", bbrRun.elapsed, ideal)
	}
	if bbrRun.resent > bbrRun.sent/100 {
		t.Errorf("bbr resent %d of %d packets", bbrRun.resent, bbrRun.sent)
	}
}

// When the bottleneck halves mid-transfer, the old bandwidth ages out of the
// 10-round filter and BBR settles on the new rate.
func TestBBRAdaptsWhenTheLinkSlowsDown(t *testing.T) {
	if testing.Short() {
		t.Skip("runs in real time")
	}
	link := newSimLink(simRate, simDelay, 2*simBDP)
	run := sendOverLink(t, "bbr", 1<<16, link, simSize, func() { link.setRate(simRate / 2) })
	// Half the bytes at the full rate, half at half the rate.
	seconds := float64(simSize/2)/simRate + float64(simSize/2)/(simRate/2)
	ideal := time.Duration(seconds * float64(time.Second))
	t.Logf("ideal %v | bbr %v, %d drops, %d resent of %d", ideal, run.elapsed, run.drops, run.resent, run.sent)
	if run.elapsed > ideal*3/2 {
		t.Errorf("took %v, ideal %v", run.elapsed, ideal)
	}
	if run.resent > run.sent/20 {
		t.Errorf("resent %d of %d packets after the rate change", run.resent, run.sent)
	}
}

// With a bottleneck queue of half a BDP, BBR v1's 2.89x startup dropped a
// fifth of the packets and loss recovery never caught up (3.5x the ideal
// time). BBRv3 ends startup on high loss and bounds in-flight data by it.
func TestBBRShallowBuffer(t *testing.T) {
	if testing.Short() {
		t.Skip("runs in real time")
	}
	run := sendOverLink(t, "bbr", 1<<16, newSimLink(simRate, simDelay, simBDP/2), simSize, nil)
	ideal := time.Duration(simSize / simRate * float64(time.Second))
	t.Logf("ideal %v | bbr %v, %d drops, %d resent of %d", ideal, run.elapsed, run.drops, run.resent, run.sent)
	if run.elapsed > ideal*3/2 || run.resent > run.sent/10 {
		t.Errorf("took %v (ideal %v), resent %d of %d", run.elapsed, ideal, run.resent, run.sent)
	}
}

// When the link speeds up, ProbeBW finds the new capacity at its next probe.
// Probes are 2-3 s apart at random, so finding it can take up to about 3 s.
func TestBBRFindsMoreCapacity(t *testing.T) {
	if testing.Short() {
		t.Skip("runs in real time")
	}
	const size = 64 << 20
	link := newSimLink(simRate/2, simDelay, 2*simBDP)
	speedUp := time.AfterFunc(500*time.Millisecond, func() { link.setRate(simRate) })
	defer speedUp.Stop()
	run := sendOverLink(t, "bbr", 1<<16, link, size, nil)
	slowSeconds := float64(size) / (simRate / 2)
	slowOnly := time.Duration(slowSeconds * float64(time.Second))
	t.Logf("bbr %v, %d drops, %d resent of %d; at the starting rate only %v", run.elapsed, run.drops, run.resent, run.sent, slowOnly)
	// Worst case (a probe just missed): about 3.5 s at the slow rate, the rest
	// at the fast one, 80% of slowOnly.
	if run.elapsed > slowOnly*85/100 {
		t.Errorf("took %v; never using the faster link would take %v", run.elapsed, slowOnly)
	}
}
