package udpdataplane

import (
	"context"
	"testing"
	"time"
)

// bbrPath feeds a bbr ACKs from a path with a fixed RTT. Each ACK covers one
// packet sent a round trip earlier, so every ACK starts a new round.
type bbrPath struct {
	b         *bbr
	at        time.Time
	delivered int64
	lost      int64
}

const testSMSS = 1000

func newBBRPath(windowPackets int) *bbrPath {
	return &bbrPath{b: newBBR(SendConfig{WindowPackets: windowPackets}, testSMSS), at: time.Now()}
}

// ack acknowledges bytes delivered at rate over one rtt, with inflight
// still outstanding.
func (p *bbrPath) ack(rate float64, rtt time.Duration, inflight int64) {
	acked := int64(rate * rtt.Seconds())
	prior := p.delivered
	p.delivered += acked
	p.at = p.at.Add(rtt)
	p.b.onAck(ackSample{at: p.at, acked: int(acked), rtt: rtt, rate: rate, interval: rtt,
		inflight: inflight, txInFlight: inflight + acked, delivered: p.delivered, priorDelivered: prior})
}

// loseAndAck reports n packets lost out of txInFlight, then an ACK.
func (p *bbrPath) loseAndAck(n int, txInFlight int64, rate float64, rtt time.Duration) {
	for range n {
		p.lost += testSMSS
		p.b.onLoss(lossSample{size: testSMSS, txInFlight: txInFlight, lost: p.lost, delivered: p.delivered})
	}
	acked := int64(rate * rtt.Seconds())
	prior := p.delivered
	p.delivered += acked
	p.at = p.at.Add(rtt)
	p.b.onAck(ackSample{at: p.at, acked: int(acked), rtt: rtt, rate: rate, interval: rtt,
		inflight: txInFlight - acked, txInFlight: txInFlight, lost: p.lost, recovering: true,
		delivered: p.delivered, priorDelivered: prior})
}

// toProbeBW runs startup and drain on a path of bw bytes/s.
func (p *bbrPath) toProbeBW(t *testing.T, bw float64, rtt time.Duration) {
	t.Helper()
	for i := 0; i < 50 && p.b.state == bbrStartup; i++ {
		p.ack(bw, rtt, 1<<30)
	}
	p.ack(bw, rtt, 0)
	if !p.b.isInProbeBW() {
		t.Fatalf("setup: state %v", p.b.state)
	}
}

func TestMaxFilterForgetsOldKeys(t *testing.T) {
	f := newMaxFilter(10)
	f.update(1, 100)
	f.update(2, 50)
	if got := f.get(2, 10); got != 100 {
		t.Fatalf("max over keys 1-2: %v", got)
	}
	if got := f.get(2, 1); got != 50 {
		t.Fatalf("window 1 at key 2: %v", got)
	}
	if got := f.get(11, 10); got != 50 {
		t.Fatalf("key 1 should have expired by key 11: %v", got)
	}
	f.update(12, 10) // reuses key 2's slot
	if got := f.get(12, 10); got != 10 {
		t.Fatalf("after key 2 expired: %v", got)
	}
}

func TestBBRStartupDrainCruise(t *testing.T) {
	const rtt = 50 * time.Millisecond
	p := newBBRPath(1 << 20)
	b := p.b
	if b.state != bbrStartup || b.cwnd != b.initialCwnd || b.pacingRate() <= 0 {
		t.Fatalf("initial: %v cwnd %d rate %v", b.state, b.cwnd, b.pacingRate())
	}
	// The delivery rate doubles each round: still filling the pipe.
	rate := 1e6
	for range 6 {
		p.ack(rate, rtt, 1<<30)
		rate *= 2
	}
	if b.state != bbrStartup {
		t.Fatalf("left startup while the bandwidth was growing: %v", b.state)
	}
	// Three rounds without 25% growth: the pipe is full.
	bw := b.maxBwNow()
	for range bbrFullBwCount {
		p.ack(bw, rtt, 1<<30)
	}
	if b.state != bbrDrain || b.pacingGain != bbrDrainPacingGain {
		t.Fatalf("after a flat bandwidth: %v gain %v", b.state, b.pacingGain)
	}
	// In-flight down to a BDP: ProbeBW, and with nothing queued, cruise.
	p.ack(bw, rtt, 0)
	p.ack(bw, rtt, 0)
	if b.state != bbrProbeBWCruise {
		t.Fatalf("drained but %v", b.state)
	}
	bdp := int64(bw * rtt.Seconds())
	if b.bdp != bdp || b.cwnd > 3*bdp {
		t.Fatalf("bdp %d (want %d), cwnd %d", b.bdp, bdp, b.cwnd)
	}
}

func TestBBRStartupEndsOnHighLoss(t *testing.T) {
	const rtt = 50 * time.Millisecond
	p := newBBRPath(1 << 20)
	rate := 1e6
	for range 4 {
		p.ack(rate, rtt, 1<<30)
		rate *= 2
	}
	// 6 losses out of 100 packets in flight: 6% > LossThresh. The loss round
	// that counted them ends on the next ACK.
	p.loseAndAck(bbrStartupFullLossCnt, 100*testSMSS, rate, rtt)
	p.loseAndAck(0, 100*testSMSS, rate, rtt)
	if p.b.state == bbrStartup || !p.b.fullBwReached || p.b.inflightLongterm == bbrInf {
		t.Fatalf("high loss: %v, full %v, inflight_longterm %d", p.b.state, p.b.fullBwReached, p.b.inflightLongterm)
	}
}

func TestBBRProbeCycle(t *testing.T) {
	const rtt = 20 * time.Millisecond
	const bw = 1e7
	p := newBBRPath(1 << 20)
	p.toProbeBW(t, bw, rtt)
	b := p.b
	// Cruise until the probe wait (2-3 s, or sooner for Reno coexistence),
	// then REFILL for a round, then UP.
	seen := map[bbrState]bool{}
	for range int(3 * time.Second / rtt) {
		p.ack(bw, rtt, b.bdp)
		seen[b.state] = true
		if b.state == bbrProbeBWUp {
			break
		}
	}
	if !seen[bbrProbeBWRefill] || b.state != bbrProbeBWUp || b.pacingGain != 1.25 {
		t.Fatalf("states seen %v, now %v gain %v", seen, b.state, b.pacingGain)
	}
	// Loss above 2% while probing: in-flight was too high. Remember it and
	// go DOWN.
	tx := 2 * b.bdp
	lost := tx/50 + testSMSS
	b.onLoss(lossSample{size: testSMSS, txInFlight: tx, lost: lost, delivered: p.delivered})
	if b.state != bbrProbeBWDown || !b.prevProbeTooHigh || b.inflightLongterm == bbrInf || b.inflightLongterm > tx {
		t.Fatalf("after loss in UP: %v too high %v inflight_longterm %d", b.state, b.prevProbeTooHigh, b.inflightLongterm)
	}
	// The window is now bounded by what caused the loss.
	p.ack(bw, rtt, b.bdp)
	if b.cwnd > b.inflightLongterm {
		t.Fatalf("cwnd %d above inflight_longterm %d", b.cwnd, b.inflightLongterm)
	}
}

func TestBBRLossOutsideProbingCutsShortTermModel(t *testing.T) {
	const rtt = 20 * time.Millisecond
	const bw = 1e7
	p := newBBRPath(1 << 20)
	p.toProbeBW(t, bw, rtt)
	cwnd := p.b.cwnd
	// The first lossy round cuts inflight_shortterm by Beta; bw_shortterm is
	// max(bw_latest, Beta x bw_shortterm), and bw_latest is still the last
	// round's full rate. The second lossy round, delivering half, cuts it.
	p.loseAndAck(3, p.b.bdp, bw/2, rtt)
	if p.b.inflightShortterm >= cwnd || p.b.bwShortterm != bw {
		t.Fatalf("first lossy round: inflight_shortterm %d (cwnd %d), bw_shortterm %v",
			p.b.inflightShortterm, cwnd, p.b.bwShortterm)
	}
	p.loseAndAck(3, p.b.bdp, bw/2, rtt)
	p.ack(bw/2, rtt, p.b.bdp/2)
	if p.b.bwShortterm >= bw || p.b.bw >= bw || p.b.inflightShortterm >= cwnd {
		t.Fatalf("bw_shortterm %v, bw %v, inflight_shortterm %d (cwnd was %d)",
			p.b.bwShortterm, p.b.bw, p.b.inflightShortterm, cwnd)
	}
}

func TestBBRCwndNeverExceedsWindowPackets(t *testing.T) {
	p := newBBRPath(200)
	for range 50 {
		p.ack(1e12, 100*time.Millisecond, 0) // a wildly high rate
	}
	if p.b.cwnd > 200*testSMSS {
		t.Fatalf("cwnd %d, want at most %d", p.b.cwnd, 200*testSMSS)
	}
}

func TestBBRProbeRTT(t *testing.T) {
	const rtt = 50 * time.Millisecond
	const bw = 1e7
	p := newBBRPath(1 << 20)
	p.toProbeBW(t, bw, rtt)
	b := p.b
	// 10 s without a lower RTT.
	p.at = p.at.Add(bbrMinRTTFilterLen)
	p.ack(bw, 2*rtt, b.bdp)
	if b.state != bbrProbeRTT || b.cwnd > b.probeRTTCwndNow() {
		t.Fatalf("expired min_rtt: %v cwnd %d", b.state, b.cwnd)
	}
	// Stays until in-flight is down to half a BDP, then 200 ms and a round.
	for range int(bbrProbeRTTDuration/rtt) + 1 {
		p.ack(bw, rtt, b.probeRTTCwndNow())
		if b.state != bbrProbeRTT {
			t.Fatal("left ProbeRTT early")
		}
	}
	p.ack(bw, rtt, b.probeRTTCwndNow())
	p.ack(bw, rtt, b.probeRTTCwndNow())
	if !b.isInProbeBW() || b.minRTT != rtt {
		t.Fatalf("after ProbeRTT: %v min_rtt %v", b.state, b.minRTT)
	}
}

func TestPacerSpacesSends(t *testing.T) {
	var p pacer
	const rate, size, n = 1e6, 10_000, 10 // 10 ms per send
	start := time.Now()
	for range n {
		if err := p.wait(context.Background(), size, rate); err != nil {
			t.Fatal(err)
		}
	}
	// The first send goes at once; the rest are 10 ms apart.
	if got := time.Since(start); got < 80*time.Millisecond || got > 500*time.Millisecond {
		t.Fatalf("%d sends at %v B/s took %v", n, rate, got)
	}
	if err := p.wait(context.Background(), size, 0); err != nil || !p.next.IsZero() {
		t.Fatal("rate 0 should not pace")
	}
}

func TestPacerStopsOnCancel(t *testing.T) {
	p := pacer{next: time.Now().Add(time.Hour)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.wait(ctx, 1, 1); err == nil {
		t.Fatal("want the context's error")
	}
}
