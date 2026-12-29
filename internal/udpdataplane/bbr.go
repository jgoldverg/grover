package udpdataplane

import (
	"math"
	"math/rand/v2"
	"time"
)

// bbr is BBRv3, after draft-ietf-ccwg-bbr-07 ("BBR Congestion Control",
// November 2026). Function names follow the draft's, so each can be checked
// against its section.
//
// The model: max_bw is the highest delivery rate over the last two ProbeBW
// cycles and min_rtt the lowest RTT over 10 s. Loss bounds both: in-flight
// data that caused more than 2% loss sets inflight_longterm, and loss while
// not probing cuts the short-term bounds by Beta. The sender paces at
// pacing_gain x bw and keeps at most cwnd in flight.
//
//	Startup     pace at 2.77x until the bandwidth stops growing for 3 rounds,
//	            or loss is high
//	Drain       pace at 0.5x until in-flight is down to one BDP
//	ProbeBW     DOWN (0.9x) -> CRUISE (1x) for 2-3 s -> REFILL (1x, one round)
//	            -> UP (1.25x, until the bandwidth stops growing or loss is
//	            high) -> DOWN ...
//	ProbeRTT    after 10 s without a new min_rtt, cut cwnd to half a BDP for
//	            200 ms and a round
//
// Differences from the draft: WindowPackets caps cwnd; "in loss recovery"
// means some packets are known lost and not yet resent; there is no spurious
// loss undo (5.5.11), no restart from idle (5.4.1), and no RTO response.
type bbr struct {
	smss, initialCwnd, minPipeCwnd, maxCwnd int64

	state                bbrState
	pacingGain, cwndGain float64
	pacing               float64 // bytes per second
	cwnd, priorCwnd      int64
	rng                  *rand.Rand

	// The latest ACK, and the connection as it described it.
	rs        ackSample
	now       time.Time
	inflight  int64
	delivered int64
	srtt      time.Duration

	// Round counting (5.5.1).
	roundCount, nextRoundDelivered  int64
	roundStart                      bool
	cwndLimitedNow, cwndLimitedPrev bool

	// The long-term model (5.5.4-5.5.7).
	maxBw            maxFilter // keyed by cycleCount
	cycleCount       int64
	bw               float64
	minRTT           time.Duration // 0 until the first sample
	minRTTStamp      time.Time
	minRTTExpired    bool
	bdp              int64
	inflightLongterm int64

	// The short-term model (5.5.10.3).
	bwShortterm       float64
	inflightShortterm int64
	bwLatest          float64
	inflightLatest    int64

	// Loss rounds (5.5.10).
	lossRoundDelivered int64
	lossRoundStart     bool
	isLossInRound      bool
	lossEventsInRound  int

	// ACK aggregation (5.5.9).
	extraAcked          maxFilter // keyed by roundCount
	extraAckedStart     time.Time
	extraAckedDelivered int64
	maxInflight         int64

	// Full pipe (5.3.1.2).
	fullBw                   float64
	fullBwCount              int
	fullBwNow, fullBwReached bool
	drainStartRound          int64

	// ProbeBW (5.3.3).
	cycleStamp                               time.Time
	bwProbeWait                              time.Duration
	roundsSinceProbeUp                       int64
	bwProbeUpRounds                          int
	bwProbeUpAcked, probeUpAckedPerInc       int64
	checkProbeLoss, isBwProbeStopping        bool
	prevProbeTooHigh, prevProbePrecautionary bool

	// ProbeRTT (5.3.4).
	probeRTTDoneStamp time.Time
	probeRTTRoundDone bool
	probeRTTCwnd      int64
}

type bbrState int

const (
	bbrStartup bbrState = iota
	bbrDrain
	bbrProbeBWDown
	bbrProbeBWCruise
	bbrProbeBWRefill
	bbrProbeBWUp
	bbrProbeRTT
)

func (s bbrState) String() string {
	return [...]string{"startup", "drain", "probe_bw_down", "probe_bw_cruise", "probe_bw_refill",
		"probe_bw_up", "probe_rtt"}[s]
}

const (
	bbrStartupPacingGain   = 2.77 // 4 ln 2
	bbrDefaultCwndGain     = 2.0
	bbrDrainPacingGain     = 0.5
	bbrPacingMargin        = 0.01
	bbrLossThresh          = 0.02
	bbrBeta                = 0.7
	bbrHeadroom            = 0.15
	bbrMaxBwFilterLen      = 2  // ProbeBW cycles
	bbrExtraAckedFilterLen = 10 // rounds
	bbrMinRTTFilterLen     = 10 * time.Second
	bbrProbeRTTCwndGain    = 0.5
	bbrProbeRTTDuration    = 200 * time.Millisecond
	bbrStartupFullLossCnt  = 6
	bbrFullBwThresh        = 1.25
	bbrFullBwCount         = 3
	bbrMaxProbeUpRounds    = 30
	bbrRenoMaxRounds       = 63
	bbrMaxSendQuantum      = 64 << 10

	// bbrInitialPackets is the initial cwnd. The draft leaves it to the
	// transport; TCP uses 10. Larger shortens startup on long fat paths.
	bbrInitialPackets = 128
	bbrMinPipePackets = 4
)

var (
	bbrInf      = int64(math.MaxInt64)
	bbrInfFloat = math.Inf(1)
)

func newBBR(cfg SendConfig, payloadSize int) *bbr {
	smss := int64(payloadSize)
	b := &bbr{
		smss:               smss,
		initialCwnd:        bbrInitialPackets * smss,
		minPipeCwnd:        bbrMinPipePackets * smss,
		maxCwnd:            max(int64(cfg.WindowPackets), bbrInitialPackets) * smss,
		rng:                rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.StreamID))),
		maxBw:              newMaxFilter(bbrMaxBwFilterLen),
		extraAcked:         newMaxFilter(bbrExtraAckedFilterLen),
		inflightLongterm:   bbrInf,
		probeUpAckedPerInc: bbrInf,
		probeRTTCwnd:       bbrInf,
	}
	b.cwnd = b.initialCwnd
	b.resetCongestionSignals()
	b.resetShortTermModel()
	b.resetFullBW()
	// InitPacingRate: the initial cwnd over 1 ms, at startup gain.
	b.pacing = bbrStartupPacingGain * float64(b.initialCwnd) / time.Millisecond.Seconds()
	b.enterStartup()
	return b
}

func (b *bbr) full(inflight int64) bool { return inflight >= b.cwnd }
func (b *bbr) bytes() int64             { return b.cwnd }
func (b *bbr) pacingRate() float64      { return b.pacing }

func (b *bbr) ackTimeout() time.Duration {
	if b.srtt == 0 {
		return 200 * time.Millisecond
	}
	return min(max(5*b.srtt, 20*time.Millisecond), 2*time.Second)
}

// onAck is UpdateOnACK (5.2.3).
func (b *bbr) onAck(rs ackSample) {
	b.rs, b.now, b.inflight, b.delivered = rs, rs.at, rs.inflight, rs.delivered
	if rs.rtt > 0 {
		if b.srtt == 0 {
			b.srtt = rs.rtt
		} else {
			b.srtt += (rs.rtt - b.srtt) / 8
		}
	}
	if rs.txInFlight+b.smss >= b.cwnd {
		b.cwndLimitedNow = true
	}
	b.updateModelAndState()
	b.updateControlParameters()
}

// onLoss is HandleLostPacket (5.5.10.2).
func (b *bbr) onLoss(l lossSample) {
	b.delivered = l.delivered
	b.noteLoss()
	if !b.checkProbeLoss {
		return
	}
	if isInflightTooHigh(l.lost, l.txInFlight) {
		b.handleInflightTooHigh(inflightAtLoss(l), l.appLimited)
	}
}

func (b *bbr) updateModelAndState() {
	b.updateLatestDeliverySignals()
	b.updateCongestionSignals()
	b.updateACKAggregation()
	b.checkFullBWReached()
	b.checkStartupDone()
	b.checkDrainDone()
	b.updateProbeBWCyclePhase()
	b.updateMinRTT()
	b.checkProbeRTT()
	b.advanceLatestDeliverySignals()
	b.boundBWForModel()
}

func (b *bbr) updateControlParameters() {
	b.setPacingRate()
	b.setCwnd()
}

// deliveryRate is the ACK's delivery rate, or 0 when its interval is shorter
// than min_rtt and so overstates the rate (5.5.2).
func (b *bbr) deliveryRate() float64 {
	if b.rs.rate <= 0 || (b.minRTT > 0 && b.rs.interval < b.minRTT) {
		return 0
	}
	return b.rs.rate
}

// --- Round counting (5.5.1) ---

func (b *bbr) updateRound() {
	if b.rs.priorDelivered >= b.nextRoundDelivered {
		b.startRound()
		b.roundCount++
		b.roundsSinceProbeUp++
		b.roundStart = true
		b.cwndLimitedPrev, b.cwndLimitedNow = b.cwndLimitedNow, false
	} else {
		b.roundStart = false
	}
}

func (b *bbr) startRound() { b.nextRoundDelivered = b.delivered }

// isCwndLimited: cwnd was fully used at some point in the last round.
func (b *bbr) isCwndLimited() bool { return b.cwndLimitedNow || b.cwndLimitedPrev }

// --- Bandwidth (5.5.4-5.5.6) ---

func (b *bbr) updateMaxBw() {
	b.updateRound()
	if rate := b.deliveryRate(); rate > 0 && (rate >= b.maxBwNow() || !b.rs.appLimited) {
		b.maxBw.update(b.cycleCount, rate)
	}
}

func (b *bbr) maxBwNow() float64 { return b.maxBw.get(b.cycleCount, bbrMaxBwFilterLen) }

func (b *bbr) advanceMaxBwFilter() { b.cycleCount++ }

func (b *bbr) boundBWForModel() { b.bw = min(b.maxBwNow(), b.bwShortterm) }

// --- Congestion signals and the short-term model (5.5.10.3) ---

func (b *bbr) updateLatestDeliverySignals() {
	b.lossRoundStart = false
	b.bwLatest = max(b.bwLatest, b.deliveryRate())
	b.inflightLatest = max(b.inflightLatest, b.rs.delivered-b.rs.priorDelivered)
	if b.rs.priorDelivered >= b.lossRoundDelivered {
		b.lossRoundDelivered = b.delivered
		b.lossRoundStart = true
	}
}

func (b *bbr) advanceLatestDeliverySignals() {
	if b.lossRoundStart {
		b.bwLatest = b.deliveryRate()
		b.inflightLatest = b.rs.delivered - b.rs.priorDelivered
		b.lossEventsInRound = 0
	}
}

func (b *bbr) resetCongestionSignals() {
	b.isLossInRound = false
	b.lossEventsInRound = 0
	b.bwLatest = 0
	b.inflightLatest = 0
}

func (b *bbr) updateCongestionSignals() {
	b.updateMaxBw()
	if !b.lossRoundStart {
		return
	}
	b.adaptLowerBoundsFromCongestion()
	b.isLossInRound = false
}

func (b *bbr) adaptLowerBoundsFromCongestion() {
	if b.isProbingBW() {
		return
	}
	if b.isLossInRound {
		b.initLowerBounds()
		b.lossLowerBounds()
	}
}

func (b *bbr) initLowerBounds() {
	if math.IsInf(b.bwShortterm, 1) {
		b.bwShortterm = b.maxBwNow()
	}
	if b.inflightShortterm == bbrInf {
		b.inflightShortterm = b.cwnd
	}
}

func (b *bbr) lossLowerBounds() {
	b.bwShortterm = max(b.bwLatest, bbrBeta*b.bwShortterm)
	b.inflightShortterm = max(b.inflightLatest, int64(bbrBeta*float64(b.inflightShortterm)))
}

func (b *bbr) resetShortTermModel() {
	b.bwShortterm = bbrInfFloat
	b.inflightShortterm = bbrInf
}

func (b *bbr) isProbingBW() bool {
	return b.state == bbrStartup || b.state == bbrProbeBWRefill || b.state == bbrProbeBWUp
}

// --- Loss (5.5.10.2) ---

func (b *bbr) noteLoss() {
	if !b.isLossInRound {
		b.lossRoundDelivered = b.delivered
	}
	b.isLossInRound = true
	b.lossEventsInRound++
}

func isInflightTooHigh(lost, txInFlight int64) bool {
	return float64(lost) > float64(txInFlight)*bbrLossThresh
}

// inflightAtLoss estimates the in-flight bytes at which loss crossed
// LossThresh, from the packet whose loss revealed it.
func inflightAtLoss(l lossSample) int64 {
	size := int64(l.size)
	inflightPrev := l.txInFlight - size
	lostPrev := l.lost - size
	lostPrefix := (bbrLossThresh*float64(inflightPrev) - float64(lostPrev)) / (1 - bbrLossThresh)
	return inflightPrev + int64(lostPrefix)
}

func (b *bbr) handleInflightTooHigh(txInFlight int64, appLimited bool) {
	b.prevProbeTooHigh = true
	b.checkProbeLoss = false
	if !appLimited {
		b.inflightLongterm = max(txInFlight, int64(float64(b.targetInflight())*bbrBeta))
	}
	if b.state == bbrProbeBWUp {
		b.startProbeBWDown()
	}
}

// --- ACK aggregation (5.5.9) ---

func (b *bbr) updateACKAggregation() {
	interval := b.now.Sub(b.extraAckedStart).Seconds()
	expected := int64(b.bw * interval)
	if b.extraAckedStart.IsZero() || b.extraAckedDelivered <= expected {
		b.extraAckedDelivered = 0
		b.extraAckedStart = b.now
		expected = 0
	}
	b.extraAckedDelivered += int64(b.rs.acked)
	extra := min(b.extraAckedDelivered-expected, b.cwnd)
	b.extraAcked.update(b.roundCount, float64(extra))
}

func (b *bbr) extraAckedNow() int64 {
	window := int64(1)
	if b.fullBwReached {
		window = bbrExtraAckedFilterLen
	}
	return int64(b.extraAcked.get(b.roundCount, window))
}

// --- Startup and Drain (5.3.1, 5.3.2) ---

func (b *bbr) enterStartup() {
	b.state = bbrStartup
	b.pacingGain = bbrStartupPacingGain
	b.cwndGain = bbrDefaultCwndGain
}

func (b *bbr) resetFullBW() {
	b.fullBw = 0
	b.fullBwCount = 0
	b.fullBwNow = false
}

// checkFullBWReached compares max_bw, which only grows within a cycle, so
// one low sample cannot end startup.
func (b *bbr) checkFullBWReached() {
	if b.fullBwNow || !b.roundStart || b.rs.appLimited {
		return
	}
	if bw := b.maxBwNow(); bw >= b.fullBw*bbrFullBwThresh {
		b.resetFullBW()
		b.fullBw = bw
		return
	}
	b.fullBwCount++
	b.fullBwNow = b.fullBwCount >= bbrFullBwCount
	if b.fullBwNow {
		b.fullBwReached = true
	}
}

func (b *bbr) checkStartupDone() {
	b.checkStartupHighLoss()
	if b.state == bbrStartup && b.fullBwReached {
		b.enterDrain()
	}
}

func (b *bbr) checkStartupHighLoss() {
	if b.fullBwReached || !b.lossRoundStart || !b.rs.recovering {
		return
	}
	if b.lossEventsInRound < bbrStartupFullLossCnt {
		return
	}
	if !isInflightTooHigh(b.rs.lost, b.rs.txInFlight) {
		return
	}
	b.fullBwReached = true
	b.inflightLongterm = max(b.bdp, b.inflightLatest)
}

func (b *bbr) enterDrain() {
	b.state = bbrDrain
	b.pacingGain = bbrDrainPacingGain
	b.cwndGain = bbrDefaultCwndGain
	b.drainStartRound = b.roundCount
}

func (b *bbr) checkDrainDone() {
	if b.state == bbrDrain && (b.inflight <= b.inflightGain(1) || b.roundCount > b.drainStartRound+3) {
		b.enterProbeBW()
	}
}

// --- ProbeBW (5.3.3) ---

func (b *bbr) enterProbeBW() {
	b.cwndGain = bbrDefaultCwndGain
	b.startProbeBWDown()
}

func (b *bbr) isInProbeBW() bool { return b.state >= bbrProbeBWDown && b.state <= bbrProbeBWUp }

func (b *bbr) startProbeBWDown() {
	b.resetCongestionSignals()
	b.probeUpAckedPerInc = bbrInf
	b.pickProbeWait()
	b.cycleStamp = b.now
	b.isBwProbeStopping = true
	b.startRound()
	b.state = bbrProbeBWDown
	b.pacingGain, b.cwndGain = 0.9, bbrDefaultCwndGain
}

func (b *bbr) startProbeBWCruise() {
	b.state = bbrProbeBWCruise
	b.pacingGain, b.cwndGain = 1, bbrDefaultCwndGain
}

func (b *bbr) startProbeBWRefill() {
	b.resetShortTermModel()
	b.bwProbeUpRounds = 0
	b.bwProbeUpAcked = 0
	b.prevProbePrecautionary = false
	b.isBwProbeStopping = false
	b.startRound()
	b.state = bbrProbeBWRefill
	b.pacingGain, b.cwndGain = 1, bbrDefaultCwndGain
}

func (b *bbr) startProbeBWUp() {
	b.startRound()
	b.resetFullBW()
	b.fullBw = b.maxBwNow()
	b.state = bbrProbeBWUp
	b.pacingGain, b.cwndGain = 1.25, 2.25
	b.raiseInflightLongtermSlope()
}

func (b *bbr) updateProbeBWCyclePhase() {
	if !b.fullBwReached {
		return
	}
	if b.adaptLongTermModel() {
		return
	}
	if !b.isInProbeBW() {
		return
	}
	switch b.state {
	case bbrProbeBWDown:
		if b.isTimeToProbeBW() {
			return
		}
		if b.isTimeToCruise() {
			b.startProbeBWCruise()
		}
	case bbrProbeBWCruise:
		b.isTimeToProbeBW()
	case bbrProbeBWRefill:
		if b.roundStart {
			b.checkProbeLoss = true
			b.startProbeBWUp()
		}
	case bbrProbeBWUp:
		if b.isTimeToGoDown() {
			b.prevProbeTooHigh = false
			b.startProbeBWDown()
		}
	}
}

func (b *bbr) isTimeToProbeBW() bool {
	if b.now.Sub(b.cycleStamp) > b.bwProbeWait || b.isRenoCoexistenceProbeTime() {
		b.startProbeBWRefill()
		return true
	}
	return false
}

// isRenoCoexistenceProbeTime probes at least as often as Reno would refill a
// BDP, capped at 63 rounds. The draft compares bytes with rounds; this uses
// packets.
func (b *bbr) isRenoCoexistenceProbeTime() bool {
	rounds := min(b.targetInflight()/b.smss, bbrRenoMaxRounds)
	return b.roundsSinceProbeUp >= rounds
}

func (b *bbr) isTimeToCruise() bool {
	if b.inflight > b.inflightWithHeadroom() {
		return false
	}
	return b.inflight <= b.inflightGain(1)
}

func (b *bbr) isTimeToGoDown() bool {
	if b.isCwndLimited() && b.cwnd >= b.inflightLongterm {
		// Bandwidth is limited by inflight_longterm, so the full-pipe
		// detector would wrongly conclude the pipe is full.
		b.resetFullBW()
		b.fullBw = b.maxBwNow()
		return false
	}
	return b.fullBwNow
}

func (b *bbr) pickProbeWait() {
	b.roundsSinceProbeUp = int64(b.rng.IntN(2))
	b.bwProbeWait = 2*time.Second + time.Duration(b.rng.Float64()*float64(time.Second))
}

// adaptLongTermModel is AdaptLongTermModel (5.3.3.9); it reports whether it
// changed state.
func (b *bbr) adaptLongTermModel() bool {
	if b.isBwProbeStopping && b.roundStart {
		b.isBwProbeStopping = false
		if b.isInProbeBW() && !b.rs.appLimited {
			b.advanceMaxBwFilter()
		}
		if b.isInProbeBW() && b.prevProbePrecautionary && !b.prevProbeTooHigh {
			b.startProbeBWRefill()
			return true
		}
	}
	if isInflightTooHigh(b.rs.lost, b.rs.txInFlight) {
		return false // onLoss handles it
	}
	if b.inflightLongterm == bbrInf {
		return false
	}
	if b.rs.txInFlight > b.inflightLongterm {
		b.inflightLongterm = b.rs.txInFlight
	}
	if b.state == bbrProbeBWUp {
		b.probeInflightLongtermUpward()
	}
	return false
}

func (b *bbr) probeInflightLongtermUpward() {
	if !b.isCwndLimited() || b.cwnd < b.inflightLongterm {
		return
	}
	b.bwProbeUpAcked += int64(b.rs.acked)
	if b.bwProbeUpAcked >= b.probeUpAckedPerInc {
		delta := b.bwProbeUpAcked / b.probeUpAckedPerInc
		b.bwProbeUpAcked -= delta * b.probeUpAckedPerInc
		b.inflightLongterm += delta * b.smss
	}
	if b.roundStart {
		b.raiseInflightLongtermSlope()
	}
}

// raiseInflightLongtermSlope doubles how fast UP grows inflight_longterm
// each round: 1, 2, 4 ... packets per round.
func (b *bbr) raiseInflightLongtermSlope() {
	growth := int64(1) << b.bwProbeUpRounds
	b.bwProbeUpRounds = min(b.bwProbeUpRounds+1, bbrMaxProbeUpRounds)
	b.probeUpAckedPerInc = max(b.cwnd/growth, b.smss)
}

// --- ProbeRTT (5.3.4) ---

func (b *bbr) updateMinRTT() {
	b.minRTTExpired = !b.minRTTStamp.IsZero() && b.now.After(b.minRTTStamp.Add(bbrMinRTTFilterLen))
	if b.minRTTExpired {
		b.probeRTTCwnd = b.bdpMultiple(bbrProbeRTTCwndGain)
	}
	if b.rs.rtt > 0 && (b.minRTT == 0 || b.rs.rtt < b.minRTT || b.minRTTExpired) {
		b.minRTT = b.rs.rtt
		b.minRTTStamp = b.now
	}
}

func (b *bbr) checkProbeRTT() {
	if b.state != bbrProbeRTT && b.minRTTExpired {
		b.saveCwnd()
		b.enterProbeRTT()
		b.probeRTTDoneStamp = time.Time{}
		b.isBwProbeStopping = true
		b.startRound()
	}
	if b.state == bbrProbeRTT {
		b.handleProbeRTT()
	}
}

func (b *bbr) enterProbeRTT() {
	b.state = bbrProbeRTT
	b.pacingGain, b.cwndGain = 1, bbrProbeRTTCwndGain
}

func (b *bbr) handleProbeRTT() {
	switch {
	case b.probeRTTDoneStamp.IsZero() && b.inflight <= b.probeRTTCwndNow():
		b.probeRTTDoneStamp = b.now.Add(bbrProbeRTTDuration)
		b.probeRTTRoundDone = false
		b.startRound()
	case !b.probeRTTDoneStamp.IsZero():
		if b.roundStart {
			b.probeRTTRoundDone = true
		}
		if b.probeRTTRoundDone {
			b.checkProbeRTTDone()
		}
	}
}

func (b *bbr) checkProbeRTTDone() {
	if !b.probeRTTDoneStamp.IsZero() && b.now.After(b.probeRTTDoneStamp) {
		b.minRTTStamp = b.now
		b.restoreCwnd()
		b.exitProbeRTT()
	}
}

func (b *bbr) exitProbeRTT() {
	b.resetShortTermModel()
	if b.fullBwReached {
		b.startProbeBWDown()
		b.startProbeBWCruise()
	} else {
		b.enterStartup()
	}
}

func (b *bbr) probeRTTCwndNow() int64 {
	return max(min(b.bdpMultiple(bbrProbeRTTCwndGain), b.probeRTTCwnd), b.minPipeCwnd)
}

// --- Pacing rate and cwnd (5.6) ---

func (b *bbr) setPacingRate() {
	rate := b.pacingGain * b.bw * (1 - bbrPacingMargin)
	if b.fullBwReached || rate > b.pacing {
		b.pacing = rate
	}
}

func (b *bbr) sendQuantum() int64 {
	q := int64(b.pacing * time.Millisecond.Seconds())
	return max(min(q, bbrMaxSendQuantum), 2*b.smss)
}

func (b *bbr) bdpMultiple(gain float64) int64 {
	if b.minRTT == 0 {
		return b.initialCwnd
	}
	b.bdp = int64(b.bw * b.minRTT.Seconds())
	return int64(gain * float64(b.bdp))
}

func (b *bbr) quantizationBudget(inflightCap int64) int64 {
	inflightCap = max(inflightCap, 3*b.sendQuantum(), b.minPipeCwnd)
	if b.state == bbrProbeBWUp {
		inflightCap += 2 * b.smss
	}
	return inflightCap
}

// inflightGain is the draft's Inflight(gain).
func (b *bbr) inflightGain(gain float64) int64 { return b.quantizationBudget(b.bdpMultiple(gain)) }

func (b *bbr) targetInflight() int64 { return min(b.bdp, b.cwnd) }

func (b *bbr) inflightWithHeadroom() int64 {
	if b.inflightLongterm == bbrInf {
		return bbrInf
	}
	headroom := max(b.smss, int64(bbrHeadroom*float64(b.inflightLongterm)))
	return max(b.inflightLongterm-headroom, b.minPipeCwnd)
}

func (b *bbr) updateMaxInflight() {
	b.maxInflight = b.quantizationBudget(b.bdpMultiple(b.cwndGain) + b.extraAckedNow())
}

func (b *bbr) setCwnd() {
	b.updateMaxInflight()
	acked := int64(b.rs.acked)
	switch {
	case b.fullBwReached:
		b.cwnd = min(b.cwnd+acked, b.maxInflight)
	case b.cwnd < b.maxInflight || b.delivered < b.initialCwnd:
		b.cwnd += acked
	}
	b.cwnd = max(b.cwnd, b.minPipeCwnd)
	if b.state == bbrProbeRTT {
		b.cwnd = min(b.cwnd, b.probeRTTCwndNow())
	}
	b.boundCwndForModel()
	b.cwnd = min(b.cwnd, b.maxCwnd)
}

func (b *bbr) boundCwndForModel() {
	limit := bbrInf
	switch {
	case b.isInProbeBW() && b.state != bbrProbeBWCruise:
		limit = b.inflightLongterm
	case b.state == bbrProbeRTT || b.state == bbrProbeBWCruise:
		limit = b.inflightWithHeadroom()
	}
	limit = max(min(limit, b.inflightShortterm), b.minPipeCwnd)
	b.cwnd = min(b.cwnd, limit)
}

func (b *bbr) saveCwnd() {
	if !b.rs.recovering && b.state != bbrProbeRTT {
		b.priorCwnd = b.cwnd
	} else {
		b.priorCwnd = max(b.priorCwnd, b.cwnd)
	}
}

func (b *bbr) restoreCwnd() { b.cwnd = max(b.cwnd, b.priorCwnd) }

// maxFilter is the highest value seen over the last few keys (rounds or
// cycles), up to its length.
type maxFilter struct {
	keys   []int64
	values []float64
}

func newMaxFilter(n int) maxFilter {
	return maxFilter{keys: make([]int64, n), values: make([]float64, n)}
}

func (f *maxFilter) update(key int64, v float64) {
	i := key % int64(len(f.keys))
	if f.keys[i] != key {
		f.keys[i], f.values[i] = key, 0
	}
	f.values[i] = max(f.values[i], v)
}

// get is the maximum over the keys in (key-window, key].
func (f *maxFilter) get(key, window int64) float64 {
	var best float64
	for i, k := range f.keys {
		if k <= key && key-k < window {
			best = max(best, f.values[i])
		}
	}
	return best
}
