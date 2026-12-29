package udpdataplane

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

// scriptedTransport records writes and answers reads from a queue, then times out.
type scriptedTransport struct {
	writes [][]byte
	acks   []udpwire.StatusPacket
	reads  int
}

func (t *scriptedTransport) WritePacket(p []byte, _ *net.UDPAddr) (int, error) {
	t.writes = append(t.writes, slices.Clone(p))
	return len(p), nil
}

func (t *scriptedTransport) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	if len(t.acks) == 0 {
		return 0, nil, timeoutErr{}
	}
	t.reads++
	n, err := t.acks[0].Encode(buf)
	t.acks = t.acks[1:]
	return n, nil, err
}
func (*scriptedTransport) SetReadDeadline(time.Time) error  { return nil }
func (*scriptedTransport) SetWriteDeadline(time.Time) error { return nil }

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

// newTestSender has packets in flight whose data is their sequence number.
func newTestSender(tr Transport, seqs ...uint32) *sender {
	s := &sender{cfg: SendConfig{Transport: tr, StreamID: 7, FeedbackTimeout: 20 * time.Millisecond},
		window: fixedWindow{size: 1 << 20}, ackBuf: make([]byte, 4096), lastFeedback: time.Now()}
	for _, seq := range seqs {
		s.unacked.add(sentPacket{seq: seq, payload: 100, data: []byte{byte(seq)}, sentAt: time.Now().Add(-time.Second)})
	}
	return s
}

func (s *sender) inFlight() (out []uint32) {
	for _, p := range s.unacked.packets {
		out = append(out, p.seq)
	}
	return out
}

func TestMissingIsOnlyHolesBelowTheLastRange(t *testing.T) {
	s := newTestSender(nil, 10, 11, 12, 13, 14, 15, 16)
	s.ack = udpwire.StatusPacket{AckSeq: 9, Sacks: []udpwire.SackRange{{Start: 12, End: 13}, {Start: 15, End: 15}}}
	s.unacked.ack(&s.ack) // as readAcks does before looking for holes
	var got []uint32
	for _, i := range s.missing() {
		got = append(got, s.unacked.packets[i].seq)
	}
	if !slices.Equal(got, []uint32{10, 11, 14}) { // 16 may still arrive
		t.Fatalf("got %v", got)
	}
}

func TestMissingAndOldestAreBounded(t *testing.T) {
	s := newTestSender(nil)
	for seq := uint32(1); seq <= 200; seq++ {
		s.unacked.add(sentPacket{seq: seq})
	}
	s.ack = udpwire.StatusPacket{Sacks: []udpwire.SackRange{{Start: 300, End: 300}}}
	if n := len(s.missing()); n != maxResendPerAck {
		t.Errorf("missing: %d", n)
	}
	if n := len(s.oldest()); n != maxResendPerTimeout {
		t.Errorf("oldest: %d", n)
	}
}

func TestResendSkipsRecentlySentPackets(t *testing.T) {
	tr := &scriptedTransport{}
	s := newTestSender(tr, 1, 2)
	s.unacked.packets[0].sentAt = time.Now()
	if err := s.resend(context.Background(), []int{0, 1}, false); err != nil {
		t.Fatal(err)
	}
	if len(tr.writes) != 1 || tr.writes[0][0] != 2 || !s.unacked.packets[1].resent || s.unacked.packets[0].resent {
		t.Fatalf("writes %v", tr.writes)
	}
}

func TestUntilProgressStopsAtTheFirstUsefulAck(t *testing.T) {
	tr := &scriptedTransport{acks: []udpwire.StatusPacket{{StreamID: 8, AckSeq: 2}, {StreamID: 7, AckSeq: 1}, {StreamID: 7, AckSeq: 2}}}
	s := newTestSender(tr, 1, 2)
	if err := s.readAcks(context.Background(), untilProgress); err != nil {
		t.Fatal(err)
	}
	if got := s.inFlight(); tr.reads != 2 || !slices.Equal(got, []uint32{2}) { // the first was another stream's
		t.Fatalf("reads=%d in flight %v", tr.reads, got)
	}
}

func TestSilence(t *testing.T) {
	tr := &scriptedTransport{}
	if err := newTestSender(tr, 1).readAcks(context.Background(), poll); err != nil || len(tr.writes) != 0 {
		t.Fatalf("polling must not resend or fail: %v", err)
	}
	if err := newTestSender(tr, 1).readAcks(context.Background(), untilDrained); err == nil || len(tr.writes) == 0 {
		t.Fatalf("waiting must resend, then fail: %d writes, %v", len(tr.writes), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tr = &scriptedTransport{}
	if err := newTestSender(tr, 1).readAcks(ctx, untilDrained); !errors.Is(err, context.Canceled) || len(tr.writes) != 0 {
		t.Fatalf("cancelled: %d writes, %v", len(tr.writes), err)
	}
}

func TestShouldPoll(t *testing.T) {
	const payload = 100
	s := &sender{payloadSize: payload, window: fixedWindow{size: 4096 * payload}, cfg: SendConfig{BatchPackets: defaultBatchPackets}}
	check := func(inflight, sincePoll int, want bool) {
		t.Helper()
		s.unacked.packets, s.unacked.bytes, s.sincePoll = make([]sentPacket, inflight), int64(inflight*payload), sincePoll
		if s.shouldPoll() != want {
			t.Errorf("inflight %d, since poll %d: want %v", inflight, sincePoll, want)
		}
	}
	check(0, ackPollEvery, false)
	check(1, 1, false)
	check(1, ackPollEvery, true)
	// Near a full window it no longer polls after every packet; the full
	// window itself is handled by waiting for an ACK.
	check(4096-1, 1, false)
}

func TestSendConfirmsEveryByte(t *testing.T) {
	tr := &scriptedTransport{acks: []udpwire.StatusPacket{{StreamID: 1, AckSeq: 1}}}
	confirmed := 0
	n, err := Send(context.Background(), SendConfig{Transport: tr, StreamID: 1, OnConfirmed: func(n int) { confirmed += n }}, OneChunk(0, strings.NewReader("payload")))
	if err != nil || n != 7 || confirmed != 7 || len(tr.writes) != 1 {
		t.Fatalf("sent %d confirmed %d writes %d: %v", n, confirmed, len(tr.writes), err)
	}
}

func TestAckReturnsBytesAndNewestPacket(t *testing.T) {
	at := time.Now()
	var u unacked
	for seq := uint32(1); seq <= 5; seq++ {
		u.add(sentPacket{seq: seq, payload: 100, sentAt: at.Add(time.Duration(seq) * time.Millisecond)})
	}
	first := udpwire.StatusPacket{AckSeq: 1, Sacks: []udpwire.SackRange{{Start: 4, End: 4}, {Start: 3, End: 4}}} // unsorted, overlapping
	bytes, newest, ok, lost := u.ack(&first)
	if bytes != 300 || u.bytes != 200 || !ok || newest.seq != 4 {
		t.Fatalf("acked %d, left %d, newest %d (%v)", bytes, u.bytes, newest.seq, ok)
	}
	// 2 is below the highest acknowledged sequence, so lost; 5 may be on its way.
	if len(lost) != 1 || lost[0].seq != 2 || u.lost != 100 || u.inflight() != 100 {
		t.Fatalf("lost %v, lost bytes %d, in flight %d", lost, u.lost, u.inflight())
	}
	if bytes, _, ok, lost := u.ack(&first); bytes != 0 || ok || len(lost) != 0 {
		t.Fatalf("a repeated ACK counted %d bytes, %d lost", bytes, len(lost))
	}
	if bytes, newest, _, _ := u.ack(&udpwire.StatusPacket{AckSeq: 5}); bytes != 200 || newest.seq != 5 || u.len() != 0 || u.bytes != 0 || u.lost != 0 {
		t.Fatalf("final ACK: %d, newest %d, lost bytes %d", bytes, newest.seq, u.lost)
	}
}

// recordingController is a fixed window that keeps every sample.
type recordingController struct {
	fixedWindow
	samples []ackSample
}

func (c *recordingController) onAck(s ackSample) { c.samples = append(c.samples, s) }

func TestOnAckSamplesRTTAndDeliveryRate(t *testing.T) {
	ctl := &recordingController{fixedWindow: fixedWindow{size: 1 << 20}}
	start := time.Now()
	s := &sender{window: ctl, cfg: SendConfig{Collector: new(metrics.Counters)}, delivered: 1000, deliveredAt: start}
	s.unacked.add(sentPacket{seq: 1, payload: 500, sentAt: start, delivered: 1000, deliveredAt: start, firstSentAt: start})
	s.unacked.add(sentPacket{seq: 2, payload: 500, sentAt: start, delivered: 1000, deliveredAt: start, firstSentAt: start})
	s.ack = udpwire.StatusPacket{AckSeq: 2}
	if got := s.onAck(start.Add(100 * time.Millisecond)); got != 1000 {
		t.Fatalf("acked %d", got)
	}
	if len(ctl.samples) != 1 {
		t.Fatalf("want one sample per ACK, got %d", len(ctl.samples))
	}
	got := ctl.samples[0]
	if got.acked != 1000 || got.rtt != 100*time.Millisecond || got.rate != 10000 || got.interval != 100*time.Millisecond ||
		got.delivered != 2000 || got.priorDelivered != 1000 || got.inflight != 0 {
		t.Fatalf("sample %+v", got)
	}
}

func TestResentPacketsGiveNoRTT(t *testing.T) {
	ctl := &recordingController{}
	s := &sender{window: ctl, cfg: SendConfig{Collector: new(metrics.Counters)}}
	s.unacked.add(sentPacket{seq: 1, payload: 10, sentAt: time.Now().Add(-time.Second), resent: true})
	s.ack = udpwire.StatusPacket{AckSeq: 1}
	s.onAck(time.Now())
	if len(ctl.samples) != 1 || ctl.samples[0].rtt != 0 || s.srtt != 0 {
		t.Fatalf("ambiguous RTT sample: %+v", ctl.samples)
	}
}

func TestFixedWindow(t *testing.T) {
	fixed := newController(SendConfig{FlowControl: "fixed", WindowPackets: 10}, 100)
	if fixed.bytes() != 1000 || fixed.full(999) || !fixed.full(1000) || fixed.pacingRate() != 0 {
		t.Error("fixed window")
	}
}
