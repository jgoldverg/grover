package udpdataplane

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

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
		window: fixedWindow{packets: 100, size: 1 << 20}, ackBuf: make([]byte, 4096), lastFeedback: time.Now()}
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
	if got := s.missing(); !slices.Equal(got, []int{0, 1, 4}) { // 10, 11, 14; 16 may still arrive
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
	s := &sender{cfg: SendConfig{WindowPackets: 4096}}
	check := func(inflight, sincePoll int, want bool) {
		t.Helper()
		s.unacked.packets, s.sincePoll = make([]sentPacket, inflight), sincePoll
		if s.shouldPoll() != want {
			t.Errorf("inflight %d, since poll %d: want %v", inflight, sincePoll, want)
		}
	}
	check(0, ackPollEvery, false)
	check(1, 1, false)
	check(1, ackPollEvery, true)
	check(4096, 1, true)
}

func TestSendConfirmsEveryByte(t *testing.T) {
	tr := &scriptedTransport{acks: []udpwire.StatusPacket{{StreamID: 1, AckSeq: 1}}}
	confirmed := 0
	n, err := Send(context.Background(), SendConfig{Transport: tr, StreamID: 1, OnConfirmed: func(n int) { confirmed += n }}, strings.NewReader("payload"))
	if err != nil || n != 7 || confirmed != 7 || len(tr.writes) != 1 {
		t.Fatalf("sent %d confirmed %d writes %d: %v", n, confirmed, len(tr.writes), err)
	}
}

func TestAckCountsEachByteOnceWithOneRTT(t *testing.T) {
	at := time.Now()
	var u unacked
	for seq := uint32(1); seq <= 5; seq++ {
		u.add(sentPacket{seq: seq, payload: 100, sentAt: at.Add(-time.Second)})
	}
	observed, rtts := 0, 0
	ack := func(p udpwire.StatusPacket) int {
		return u.ack(&p, at, func(_ int, rtt time.Duration) {
			observed++
			if rtt > 0 {
				rtts++
			}
		})
	}
	first := udpwire.StatusPacket{AckSeq: 1, Sacks: []udpwire.SackRange{{Start: 4, End: 4}, {Start: 3, End: 4}}} // unsorted, overlapping
	if got := ack(first); got != 300 || u.bytes != 200 || observed != 3 || rtts != 1 {
		t.Fatalf("acked %d, left %d, observed %d, rtts %d", got, u.bytes, observed, rtts)
	}
	if got := ack(first); got != 0 || observed != 3 {
		t.Fatalf("a repeated ACK counted %d", got)
	}
	if got := ack(udpwire.StatusPacket{AckSeq: 5}); got != 200 || u.len() != 0 || u.bytes != 0 {
		t.Fatalf("final ACK: %d", got)
	}
}

func TestResentPacketsGiveNoRTT(t *testing.T) {
	var u unacked
	u.add(sentPacket{seq: 1, payload: 10, sentAt: time.Now().Add(-time.Second), resent: true})
	u.ack(&udpwire.StatusPacket{AckSeq: 1}, time.Now(), func(_ int, rtt time.Duration) {
		if rtt != 0 {
			t.Fatal("ambiguous RTT sample")
		}
	})
}

func TestWindows(t *testing.T) {
	fixed := newWindow(SendConfig{FlowControl: "fixed", WindowPackets: 10}, 100)
	if fixed.bytes() != 1000 || fixed.full(9, 999) || !fixed.full(10, 0) || !fixed.full(0, 1000) {
		t.Error("fixed window")
	}
	bbr := newWindow(SendConfig{FlowControl: " BBR ", WindowPackets: 10}, 100)
	if bbr.bytes() != bbrMinWindow || bbr.full(1000, 0) || !bbr.full(0, bbrMinWindow) {
		t.Error("bbr window")
	}
}
