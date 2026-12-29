//go:build linux || darwin

package udpdataplane

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

// connectedPair is a sender socket connected to a peer that plays the
// receiver.
func connectedPair(t *testing.T) (*UDPConnTransport, *net.UDPConn) {
	t.Helper()
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	conn, err := net.DialUDP("udp", nil, peer.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return NewUDPConnTransport(conn), peer
}

func sendAck(t *testing.T, peer *net.UDPConn, to net.Addr, ack udpwire.StatusPacket) {
	t.Helper()
	buf := make([]byte, 4096)
	n, err := ack.Encode(buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.WriteTo(buf[:n], to); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // let it reach the socket
}

// The bug PollPacket fixes: Go fails a read whose deadline has passed
// without trying it, even with an ACK waiting.
func TestPollPacketTakesWhatADeadlineOfNowCannot(t *testing.T) {
	tr, peer := connectedPair(t)
	buf := make([]byte, 4096)
	if _, err := tr.PollPacket(buf); !isTimeout(err) {
		t.Fatalf("nothing waiting: got %v, want a timeout", err)
	}
	sendAck(t, peer, tr.LocalAddr(), udpwire.StatusPacket{StreamID: 1, AckSeq: 5})

	_ = tr.SetReadDeadline(time.Now())
	if _, _, err := tr.ReadPacket(buf); err == nil || !os.IsTimeout(err) {
		t.Fatalf("a deadline of now read the waiting ACK (%v); the bug is gone?", err)
	}
	n, err := tr.PollPacket(buf) // despite the expired deadline
	if err != nil {
		t.Fatal(err)
	}
	var got udpwire.StatusPacket
	if _, err := got.Decode(buf[:n]); err != nil || got.AckSeq != 5 {
		t.Fatalf("polled %+v, %v", got, err)
	}
	if _, err := tr.PollPacket(buf); !isTimeout(err) {
		t.Fatalf("drained: got %v, want a timeout", err)
	}
}

// Between windows the sender polls for ACKs; a waiting ACK is now applied.
func TestPollingAppliesWaitingAcks(t *testing.T) {
	tr, peer := connectedPair(t)
	s := &sender{cfg: SendConfig{Transport: tr, StreamID: 1, Collector: new(metrics.Counters), FeedbackTimeout: time.Second},
		window: fixedWindow{size: 1 << 20}, ackBuf: make([]byte, 4096), lastFeedback: time.Now()}
	for seq := uint32(1); seq <= 3; seq++ {
		s.unacked.add(sentPacket{seq: seq, payload: 100, sentAt: time.Now()})
	}
	sendAck(t, peer, tr.LocalAddr(), udpwire.StatusPacket{StreamID: 1, AckSeq: 3})
	start := time.Now()
	if err := s.readAcks(context.Background(), poll); err != nil {
		t.Fatal(err)
	}
	if s.unacked.len() != 0 {
		t.Fatalf("%d packets still unacked after polling", s.unacked.len())
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("polling waited %v", d)
	}
}
