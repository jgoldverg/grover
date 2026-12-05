package udpdataplane

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/udpwire"
)

type queuedDatagramTransport struct {
	packets [][]byte
	addr    *net.UDPAddr
	writes  [][]byte
}

func (t *queuedDatagramTransport) WritePacket(packet []byte, _ *net.UDPAddr) (int, error) {
	t.writes = append(t.writes, append([]byte(nil), packet...))
	return len(packet), nil
}

func (t *queuedDatagramTransport) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	if len(t.packets) == 0 {
		return 0, nil, io.EOF
	}
	packet := t.packets[0]
	t.packets = t.packets[1:]
	return copy(buf, packet), t.addr, nil
}

func (t *queuedDatagramTransport) SetReadDeadline(time.Time) error {
	return nil
}

func (t *queuedDatagramTransport) SetWriteDeadline(time.Time) error {
	return nil
}

func TestReceiveReturnsIncompleteErrorOnEarlyClose(t *testing.T) {
	packet := encodeTestDataPacket(t, 77, 1, 1, 0, []byte("hello"))
	transport := &queuedDatagramTransport{
		packets: [][]byte{packet},
		addr:    &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000},
	}
	dst := newRecordingWriterAt()

	n, err := Receive(context.Background(), ReceiveConfig{
		Transport:       transport,
		SessionKey:      77,
		StreamIDs:       []uint32{1},
		ExpectedSize:    10,
		AckEveryPackets: 1,
	}, dst)
	if err == nil || !strings.Contains(err.Error(), "udp receive incomplete") {
		t.Fatalf("error = %v, want incomplete receive", err)
	}
	if n != 5 {
		t.Fatalf("received bytes = %d, want 5", n)
	}
}

func TestReceiveCompletesWhenExpectedBytesAreDurable(t *testing.T) {
	packet := encodeTestDataPacket(t, 77, 1, 1, 0, []byte("hello"))
	transport := &queuedDatagramTransport{
		packets: [][]byte{packet},
		addr:    &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000},
	}
	dst := newRecordingWriterAt()

	n, err := Receive(context.Background(), ReceiveConfig{
		Transport:       transport,
		SessionKey:      77,
		StreamIDs:       []uint32{1},
		ExpectedSize:    5,
		AckEveryPackets: 1,
	}, dst)
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("received bytes = %d, want 5", n)
	}
	if len(transport.writes) == 0 {
		t.Fatal("expected final status ack")
	}
}

func encodeTestDataPacket(t *testing.T, sessionKey, streamID, seq uint32, offset uint64, payload []byte) []byte {
	t.Helper()
	buf := make([]byte, udpwire.DataHeaderLen+len(payload)+4)
	copy(buf[udpwire.DataHeaderLen:], payload)
	n, err := udpwire.EncodeDataPacketInPlace(buf, sessionKey, streamID, seq, offset, len(payload))
	if err != nil {
		t.Fatal(err)
	}
	return buf[:n]
}

func ackReceiver(everyPackets int, every time.Duration) (*receiver, *receiveStream, *queuedDatagramTransport) {
	tr := &queuedDatagramTransport{}
	st := &receiveStream{id: 1, remote: &net.UDPAddr{}, received: udpwire.NewSackTracker(), lastAck: time.Now()}
	r := &receiver{cfg: ReceiveConfig{Transport: tr, AckEveryPackets: everyPackets, AckEvery: every},
		streams: map[uint32]*receiveStream{1: st}, ackBuf: make([]byte, 4096)}
	return r, st, tr
}

func TestAckAfterPacketCount(t *testing.T) {
	r, st, _ := ackReceiver(3, time.Hour)
	for i := 1; i <= 3; i++ {
		if due := r.ackDue(st, false); due != (i == 3) {
			t.Fatalf("packet %d: due=%v", i, due)
		}
	}
	r.sendAck(st)
	if r.ackDue(st, false) {
		t.Fatal("the count should restart after an ACK")
	}
}

func TestAckAfterTimeOrGap(t *testing.T) {
	r, st, _ := ackReceiver(100, time.Minute)
	if r.ackDue(st, false) {
		t.Fatal("too early")
	}
	if !r.ackDue(st, true) {
		t.Fatal("a gap is acknowledged immediately")
	}
	st.lastAck = time.Now().Add(-2 * time.Minute)
	if !r.ackDue(st, false) {
		t.Fatal("overdue")
	}
}

func TestQuietStreamIsAcknowledged(t *testing.T) {
	r, st, tr := ackReceiver(100, time.Minute)
	st.lastAck = time.Now().Add(-2 * time.Minute)
	if r.sendDueAcks(); len(tr.writes) != 0 {
		t.Fatal("nothing to acknowledge yet")
	}
	st.sinceAck = 1
	if d := r.nextDeadline(context.Background()); d.After(time.Now()) {
		t.Fatal("the read should time out at once")
	}
	r.sendDueAcks()
	r.sendDueAcks()
	if len(tr.writes) != 1 {
		t.Fatalf("sent %d ACKs, want 1", len(tr.writes))
	}
}
