package udpdataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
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

	err := Receive(context.Background(), ReceiveConfig{
		Streams:         map[uint32]Transport{1: transport},
		SessionKey:      77,
		ExpectedSize:    10,
		AckEveryPackets: 1,
	}, dst)
	if err == nil || !strings.Contains(err.Error(), "udp receive incomplete") {
		t.Fatalf("error = %v, want incomplete receive", err)
	}
}

func TestReceiveCompletesWhenExpectedBytesAreDurable(t *testing.T) {
	packet := encodeTestDataPacket(t, 77, 1, 1, 0, []byte("hello"))
	transport := &queuedDatagramTransport{
		packets: [][]byte{packet},
		addr:    &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000},
	}
	dst := newRecordingWriterAt()

	err := Receive(context.Background(), ReceiveConfig{
		Streams:         map[uint32]Transport{1: transport},
		SessionKey:      77,
		ExpectedSize:    5,
		AckEveryPackets: 1,
	}, dst)
	if err != nil {
		t.Fatal(err)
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
	r := &receiver{
		cfg:       ReceiveConfig{AckEveryPackets: everyPackets, AckEvery: every},
		transport: tr, st: st, ackBuf: make([]byte, 4096),
	}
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

// recordingWriterAt keeps every write so tests can check what reached the
// file. Stream goroutines write concurrently.
type recordingWriterAt struct {
	mu     sync.Mutex
	writes []recordedWrite
	err    error
}

type recordedWrite struct {
	offset uint64
	data   string
}

func newRecordingWriterAt() *recordingWriterAt { return &recordingWriterAt{} }

func (w *recordingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return 0, w.err
	}
	w.writes = append(w.writes, recordedWrite{offset: uint64(off), data: string(p)})
	return len(p), nil
}

// file rebuilds the destination from the recorded writes.
func (w *recordingWriterAt) file(size int) string {
	b := make([]byte, size)
	for _, wr := range w.writes {
		copy(b[wr.offset:], wr.data)
	}
	return string(b)
}

func receivePackets(t *testing.T, size uint64, dst io.WriterAt, packets ...[]byte) error {
	t.Helper()
	return Receive(context.Background(), ReceiveConfig{
		Streams: map[uint32]Transport{1: &queuedDatagramTransport{packets: packets,
			addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000}}},
		SessionKey: 77, ExpectedSize: size, Linger: -1,
	}, dst)
}

// A duplicate must not be written or counted again: counting it would let the
// receiver finish while a hole is still open.
func TestReceiveWritesEachPacketOnceInAnyOrder(t *testing.T) {
	dst := newRecordingWriterAt()
	err := receivePackets(t, 15, dst,
		encodeTestDataPacket(t, 77, 1, 3, 10, []byte("ccccc")),
		encodeTestDataPacket(t, 77, 1, 1, 0, []byte("aaaaa")),
		encodeTestDataPacket(t, 77, 1, 1, 0, []byte("aaaaa")),  // duplicate
		encodeTestDataPacket(t, 77, 1, 3, 10, []byte("ccccc")), // duplicate
		encodeTestDataPacket(t, 77, 1, 2, 5, []byte("bbbbb")),
	)
	if err != nil {
		t.Fatal(err)
	}
	if got := dst.file(15); got != "aaaaabbbbbccccc" {
		t.Fatalf("file = %q", got)
	}
	if len(dst.writes) != 3 {
		t.Fatalf("%d writes, want 3 (duplicates skipped)", len(dst.writes))
	}
}

func TestReceiveDuplicatesDoNotCompleteAFileWithAHole(t *testing.T) {
	dst := newRecordingWriterAt()
	err := receivePackets(t, 10, dst,
		encodeTestDataPacket(t, 77, 1, 1, 0, []byte("aaaaa")),
		encodeTestDataPacket(t, 77, 1, 1, 0, []byte("aaaaa")),
	)
	if err == nil || !strings.Contains(err.Error(), "udp receive incomplete") {
		t.Fatalf("error = %v, want incomplete receive", err)
	}
}

// An offset past the end must not write past the end: ExpectedSize-offset
// would wrap around in uint64.
func TestReceiveIgnoresDataPastTheEnd(t *testing.T) {
	dst := newRecordingWriterAt()
	err := receivePackets(t, 5, dst,
		encodeTestDataPacket(t, 77, 1, 1, 100, []byte("zzzzz")),
		encodeTestDataPacket(t, 77, 1, 2, 3, []byte("bbbbb")), // runs past the end: trimmed
		encodeTestDataPacket(t, 77, 1, 3, 0, []byte("aaa")),
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range dst.writes {
		if w.offset+uint64(len(w.data)) > 5 {
			t.Fatalf("wrote [%d,%d) past the 5-byte file", w.offset, w.offset+uint64(len(w.data)))
		}
	}
	if got := dst.file(5); got != "aaabb" {
		t.Fatalf("file = %q", got)
	}
}

func TestReceiveReturnsWriteErrors(t *testing.T) {
	dst := &recordingWriterAt{err: errors.New("disk full")}
	err := receivePackets(t, 5, dst, encodeTestDataPacket(t, 77, 1, 1, 0, []byte("aaaaa")))
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("error = %v, want the write error", err)
	}
}

// quietTransport replays one stream's packets, then times out like a socket
// with nothing to read.
type quietTransport struct {
	packets [][]byte
	addr    *net.UDPAddr
}

func (t *quietTransport) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	if len(t.packets) == 0 {
		time.Sleep(time.Millisecond)
		return 0, nil, timeoutErr{}
	}
	p := t.packets[0]
	t.packets = t.packets[1:]
	return copy(buf, p), t.addr, nil
}
func (t *quietTransport) WritePacket(p []byte, _ *net.UDPAddr) (int, error) { return len(p), nil }
func (t *quietTransport) SetReadDeadline(time.Time) error                   { return nil }
func (t *quietTransport) SetWriteDeadline(time.Time) error                  { return nil }

// Each stream is received by its own goroutine and writes its own range. The
// file completes once, when the last byte from any stream lands, and a stream
// that finished early neither fails nor completes the file.
func TestReceiveStreamsInParallel(t *testing.T) {
	const streams, perStream, chunk = 4, 3, 4
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000}
	transports := map[uint32]Transport{}
	want := make([]byte, 0, streams*perStream*chunk)
	for id := uint32(1); id <= streams; id++ {
		tr := &quietTransport{addr: addr}
		for seq := uint32(1); seq <= perStream; seq++ {
			offset := uint64(((id-1)*perStream + seq - 1) * chunk)
			payload := []byte(fmt.Sprintf("%d.%d.", id, seq))[:chunk]
			// Stream 1 finishes first; the others arrive in reverse order.
			pkt := encodeTestDataPacket(t, 77, id, seq, offset, payload)
			if id == 1 {
				tr.packets = append(tr.packets, pkt)
			} else {
				tr.packets = append([][]byte{pkt}, tr.packets...)
			}
		}
		transports[id] = tr
	}
	for id := uint32(1); id <= streams; id++ {
		for seq := uint32(1); seq <= perStream; seq++ {
			want = append(want, []byte(fmt.Sprintf("%d.%d.", id, seq))[:chunk]...)
		}
	}
	dst := newRecordingWriterAt()
	var completions atomic.Int32
	err := Receive(context.Background(), ReceiveConfig{
		Streams: transports, SessionKey: 77, ExpectedSize: uint64(len(want)), Linger: -1,
		OnComplete: func() error { completions.Add(1); return nil },
	}, dst)
	if err != nil {
		t.Fatal(err)
	}
	if completions.Load() != 1 {
		t.Fatalf("OnComplete ran %d times", completions.Load())
	}
	if len(dst.writes) != streams*perStream || dst.file(len(want)) != string(want) {
		t.Fatalf("%d writes, file %q, want %q", len(dst.writes), dst.file(len(want)), want)
	}
}

// One stream's write error fails the file and stops the others, which would
// otherwise wait for data forever.
func TestReceiveStreamErrorStopsTheOthers(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9000}
	dst := newRecordingWriterAt()
	dst.err = errors.New("disk full")
	done := make(chan error, 1)
	go func() {
		done <- Receive(context.Background(), ReceiveConfig{
			Streams: map[uint32]Transport{
				1: &quietTransport{addr: addr, packets: [][]byte{encodeTestDataPacket(t, 77, 1, 1, 0, []byte("ab"))}},
				2: &quietTransport{addr: addr}, // never sends
			},
			SessionKey: 77, ExpectedSize: 4, Linger: -1,
		}, dst)
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Fatalf("got %v, want the write error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the quiet stream kept the receive running")
	}
}
