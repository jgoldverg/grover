package udpdataplane

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

// replayTransport feeds n in-order packets to Receive without a network.
type replayTransport struct {
	buf  []byte
	n, i uint32
	size int
}

func (t *replayTransport) ReadPacket(p []byte) (int, *net.UDPAddr, error) {
	if t.i == t.n {
		return 0, nil, io.EOF
	}
	t.i++
	m, err := udpwire.EncodeDataPacketInPlace(t.buf, 7, 1, t.i, uint64(t.i-1)*uint64(t.size), t.size)
	return copy(p, t.buf[:m]), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, err
}
func (t *replayTransport) WritePacket(p []byte, _ *net.UDPAddr) (int, error) { return len(p), nil }
func (t *replayTransport) SetReadDeadline(time.Time) error                   { return nil }
func (t *replayTransport) SetWriteDeadline(time.Time) error                  { return nil }

type discardAt struct{}

func (discardAt) WriteAt(p []byte, _ int64) (int, error) { return len(p), nil }

// BenchmarkReceivePacket is the receiver's cost per jumbo packet.
func BenchmarkReceivePacket(b *testing.B) {
	for _, flush := range []uint64{0, 1 << 20} {
		name := "direct"
		if flush > 0 {
			name = "coalesce1MiB"
		}
		b.Run(name, func(b *testing.B) {
			const size = 8942
			tr := &replayTransport{buf: make([]byte, size+64), n: uint32(b.N), size: size}
			_, err := Receive(context.Background(), ReceiveConfig{
				Transport: tr, SessionKey: 7, StreamIDs: []uint32{1}, Collector: new(metrics.Counters),
				ExpectedSize: uint64(b.N) * size, WriteFlushBytes: flush, Linger: -1,
			}, discardAt{})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}
