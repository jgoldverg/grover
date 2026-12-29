package udpdataplane

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

const benchPayload = udpwire.MaxDatagram - udpwire.DataHeaderLen - 4

var benchAddr = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}

// replayTransport feeds n in-order packets to Receive without a network,
// copying each into the caller's buffer as a socket read does.
type replayTransport struct {
	stream uint32 // 0 means 1
	base   uint64 // file offset of the stream's first byte
	n, i   uint32
}

func (t *replayTransport) next(dst []byte) (int, error) {
	if t.i == t.n {
		// Like a quiet socket: other streams may still be arriving.
		time.Sleep(50 * time.Microsecond)
		return 0, timeoutErr{}
	}
	t.i++
	return udpwire.EncodeDataPacketInPlace(dst, 7, max(t.stream, 1), t.i, t.base+uint64(t.i-1)*benchPayload, benchPayload)
}

func (t *replayTransport) ReadPacket(p []byte) (int, *net.UDPAddr, error) {
	n, err := t.next(p)
	return n, benchAddr, err
}
func (t *replayTransport) WritePacket(p []byte, _ *net.UDPAddr) (int, error) { return len(p), nil }
func (t *replayTransport) SetReadDeadline(time.Time) error                   { return nil }
func (t *replayTransport) SetWriteDeadline(time.Time) error                  { return nil }

// lendingReplay is replayTransport handing out pooled buffers, as the
// groverd socket reader does.
type lendingReplay struct{ replayTransport }

func (t *lendingReplay) ReadOwned() (*[]byte, int, *net.UDPAddr, error) {
	buf := GetBuffer()
	n, err := t.next(*buf)
	if err != nil {
		PutBuffer(buf)
		return nil, 0, nil, err
	}
	return buf, n, benchAddr, nil
}

type discardAt struct{}

func (discardAt) WriteAt(p []byte, _ int64) (int, error) { return len(p), nil }

func benchReceive(b *testing.B, tr Transport) {
	b.ReportAllocs()
	b.SetBytes(benchPayload)
	err := Receive(context.Background(), ReceiveConfig{
		Streams: map[uint32]Transport{1: tr}, SessionKey: 7, Collector: new(metrics.Counters),
		ExpectedSize: uint64(b.N) * benchPayload, Linger: -1,
	}, discardAt{})
	if err != nil {
		b.Fatal(err)
	}
}

// BenchmarkReceivePacket is the receiver's cost per jumbo packet, copying
// each packet out of the transport.
func BenchmarkReceivePacket(b *testing.B) {
	benchReceive(b, &replayTransport{n: uint32(b.N)})
}

// BenchmarkReceiveLentPacket is the same, borrowing the buffer each packet
// arrived in.
func BenchmarkReceiveLentPacket(b *testing.B) {
	benchReceive(b, &lendingReplay{replayTransport{n: uint32(b.N)}})
}

// ackingSink discards data and acknowledges everything sent so far whenever
// the sender looks for ACKs.
type ackingSink struct {
	sent uint32
	ack  udpwire.StatusPacket
}

func (t *ackingSink) WritePacket(p []byte, _ *net.UDPAddr) (int, error) {
	t.sent++
	return len(p), nil
}

func (t *ackingSink) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	if t.ack.AckSeq == t.sent {
		return 0, nil, timeoutErr{}
	}
	t.ack = udpwire.StatusPacket{SessionID: 7, StreamID: 1, AckSeq: t.sent}
	n, err := t.ack.Encode(buf)
	return n, benchAddr, err
}
func (*ackingSink) SetReadDeadline(time.Time) error  { return nil }
func (*ackingSink) SetWriteDeadline(time.Time) error { return nil }

// zeros is an endless source that costs nothing to read.
type zeros struct{ left int64 }

func (z *zeros) Read(p []byte) (int, error) {
	if z.left <= 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), z.left))
	z.left -= int64(n)
	return n, nil
}

// BenchmarkSendPacket is the sender's cost per jumbo packet: read, encode,
// write, and retire it on acknowledgement.
func BenchmarkSendPacket(b *testing.B) {
	b.ReportAllocs()
	b.SetBytes(benchPayload)
	_, err := Send(context.Background(), SendConfig{Transport: &ackingSink{}, SessionKey: 7, StreamID: 1,
		MTU: udpwire.MaxDatagram, Collector: new(metrics.Counters)}, OneChunk(0, &zeros{left: int64(b.N) * benchPayload}))
	if err != nil {
		b.Fatal(err)
	}
}

// BenchmarkReceiveStreams is the wall-clock cost per packet when a file's
// packets arrive on 1, 4, or 8 streams, each received by its own goroutine.
// The per-packet time should fall as streams are added, up to the cores.
func BenchmarkReceiveStreams(b *testing.B) {
	for _, n := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("streams=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(benchPayload)
			per := (b.N + n - 1) / n
			streams := map[uint32]Transport{}
			for i := range n {
				streams[uint32(i+1)] = &lendingReplay{replayTransport{stream: uint32(i + 1),
					base: uint64(i*per) * benchPayload, n: uint32(per)}}
			}
			err := Receive(context.Background(), ReceiveConfig{Streams: streams, SessionKey: 7,
				Collector: new(metrics.Counters), ExpectedSize: uint64(n*per) * benchPayload, Linger: -1}, discardAt{})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}
