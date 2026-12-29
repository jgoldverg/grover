package udpdataplane

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const (
	writeTimeout    = 2 * time.Second
	enobufsInterval = 5 * time.Millisecond
)

// Transport is a UDP socket, or a share of one. remote is ignored by connected
// sockets.
type Transport interface {
	ReadPacket(buf []byte) (int, *net.UDPAddr, error)
	WritePacket(packet []byte, remote *net.UDPAddr) (int, error)
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

// batchWriter is a Transport that can write many packets in one system call.
type batchWriter interface {
	WriteBatch(packets [][]byte) (int, error)
}

// UDPConnTransport is a Transport over a UDP socket. It reuses its batch
// messages, so one goroutine may call ReadBatch and one WriteBatch, but not
// two the same.
type UDPConnTransport struct {
	*net.UDPConn
	reader, writer batchConn
	rmsgs, wmsgs   []ipv4.Message
	raw            syscall.RawConn // for PollPacket
	deadline       bool            // a read deadline is set
	sendFlags      int             // MSG_ZEROCOPY when zero-copy is on (Linux)
	offload                        //nolint:unused // per-OS state for GSO and zero-copy; used on Linux
}

func (t *UDPConnTransport) rawConn() (syscall.RawConn, error) {
	if t.raw == nil {
		raw, err := t.SyscallConn()
		if err != nil {
			return nil, err
		}
		t.raw = raw
	}
	return t.raw, nil
}

// SetReadDeadline records whether a deadline is set, so PollPacket can clear
// it only when needed.
func (t *UDPConnTransport) SetReadDeadline(d time.Time) error {
	t.deadline = !d.IsZero()
	return t.UDPConn.SetReadDeadline(d)
}

// batchConn is ipv4.PacketConn or ipv6.PacketConn; their Message types are
// the same.
type batchConn interface {
	ReadBatch(ms []ipv4.Message, flags int) (int, error)
	WriteBatch(ms []ipv4.Message, flags int) (int, error)
}

func NewUDPConnTransport(conn *net.UDPConn) *UDPConnTransport {
	return &UDPConnTransport{UDPConn: conn}
}

func (t *UDPConnTransport) batchConn(family net.Addr) batchConn {
	if isIPv6(family) {
		return ipv6.NewPacketConn(t.UDPConn)
	}
	return ipv4.NewPacketConn(t.UDPConn)
}

// messages returns n reusable messages of one buffer each.
func messages(msgs *[]ipv4.Message, n int) []ipv4.Message {
	if cap(*msgs) < n {
		*msgs = make([]ipv4.Message, n)
		for i := range *msgs {
			(*msgs)[i].Buffers = make([][]byte, 1)
		}
	}
	return (*msgs)[:n]
}

func (t *UDPConnTransport) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	return t.ReadFromUDP(buf)
}

func (t *UDPConnTransport) WritePacket(p []byte, remote *net.UDPAddr) (int, error) {
	if t.RemoteAddr() != nil {
		return t.Write(p)
	}
	return t.WriteToUDP(p, remote)
}

// WriteBatch writes packets to a connected socket and returns how many were
// written. Only Linux (sendmmsg) does better than one at a time.
func (t *UDPConnTransport) WriteBatch(packets [][]byte) (int, error) {
	if runtime.GOOS != "linux" {
		for i, p := range packets {
			if _, err := t.Write(p); err != nil {
				return i, err
			}
		}
		return len(packets), nil
	}
	if t.writer == nil {
		t.writer = t.batchConn(t.RemoteAddr())
	}
	msgs := messages(&t.wmsgs, len(packets))
	for i, p := range packets {
		// The socket is connected: no address, so no route lookup per packet.
		msgs[i].Buffers[0], msgs[i].Addr, msgs[i].N = p, nil, 0
	}
	n, err := t.writer.WriteBatch(msgs, t.sendFlags)
	for i := range msgs {
		msgs[i].Buffers[0] = nil // do not keep packets alive
	}
	t.drainOnNoBuffers(err)
	return n, err
}

// PacketBuffer is one slot of a batch read.
type PacketBuffer struct {
	Bytes []byte
	N     int
	Addr  *net.UDPAddr
}

// ReadBatch waits for packets and returns how many slots it filled. Only Linux
// (recvmmsg) fills more than one.
func (t *UDPConnTransport) ReadBatch(slots []PacketBuffer) (int, error) {
	if runtime.GOOS != "linux" {
		n, addr, err := t.ReadFromUDP(slots[0].Bytes)
		if err != nil {
			return 0, err
		}
		slots[0].N, slots[0].Addr = n, addr
		return 1, nil
	}
	if t.reader == nil {
		t.reader = t.batchConn(t.LocalAddr())
	}
	msgs := messages(&t.rmsgs, len(slots))
	for i := range slots {
		msgs[i].Buffers[0], msgs[i].Addr, msgs[i].N = slots[i].Bytes, nil, 0
	}
	n, err := t.reader.ReadBatch(msgs, 0)
	for i := 0; i < n; i++ {
		slots[i].N = msgs[i].N
		slots[i].Addr, _ = msgs[i].Addr.(*net.UDPAddr)
	}
	for i := range msgs {
		msgs[i].Buffers[0] = nil
	}
	return max(n, 0), err
}

func isIPv6(a net.Addr) bool {
	u, ok := a.(*net.UDPAddr)
	return ok && u != nil && u.IP.To4() == nil
}

// writePackets writes packets in order, waiting when the kernel has no buffer
// space.
func writePackets(ctx context.Context, t Transport, packets [][]byte) error {
	batch, canBatch := t.(batchWriter)
	for len(packets) > 0 {
		deadline, ok := ctx.Deadline()
		if !ok {
			deadline = time.Now().Add(writeTimeout)
		}
		if err := t.SetWriteDeadline(deadline); err != nil {
			return err
		}
		n, err := 1, error(nil)
		if canBatch && len(packets) > 1 {
			n, err = batch.WriteBatch(packets)
			n = max(n, 0)
		} else if _, err = t.WritePacket(packets[0], nil); err != nil {
			n = 0
		}
		packets = packets[n:]
		switch {
		case errors.Is(err, syscall.ENOBUFS):
			slog.Debug("udp write hit ENOBUFS, backing off", "error", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(enobufsInterval):
			}
		case err != nil:
			return err
		case n == 0:
			return io.ErrNoProgress
		}
	}
	return nil
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
