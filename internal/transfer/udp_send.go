package transfer

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpdataplane"
	"github.com/jgoldverg/grover/internal/wire"
)

const (
	udpStartTimeout = 10 * time.Second
	udpDoneTimeout  = 2 * time.Minute // covers the receiver's final fsync
	udpResendEvery  = 250 * time.Millisecond
)

// udpExecutor sends one file as a UDP session, one socket per stream:
//
//  1. START (resent until READY) on stream 1's socket,
//  2. each stream sends chunks of the file, taken from a list the streams
//     share, from its own socket via udpdataplane,
//  3. START is resent on stream 1's socket until the receiver answers DONE
//     (file synced).
//
// The sockets are dialed for the file, or borrowed from a punched session's
// sockets, whose NAT entries are already open (punch.go).
//
// The receiver answers a repeated START for a finished session with DONE
// again, so a lost DONE costs one resend interval, not a failure.
type udpExecutor struct{}

func (udpExecutor) TransferFile(ctx context.Context, t *FileTask) error {
	chunks, err := newChunkList(t.Plan, int(t.Tuning.Parallelism))
	if err != nil {
		return err
	}
	defer chunks.Close()
	// No more streams than chunks, and one even for an empty file.
	ids := make([]uint32, max(1, min(int(t.Tuning.Parallelism), chunks.count())))
	for i := range ids {
		ids[i] = uint32(i + 1)
	}
	conns, release, err := t.Target.udpSockets(ctx, len(ids))
	if err != nil {
		return err
	}
	defer release()
	ctrl := conns[0]
	mtu := int(t.Tuning.UDPMTU)
	if mtu == 0 {
		mtu = t.Target.udpMTU(ctrl)
	}
	key := randomSessionKey()
	start, err := wire.UDPStartPacket{
		SessionKey: key, Token: t.Target.token, FileSize: t.Plan.Size, StreamIDs: ids,
		AckEveryPackets: t.Tuning.UDPAckEveryPackets, AckEveryMs: t.Tuning.UDPAckEveryMs,
		JobID: t.JobID, RouteID: t.RouteID, Destination: t.Destination, RelativePath: t.Plan.RelativePath,
	}.Encode()
	if err != nil {
		return err
	}
	if _, err := udpControl(ctx, ctrl, start, key, wire.UDPReady, udpStartTimeout); err != nil {
		return fmt.Errorf("udp start %s: %w", t.Plan.RelativePath, err)
	}

	var wg sync.WaitGroup
	errs := make([]error, len(ids))
	for i, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = sendUDPStream(ctx, t, conns[i], mtu, key, id, chunks)
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	confirming := time.Now()
	_, err = udpControl(ctx, ctrl, start, key, wire.UDPDone, udpDoneTimeout)
	t.Counters.Spent(metrics.Confirm, time.Since(confirming))
	if err != nil {
		return fmt.Errorf("udp finish %s: %w", t.Plan.RelativePath, err)
	}
	return nil
}

func sendUDPStream(ctx context.Context, t *FileTask, conn *net.UDPConn, mtu int, key, id uint32, chunks *chunkList) (err error) {
	// The stream's share is decided as it goes, so it has no fixed range.
	stream := t.Progress.StartStream(id, 0, 0)
	defer func() { stream.Done(err) }()
	if chunks.count() == 0 {
		return nil
	}
	setUDPBuffers(conn, t.Tuning.UDPSocketRead, t.Tuning.UDPSocketWrite)
	readsDisk := !IsSynthetic(t.Plan.SourcePath)
	source := countedChunks{chunks, func(n int) {
		if readsDisk {
			t.Counters.ObserveDiskRead(n)
		}
	}}
	_, err = udpdataplane.Send(ctx, udpdataplane.SendConfig{
		Transport:     udpdataplane.NewUDPConnTransport(conn),
		SessionKey:    key,
		StreamID:      id,
		MTU:           mtu,
		Collector:     t.Counters,
		FlowControl:   t.Tuning.UDPFlowControl,
		WindowPackets: int(t.Tuning.UDPWindowPackets),
		BatchPackets:  int(t.Tuning.UDPBatchPackets),
		GSOSegments:   int(t.Tuning.UDPGSOSegments),
		ZeroCopy:      udpdataplane.ParseZeroCopy(t.Tuning.UDPZeroCopy),
		// Progress means received, not merely sent.
		OnConfirmed: func(n int) { stream.Add(int64(n)) },
	}, source)
	return err
}

// Chunks are about a quarter of a stream's even share, so every stream takes
// several and a slow one leaves little behind, within these bounds.
const (
	minChunk = 1 << 20
	maxChunk = 64 << 20
)

// chunkList cuts a file into chunks that its streams take in turn.
type chunkList struct {
	plan  FilePlan
	size  int64
	chunk int64
	next  atomic.Int64 // index of the next chunk to hand out
	file  *os.File     // nil for synthetic sources; ReadAt is safe to share
}

func newChunkList(p FilePlan, streams int) (*chunkList, error) {
	size := int64(p.Size)
	c := &chunkList{plan: p, size: size, chunk: min(max(size/int64(4*max(streams, 1)), minChunk), maxChunk)}
	if size > 0 && !IsSynthetic(p.SourcePath) {
		f, err := os.Open(p.SourcePath)
		if err != nil {
			return nil, err
		}
		c.file = f
	}
	return c, nil
}

func (c *chunkList) count() int { return int((c.size + c.chunk - 1) / c.chunk) }

// Next hands out chunks in file order, to whichever stream asks first.
func (c *chunkList) Next() (uint64, io.Reader, error) {
	off := (c.next.Add(1) - 1) * c.chunk
	if off >= c.size {
		return 0, nil, io.EOF
	}
	n := min(c.chunk, c.size-off)
	if c.file == nil {
		return uint64(off), io.LimitReader(zeroReader{}, n), nil
	}
	return uint64(off), io.NewSectionReader(c.file, off, n), nil
}

func (c *chunkList) Close() error {
	if c.file == nil {
		return nil
	}
	return c.file.Close()
}

// countedChunks reports bytes read from each chunk.
type countedChunks struct {
	*chunkList
	onRead func(int)
}

func (c countedChunks) Next() (uint64, io.Reader, error) {
	off, r, err := c.chunkList.Next()
	if err != nil {
		return 0, nil, err
	}
	return off, &countingReader{r: r, onRead: c.onRead}, nil
}

// udpControl resends packet until a control reply of kind want (or DONE, which
// implies every earlier state) arrives for key. ERROR replies fail immediately.
func udpControl(ctx context.Context, conn *net.UDPConn, packet []byte, key uint32, want byte, timeout time.Duration) (byte, error) {
	defer conn.SetReadDeadline(time.Time{}) //nolint:errcheck
	deadline := time.Now().Add(timeout)
	buf := make([]byte, 64<<10)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, err := conn.Write(packet); err != nil {
			return 0, err
		}
		resend := time.Now().Add(udpResendEvery)
		for time.Now().Before(resend) {
			_ = conn.SetReadDeadline(resend)
			n, err := conn.Read(buf)
			if err != nil {
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					break
				}
				return 0, err // e.g. ICMP port unreachable surfaces as ECONNREFUSED
			}
			kind, k, ok := wire.PeekUDPControl(buf[:n])
			if !ok || k != key {
				continue // stale status/data replies
			}
			switch kind {
			case wire.UDPError:
				return kind, fmt.Errorf("%w: %s", wire.ErrRemote, wire.UDPErrorMessage(buf[:n]))
			case want, wire.UDPDone:
				return kind, nil
			}
		}
	}
	return 0, fmt.Errorf("no reply from %s within %s", conn.RemoteAddr(), timeout)
}

func setUDPBuffers(conn *net.UDPConn, read, write uint64) {
	if read > 0 {
		_ = conn.SetReadBuffer(int(read))
	}
	if write > 0 {
		_ = conn.SetWriteBuffer(int(write))
	}
}

func randomSessionKey() uint32 {
	var b [4]byte
	for {
		_, _ = rand.Read(b[:])
		if k := binary.BigEndian.Uint32(b[:]); k != 0 {
			return k
		}
	}
}
