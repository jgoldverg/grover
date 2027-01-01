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
	"slices"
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

// udpExecutor sends one file as a UDP session:
//
//  1. START (resent until READY) on the control socket, which is also the
//     socket of the first stream that uses it,
//  2. streams, one socket each, take pieces of the file from the file's
//     piece list (pieces.go) and send them via udpdataplane,
//  3. START is resent on the control socket until the receiver answers DONE
//     (file synced).
//
// The number of streams follows the job's parallelism while the file is in
// flight, and drops to 0 while the file is paused (concurrency lowered). A
// stream that is stopped sends nothing new from the next packet on: it gives
// the unsent rest of its piece back to the list, resends what it sent until
// all of it is acknowledged, and exits. A new stream always gets a stream id
// this file has not used, because the receiver tracks sequence numbers per id;
// the receiver creates a stream on its first packet (udp_recv.go). While no
// stream is sending, START is repeated every udpKeepAlive so the receiver
// does not time the file out.
//
// The sockets are dialed per stream, or borrowed from a punched session's
// sockets, whose NAT entries are already open (punch.go).
//
// The receiver answers a repeated START for a finished session with DONE
// again, so a lost DONE costs one resend interval, not a failure.
type udpExecutor struct{}

// Automatic UDP pieces are a quarter of each stream's share of what is left,
// within these bounds.
const (
	minChunk = 1 << 20
	maxChunk = 64 << 20

	udpKeepAlive = 5 * time.Second
)

func (udpExecutor) TransferFile(ctx context.Context, t *FileTask) error {
	src, err := openPieceSource(t.Plan)
	if err != nil {
		return err
	}
	defer src.Close()
	ctrlConns, releaseCtrl, err := t.Target.udpSockets(ctx, 1)
	if err != nil {
		return err
	}
	defer releaseCtrl()
	ctrl := ctrlConns[0]
	mtu := int(t.Tuning.UDPMTU)
	if mtu == 0 {
		mtu = t.Target.udpMTU(ctrl)
	}
	// The streams the file starts with; later ones join on their first packet.
	want, _ := t.parallelism()
	first := max(1, min(want, int((int64(t.Plan.Size)+minChunk-1)/minChunk)))
	ids := make([]uint32, first)
	for i := range ids {
		ids[i] = uint32(i + 1)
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
	if t.Plan.Size > 0 {
		f := &udpFile{t: t, src: src, pieces: &pieceList{size: int64(t.Plan.Size)}, ctrl: ctrl, ctrlFree: true,
			mtu: mtu, key: key, start: start, exited: make(chan *udpStream, 64)}
		if err := f.run(ctx); err != nil {
			return err
		}
	}
	confirming := time.Now()
	_, err = udpControl(ctx, ctrl, start, key, wire.UDPDone, udpDoneTimeout)
	t.Counters.Spent(metrics.Confirm, time.Since(confirming))
	if err != nil {
		return fmt.Errorf("udp finish %s: %w", t.Plan.RelativePath, err)
	}
	return nil
}

// udpFile is one file's streams. Only run's goroutine touches running,
// nextID and ctrlFree.
type udpFile struct {
	t        *FileTask
	src      pieceSource
	pieces   *pieceList
	ctrl     *net.UDPConn
	ctrlFree bool // no stream is using the control socket
	mtu      int
	key      uint32
	start    []byte // the START packet, repeated while paused
	running  []*udpStream
	nextID   uint32
	exited   chan *udpStream
	errMu    sync.Mutex
	err      error
}

type udpStream struct {
	id       uint32
	stop     atomic.Bool // send nothing new; give back the rest, drain, exit
	stopping bool        // run's view of stop
	ctrl     bool        // uses the control socket
	release  func()
}

func (f *udpFile) failed() error {
	f.errMu.Lock()
	defer f.errMu.Unlock()
	return f.err
}

func (f *udpFile) fail(err error) {
	f.errMu.Lock()
	defer f.errMu.Unlock()
	if f.err == nil {
		f.err = err
	}
}

// run keeps as many streams sending as the job's parallelism for this file,
// until every byte is acknowledged.
func (f *udpFile) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	keepAlive := time.NewTicker(udpKeepAlive)
	defer keepAlive.Stop()
	for {
		want, retuned := f.t.parallelism()
		active := 0
		for _, s := range f.running {
			if !s.stopping {
				active++
			}
		}
		for i := len(f.running) - 1; i >= 0 && active > want; i-- { // newest first
			if s := f.running[i]; !s.stopping {
				s.stopping = true
				s.stop.Store(true)
				active--
			}
		}
		for active < want && !f.pieces.empty() && f.failed() == nil && ctx.Err() == nil {
			if f.nextID >= udpMaxFileStreams {
				break // the receiver takes no more ids for this file
			}
			if err := f.startStream(ctx, cancel); err != nil {
				f.fail(err)
				cancel()
				break
			}
			active++
		}
		if len(f.running) == 0 {
			if want > 0 || f.pieces.empty() || f.failed() != nil || ctx.Err() != nil {
				break
			}
		}
		select {
		case s := <-f.exited:
			f.running = slices.DeleteFunc(f.running, func(x *udpStream) bool { return x == s })
			if s.ctrl {
				f.ctrlFree = true
			} else {
				s.release()
			}
		case <-retuned:
		case <-keepAlive.C:
			if len(f.running) == 0 { // paused: nothing else tells the receiver we are here
				_, _ = f.ctrl.Write(f.start)
			}
		case <-ctx.Done():
		}
	}
	if err := f.failed(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !f.pieces.empty() {
		return fmt.Errorf("udp %s: stopped with %d bytes unsent: no more stream ids for this file", f.t.Plan.RelativePath, f.pieces.left())
	}
	return nil
}

// startStream starts a stream with a new id on the control socket, if no
// stream uses it, or a socket of its own.
func (f *udpFile) startStream(ctx context.Context, cancel context.CancelFunc) error {
	f.nextID++
	s := &udpStream{id: f.nextID}
	conn := f.ctrl
	if f.ctrlFree {
		f.ctrlFree, s.ctrl = false, true
	} else {
		conns, release, err := f.t.Target.udpSockets(ctx, 1)
		if err != nil {
			return err
		}
		conn, s.release = conns[0], release
	}
	f.running = append(f.running, s)
	go func() {
		if err := f.send(ctx, s, conn); err != nil {
			f.fail(err)
			cancel() // the file has failed; stop the other streams
		}
		f.exited <- s
	}()
	return nil
}

func (f *udpFile) send(ctx context.Context, s *udpStream, conn *net.UDPConn) (err error) {
	t := f.t
	stream := t.Progress.StartStream(s.id, 0, 0) // its pieces are decided as it goes
	defer func() { stream.Done(err) }()
	setUDPBuffers(conn, t.Tuning.UDPSocketRead, t.Tuning.UDPSocketWrite)
	_, err = udpdataplane.Send(ctx, udpdataplane.SendConfig{
		Transport:     udpdataplane.NewUDPConnTransport(conn),
		SessionKey:    f.key,
		StreamID:      s.id,
		MTU:           f.mtu,
		Collector:     t.Counters,
		FlowControl:   t.Tuning.UDPFlowControl,
		WindowPackets: int(t.Tuning.UDPWindowPackets),
		BatchPackets:  int(t.Tuning.UDPBatchPackets),
		GSOSegments:   int(t.Tuning.UDPGSOSegments),
		ZeroCopy:      udpdataplane.ParseZeroCopy(t.Tuning.UDPZeroCopy),
		// Progress means received, not merely sent.
		OnConfirmed: func(n int) { stream.Add(int64(n)) },
	}, &streamPieces{f: f, stop: &s.stop})
	return err
}

// streamPieces is one stream's view of the file's pieces: none once the
// stream is stopped.
type streamPieces struct {
	f    *udpFile
	stop *atomic.Bool
}

func (p *streamPieces) Next() (uint64, io.Reader, error) {
	if p.stop.Load() {
		return 0, nil, io.EOF
	}
	f := p.f
	tun, streams, _ := f.t.current()
	r, ok := f.pieces.take(pieceSize(tun, f.pieces.left(), streams, minChunk, maxChunk))
	if !ok {
		return 0, nil, io.EOF
	}
	return uint64(r.offset), &piece{f: f, stop: p.stop, pos: r.offset, end: r.offset + r.length}, nil
}

// piece reads one piece for a stream. Once the stream is stopped it ends at
// the next read, and gives what it had not read back to the piece list:
// every byte read was sent and stays with the stream until acknowledged, and
// every byte not read goes to another stream.
type piece struct {
	f        *udpFile
	stop     *atomic.Bool
	pos, end int64
}

func (p *piece) Read(b []byte) (int, error) {
	if p.pos >= p.end {
		return 0, io.EOF
	}
	if p.stop.Load() { // one atomic load per packet
		p.f.pieces.giveBack(byteRange{p.pos, p.end - p.pos})
		p.pos = p.end
		return 0, io.EOF
	}
	n, err := p.f.src.ReadAt(b[:min(int64(len(b)), p.end-p.pos)], p.pos)
	p.pos += int64(n)
	if n > 0 && !p.f.src.synthetic() {
		p.f.t.Counters.ObserveDiskRead(n)
	}
	if errors.Is(err, io.EOF) && p.pos < p.end {
		err = fmt.Errorf("source file shrank at byte %d", p.pos)
	} else if errors.Is(err, io.EOF) {
		err = nil
	}
	return n, err
}

// pieceSource reads a file's bytes at any offset, from several streams.
type pieceSource interface {
	io.ReaderAt
	io.Closer
	synthetic() bool
}

func openPieceSource(p FilePlan) (pieceSource, error) {
	if p.Size == 0 || IsSynthetic(p.SourcePath) {
		return zeroSource{}, nil
	}
	f, err := os.Open(p.SourcePath)
	if err != nil {
		return nil, err
	}
	return fileSource{f}, nil
}

type fileSource struct{ *os.File }

func (fileSource) synthetic() bool { return false }

type zeroSource struct{}

func (zeroSource) ReadAt(b []byte, _ int64) (int, error) {
	clear(b)
	return len(b), nil
}
func (zeroSource) Close() error    { return nil }
func (zeroSource) synthetic() bool { return true }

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
