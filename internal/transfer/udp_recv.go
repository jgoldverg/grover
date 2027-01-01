package transfer

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/stun"
	"github.com/jgoldverg/grover/internal/tuning"
	"github.com/jgoldverg/grover/internal/udpdataplane"
	"github.com/jgoldverg/grover/internal/udpwire"
	"github.com/jgoldverg/grover/internal/wire"
)

const (
	udpStreamQueue    = 8192 // packets buffered per stream before drops
	udpReaders        = 8    // sockets (and reader goroutines) per data port, on Linux
	udpFinishedRetain = 5 * time.Minute
	// udpMaxFileStreams caps the stream ids one file may use, counting
	// retired ones, so packets with a guessed session key cannot make the
	// receiver start goroutines without end. A sender never reuses an id
	// within a file.
	udpMaxFileStreams = 1024
)

// udpEndpoint is a destination UDP socket. One goroutine reads the socket and
// routes datagrams by session key and stream to per-stream queues, each
// drained by its own goroutine, so a file's streams use separate cores and
// many files can be in flight at once. START packets create sessions; repeated STARTs are
// answered with the session's current state (READY, DONE, or ERROR).
type udpEndpoint struct {
	conns    []*net.UDPConn // share one port; the kernel spreads flows across them
	conn     *net.UDPConn   // conns[0], for control replies
	token    []byte
	recv     *receiver
	tuning   tuning.Tuning
	ctx      context.Context
	mu       sync.RWMutex // sessions and finished; readers only read sessions
	sessions map[uint32]*udpSession
	finished map[uint32]udpFinished
	stun     stun.Pending // replies to STUN requests sent from this port
}

// udpSession is one file's streams. The streams map is copied on every
// change (a stream joining or retiring, rare) and read without a lock on
// every packet. A nil queue marks a retired stream, whose packets are dropped.
type udpSession struct {
	streams  atomic.Pointer[map[uint32]chan udpPacket]
	dropped  atomic.Uint64
	ready    atomic.Bool  // the file is open and mapped; READY may be sent
	activity atomic.Int64 // unix nanoseconds of the last data or START

	mu        sync.Mutex
	added     chan udpdataplane.AddedStream // nil until receiving starts
	transport func(id uint32, ch chan udpPacket) udpdataplane.Transport
}

func newUDPSession(ids []uint32) *udpSession {
	s := &udpSession{}
	m := make(map[uint32]chan udpPacket, len(ids))
	for _, id := range ids {
		m[id] = make(chan udpPacket, udpStreamQueue)
	}
	s.streams.Store(&m)
	s.activity.Store(time.Now().UnixNano())
	return s
}

// queue is the stream's queue; ok is false for an id never seen.
func (s *udpSession) queue(id uint32) (ch chan udpPacket, ok bool) {
	ch, ok = (*s.streams.Load())[id]
	return ch, ok
}

// join creates a stream the sender opened mid-file, on its first packet. It
// returns nil (drop the packet) before receiving starts or past the cap.
func (s *udpSession) join(id uint32) chan udpPacket {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := *s.streams.Load()
	if ch, ok := old[id]; ok {
		return ch // joined meanwhile, or retired (nil)
	}
	if s.added == nil || id == 0 || len(old) >= udpMaxFileStreams {
		return nil
	}
	ch := make(chan udpPacket, udpStreamQueue)
	s.set(old, id, ch)
	s.added <- udpdataplane.AddedStream{ID: id, Transport: s.transport(id, ch)} // buffered for every id
	return ch
}

// retire drops the queue of a stream that went quiet, keeping its id so its
// stragglers are dropped instead of starting it again.
func (s *udpSession) retire(id uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.set(*s.streams.Load(), id, nil)
}

// set publishes a copy of old with id -> ch. The caller holds s.mu.
func (s *udpSession) set(old map[uint32]chan udpPacket, id uint32, ch chan udpPacket) {
	m := make(map[uint32]chan udpPacket, len(old)+1)
	for k, v := range old {
		m[k] = v
	}
	m[id] = ch
	s.streams.Store(&m)
}

type udpFinished struct {
	err string
	at  time.Time
}

// udpPacket is a datagram in a pooled buffer, (*buf)[:n]. Whoever holds it
// returns the buffer with udpdataplane.PutBuffer.
type udpPacket struct {
	buf  *[]byte
	n    int
	addr *net.UDPAddr
}

func newUDPEndpoint(ctx context.Context, conns []*net.UDPConn, token []byte, recv *receiver, t tuning.Tuning) *udpEndpoint {
	for _, c := range conns {
		setUDPBuffers(c, t.UDPSocketRead, t.UDPSocketWrite)
	}
	return &udpEndpoint{
		conns: conns, conn: conns[0], token: token, recv: recv, tuning: t, ctx: ctx,
		sessions: map[uint32]*udpSession{}, finished: map[uint32]udpFinished{},
	}
}

// serve reads every socket of the port, each with its own goroutine, until
// they are closed.
func (e *udpEndpoint) serve() {
	defer e.closeSessions()
	var wg sync.WaitGroup
	for _, c := range e.conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.read(c)
		}()
	}
	wg.Wait()
}

// read reads one socket until it is closed. Datagrams are read into pooled
// buffers, and a data packet's buffer goes to its stream's queue as is. The
// kernel sends a given flow (one sender stream) to one socket, so a stream's
// packets keep their order.
func (e *udpEndpoint) read(conn *net.UDPConn) {
	transport := udpdataplane.NewUDPConnTransport(conn)
	if runtime.GOOS == "linux" {
		batch := make([]udpdataplane.PacketBuffer, 64)
		bufs := make([]*[]byte, len(batch))
		for i := range bufs {
			bufs[i] = udpdataplane.GetBuffer()
		}
		for {
			for i := range batch {
				batch[i] = udpdataplane.PacketBuffer{Bytes: *bufs[i]}
			}
			n, err := transport.ReadBatch(batch)
			for i := 0; i < n; i++ {
				if batch[i].N > 0 && e.dispatch(bufs[i], batch[i].N, batch[i].Addr) {
					bufs[i] = udpdataplane.GetBuffer()
				}
			}
			if err != nil && n == 0 && !isTimeoutErr(err) {
				return
			}
		}
	}
	buf := udpdataplane.GetBuffer()
	for {
		n, addr, err := conn.ReadFromUDP(*buf)
		if err != nil {
			if isTimeoutErr(err) {
				continue
			}
			return
		}
		if e.dispatch(buf, n, addr) {
			buf = udpdataplane.GetBuffer()
		}
	}
}

// dispatch routes the datagram (*buf)[:n]. It reports whether a session took
// the buffer; otherwise the caller keeps it.
func (e *udpEndpoint) dispatch(buf *[]byte, n int, addr *net.UDPAddr) bool {
	p := (*buf)[:n]
	if udpwire.IsDataPacket(p) && len(p) >= 10 {
		key, stream := binary.BigEndian.Uint32(p[2:6]), binary.BigEndian.Uint32(p[6:10])
		e.mu.RLock()
		s := e.sessions[key]
		e.mu.RUnlock()
		if s == nil {
			return e.unknown(p)
		}
		ch, known := s.queue(stream)
		if !known {
			ch = s.join(stream)
		}
		if ch == nil {
			return e.unknown(p)
		}
		select {
		case ch <- udpPacket{buf: buf, n: n, addr: addr}:
			return true
		default:
			s.dropped.Add(1) // the sender will retransmit
			return false
		}
	}
	start, ok, err := wire.DecodeUDPStart(p)
	if !ok {
		if _, _, control := wire.PeekUDPControl(p); control {
			e.handleNAT(p, addr)
		}
		return false
	}
	if err != nil {
		e.reply(wire.UDPError, start.SessionKey, err.Error(), addr)
		return false
	}
	e.handleStart(start, addr)
	return false
}

// unknown handles a datagram that looks like data but belongs to no session.
// A STUN Binding success starts with the same two bytes as a data packet, so
// replies to e.discover end up here; known sessions never pay for the check.
func (e *udpEndpoint) unknown(p []byte) bool {
	if stun.Is(p) {
		e.stun.Deliver(p)
	}
	return false
}

func (e *udpEndpoint) handleStart(s wire.UDPStartPacket, addr *net.UDPAddr) {
	if !wire.TokenEqual(s.Token, e.token) {
		e.reply(wire.UDPError, s.SessionKey, "bad data token", addr)
		return
	}
	e.mu.Lock()
	if sess, active := e.sessions[s.SessionKey]; active {
		e.mu.Unlock()
		// A paused file's sender repeats START to keep it alive.
		sess.activity.Store(time.Now().UnixNano())
		// Still preparing: no answer, and the sender's next START gets one.
		if sess.ready.Load() {
			e.reply(wire.UDPReady, s.SessionKey, "", addr)
		}
		return
	}
	if f, ok := e.finished[s.SessionKey]; ok {
		e.mu.Unlock()
		if f.err != "" {
			e.reply(wire.UDPError, s.SessionKey, f.err, addr)
		} else {
			e.reply(wire.UDPDone, s.SessionKey, "", addr)
		}
		return
	}
	for k, f := range e.finished {
		if time.Since(f.at) > udpFinishedRetain {
			delete(e.finished, k)
		}
	}
	sess := newUDPSession(s.StreamIDs)
	e.sessions[s.SessionKey] = sess
	e.mu.Unlock()
	go e.receiveFile(s, addr, sess)
}

func (e *udpEndpoint) receiveFile(s wire.UDPStartPacket, ctrl *net.UDPAddr, sess *udpSession) {
	handle := e.recv.begin(receiveInfo{
		JobID: s.JobID, RouteID: s.RouteID, Destination: s.Destination, RelativePath: s.RelativePath,
		Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP, FileSize: s.FileSize, StreamID: 1, Length: s.FileSize,
	})
	handle.setQueue(sess, e.conn)
	err := e.receiveInto(s, ctrl, sess, handle)
	handle.Done(err)
	e.mu.Lock()
	delete(e.sessions, s.SessionKey)
	f := udpFinished{at: time.Now()}
	if err != nil {
		f.err = err.Error()
	}
	e.finished[s.SessionKey] = f
	e.mu.Unlock()
	if err != nil {
		slog.Warn("udp receive failed", "job_id", s.JobID, "path", s.RelativePath, "remote", ctrl.String(), "error", err)
		e.reply(wire.UDPError, s.SessionKey, err.Error(), ctrl)
	}
}

func (e *udpEndpoint) receiveInto(s wire.UDPStartPacket, ctrl *net.UDPAddr, sess *udpSession, handle *receiveHandle) error {
	f, err := openDestination(s.Destination, s.RelativePath, s.FileSize)
	if err != nil {
		return err
	}
	defer f.Close()
	// Streams write the file through a mapping where possible, so they do not
	// take turns on its write lock.
	var out io.WriterAt = f
	sync := f.Sync
	if file, ok := f.(*os.File); ok {
		switch m, err := mapFile(file, s.FileSize); {
		case err == nil:
			defer m.Close()
			out, sync = m, m.Sync
		case !errors.Is(err, errNoMap):
			return err
		}
	}
	sess.ready.Store(true)
	e.reply(wire.UDPReady, s.SessionKey, "", ctrl)
	complete := func() error {
		defer handle.s.clock.stop() // lingering afterwards is not work
		if err := timed(&handle.s.clock.sync, sync); err != nil {
			return err
		}
		e.mu.Lock()
		e.finished[s.SessionKey] = udpFinished{at: time.Now()}
		e.mu.Unlock()
		e.reply(wire.UDPDone, s.SessionKey, "", ctrl)
		return nil
	}
	if s.FileSize == 0 {
		return complete()
	}
	dst := &countingWriterAt{w: out, clock: &handle.s.clock, onWrite: handle.Add}
	t := e.tuning.Merge(tuning.Tuning{UDPAckEveryPackets: s.AckEveryPackets, UDPAckEveryMs: s.AckEveryMs})
	transport := func(id uint32, ch chan udpPacket) udpdataplane.Transport {
		handle.s.clock.goroutines.Add(1) // approximate once streams come and go
		// ACKs leave through the port's sockets in turn.
		return &chanTransport{ch: ch, conn: e.conns[int(id)%len(e.conns)], clock: &handle.s.clock}
	}
	sess.mu.Lock()
	start := *sess.streams.Load()
	streams := make(map[uint32]udpdataplane.Transport, len(start))
	for id, ch := range start {
		streams[id] = transport(id, ch)
	}
	sess.transport, sess.added = transport, make(chan udpdataplane.AddedStream, udpMaxFileStreams)
	sess.mu.Unlock()
	err = udpdataplane.Receive(e.ctx, udpdataplane.ReceiveConfig{
		Streams:         streams,
		Added:           sess.added,
		Retired:         sess.retire,
		Activity:        &sess.activity,
		SessionKey:      s.SessionKey,
		Collector:       handle.j.counters,
		ExpectedSize:    s.FileSize,
		AckEveryPackets: int(t.UDPAckEveryPackets),
		AckEvery:        t.UDPAckEvery(),
		OnComplete:      complete,
	}, dst)
	return err
}

func (e *udpEndpoint) reply(kind byte, key uint32, msg string, addr *net.UDPAddr) {
	if addr != nil {
		_, _ = e.conn.WriteToUDP(wire.EncodeUDPControl(kind, key, msg), addr)
	}
}

func (e *udpEndpoint) closeSessions() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for k, s := range e.sessions {
		s.mu.Lock()
		for _, ch := range *s.streams.Load() {
			if ch != nil {
				close(ch)
			}
		}
		s.mu.Unlock()
		delete(e.sessions, k)
	}
}

// chanTransport feeds one stream's datagrams to udpdataplane.Receive, lending
// it the buffers they arrived in, and writes replies through the shared
// socket.
type chanTransport struct {
	ch       chan udpPacket
	conn     *net.UDPConn
	deadline time.Time
	clock    *receiveClock
}

func (t *chanTransport) ReadOwned() (*[]byte, int, *net.UDPAddr, error) {
	p, err := t.next()
	return p.buf, p.n, p.addr, err
}

func (t *chanTransport) ReadPacket(buf []byte) (int, *net.UDPAddr, error) {
	p, err := t.next()
	if err != nil {
		return 0, nil, err
	}
	n := copy(buf, (*p.buf)[:p.n])
	udpdataplane.PutBuffer(p.buf)
	return n, p.addr, nil
}

func (t *chanTransport) next() (udpPacket, error) {
	// A passed deadline wins even when packets wait: due ACKs depend on it.
	if !t.deadline.IsZero() && time.Until(t.deadline) <= 0 {
		return udpPacket{}, os.ErrDeadlineExceeded
	}
	select { // a packet is usually waiting; only blocking counts as waiting
	case p, ok := <-t.ch:
		if !ok {
			return udpPacket{}, net.ErrClosed
		}
		return p, nil
	default:
	}
	blocked := time.Now()
	defer func() { t.clock.waited(time.Since(blocked)) }()
	var timeout <-chan time.Time
	if !t.deadline.IsZero() {
		d := time.Until(t.deadline)
		if d <= 0 {
			return udpPacket{}, os.ErrDeadlineExceeded
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case p, ok := <-t.ch:
		if !ok {
			return udpPacket{}, net.ErrClosed
		}
		return p, nil
	case <-timeout:
		return udpPacket{}, os.ErrDeadlineExceeded
	}
}

func (t *chanTransport) WritePacket(p []byte, to *net.UDPAddr) (int, error) {
	return t.conn.WriteToUDP(p, to)
}
func (t *chanTransport) SetReadDeadline(d time.Time) error { t.deadline = d; return nil }
func (t *chanTransport) SetWriteDeadline(time.Time) error  { return nil }

type countingWriterAt struct {
	w       io.WriterAt
	clock   *receiveClock
	onWrite func(int)
}

func (c *countingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	start := time.Now()
	n, err := c.w.WriteAt(p, off)
	c.clock.write.Add(int64(time.Since(start)))
	if n > 0 {
		c.onWrite(n)
	}
	return n, err
}

// errNoMap means a file cannot be written through a mapping here.
var errNoMap = errors.New("memory mapping unavailable")

func isTimeoutErr(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}
