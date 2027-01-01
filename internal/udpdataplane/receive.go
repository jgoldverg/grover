package udpdataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

const (
	defaultIdleTimeout = 30 * time.Second
	defaultLinger      = time.Second
	defaultRetireAfter = 30 * time.Second
	defaultAckPackets  = 32
	defaultAckEvery    = 5 * time.Millisecond
	receivePollEvery   = 250 * time.Millisecond
)

// ReceiveConfig describes one file arriving on one or more streams.
type ReceiveConfig struct {
	// Streams maps each stream id to the transport its packets arrive on.
	// Each stream is received by its own goroutine, so a file's streams use
	// separate cores. A transport carries only its own stream's packets.
	Streams      map[uint32]Transport
	SessionKey   uint32
	ExpectedSize uint64 // must be positive; empty files need no data plane
	Collector    *metrics.Counters

	// An ACK is sent after this many packets or this long, whichever is first.
	AckEveryPackets int
	AckEvery        time.Duration

	// IdleTimeout fails the receive when no data arrives on any stream for
	// this long.
	IdleTimeout time.Duration
	// OnComplete runs once every byte is written. The transfer layer uses it to
	// fsync and send DONE.
	OnComplete func() error
	// Linger keeps answering retransmissions after completion so the sender
	// sees its final ACK. Negative disables lingering.
	Linger time.Duration

	// Added delivers streams that join after Receive started: the sender
	// opened more streams mid-file. Nil means the streams are fixed.
	Added <-chan AddedStream
	// RetireAfter ends a stream's receiver once it has had no packets for
	// this long: the sender stopped it (it drained, so nothing of it is
	// outstanding) or gave up on it, which a sender does after 15 s without
	// ACKs. Retired is told its id, so later packets for it are dropped
	// rather than received as a new stream. Zero means 30 s; negative never.
	RetireAfter time.Duration
	Retired     func(id uint32)
	// Activity, when set, is the file's last-activity clock (unix
	// nanoseconds) that IdleTimeout runs from, so the caller can keep a
	// paused file alive; Receive also stamps it on every data packet.
	Activity *atomic.Int64
}

// AddedStream is a stream that joined a file mid-transfer.
type AddedStream struct {
	ID        uint32
	Transport Transport
}

// PacketLender is a Transport that hands over the buffer a packet arrived in
// instead of copying it. Receive returns each buffer with PutBuffer once the
// packet is handled.
type PacketLender interface {
	Transport
	// ReadOwned is ReadPacket without the copy: the packet is (*buf)[:n].
	ReadOwned() (buf *[]byte, n int, addr *net.UDPAddr, err error)
}

// receiveFile is what a file's stream receivers share. Each stream writes its
// own byte ranges, so they need nothing else.
type receiveFile struct {
	cfg      ReceiveConfig
	dst      io.WriterAt
	written  atomic.Uint64
	lastData *atomic.Int64 // unix nanoseconds, on any stream (or cfg.Activity)
	done     chan struct{} // closed once every byte is written
	finish   sync.Once
	failure  sync.Once
	err      error
	cancel   context.CancelFunc
}

func (f *receiveFile) isDone() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

// fail records the first error and stops the other streams.
func (f *receiveFile) fail(err error) {
	f.failure.Do(func() {
		f.err = err
		f.cancel()
	})
}

// receiver receives one stream.
type receiver struct {
	f         *receiveFile
	cfg       ReceiveConfig
	transport Transport
	lender    PacketLender // nil: copy each packet into buf
	buf       []byte
	st        *receiveStream
	ackBuf    []byte
	packet    udpwire.DataPacket
	completed bool // this stream wrote the file's last byte
}

type receiveStream struct {
	id       uint32
	remote   *net.UDPAddr // learned from the first packet; where ACKs go
	received *udpwire.SackTracker
	sacks    []udpwire.SackRange // reused
	sinceAck int                 // packets
	lastAck  time.Time

	highest uint32    // highest sequence received
	gaps    int       // holes last reported to the collector
	last    time.Time // last packet, or when the receiver started
}

func Receive(ctx context.Context, cfg ReceiveConfig, dst io.WriterAt) error {
	if len(cfg.Streams) == 0 || dst == nil || cfg.ExpectedSize == 0 {
		return errors.New("streams, destination, and expected size are required")
	}
	for id, tr := range cfg.Streams {
		if id == 0 || tr == nil {
			return errors.New("every stream needs a non-zero id and a transport")
		}
	}
	if cfg.AckEveryPackets <= 0 {
		cfg.AckEveryPackets = defaultAckPackets
	}
	if cfg.AckEvery <= 0 {
		cfg.AckEvery = defaultAckEvery
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.Linger == 0 {
		cfg.Linger = defaultLinger
	}
	if cfg.RetireAfter == 0 {
		cfg.RetireAfter = defaultRetireAfter
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	f := &receiveFile{cfg: cfg, dst: dst, done: make(chan struct{}), cancel: cancel, lastData: cfg.Activity}
	if f.lastData == nil {
		f.lastData = new(atomic.Int64)
	}
	f.lastData.Store(time.Now().UnixNano())
	var wg sync.WaitGroup
	start := func(id uint32, tr Transport) {
		r := newReceiver(f, id, tr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.run(ctx); err != nil {
				f.fail(err)
			}
		}()
	}
	for id, tr := range cfg.Streams {
		start(id, tr)
	}
	// Streams may all retire while the file is paused, so this loop, not
	// the stream receivers, decides when the file is over: written, failed,
	// or idle too long.
	idle := time.NewTicker(receivePollEvery)
	defer idle.Stop()
	for !f.isDone() && ctx.Err() == nil {
		select {
		case a := <-cfg.Added:
			if a.ID == 0 || a.Transport == nil {
				f.fail(errors.New("added stream needs a non-zero id and a transport"))
				continue
			}
			start(a.ID, a.Transport)
		case <-idle.C:
			if since := time.Since(time.Unix(0, f.lastData.Load())); since > cfg.IdleTimeout && !f.isDone() {
				f.fail(fmt.Errorf("udp receive idle for %s: received %d of %d bytes", since.Round(time.Second), f.written.Load(), cfg.ExpectedSize))
			}
		case <-f.done:
		case <-ctx.Done():
		}
	}
	wg.Wait()
	return f.err
}

func newReceiver(f *receiveFile, id uint32, tr Transport) *receiver {
	lender, _ := tr.(PacketLender)
	return &receiver{
		f: f, cfg: f.cfg, transport: tr, lender: lender,
		st:     &receiveStream{id: id, received: udpwire.NewSackTracker(), lastAck: time.Now(), last: time.Now()},
		ackBuf: make([]byte, udpwire.StatusHeaderLen+udpwire.MaxSackRanges*udpwire.SackBlockLen),
	}
}

// read returns the next datagram and, when lent, the buffer to give back.
func (r *receiver) read() ([]byte, *[]byte, *net.UDPAddr, error) {
	if r.lender != nil {
		owned, n, addr, err := r.lender.ReadOwned()
		if err != nil {
			return nil, nil, nil, err
		}
		return (*owned)[:n], owned, addr, nil
	}
	if r.buf == nil {
		r.buf = make([]byte, udpwire.MaxDatagram)
	}
	n, addr, err := r.transport.ReadPacket(r.buf)
	return r.buf[:n], nil, addr, err
}

// run receives this stream until the whole file is written, then answers
// retransmissions for a while. Streams that finish their ranges early keep
// acknowledging until the file is done.
func (r *receiver) run(ctx context.Context) error {
	defer r.transport.SetReadDeadline(time.Time{}) //nolint:errcheck
	defer func() { r.cfg.Collector.AddGaps(-r.st.gaps) }()
	for !r.f.isDone() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.transport.SetReadDeadline(r.nextDeadline(ctx)); err != nil {
			return err
		}
		p, owned, addr, err := r.read()
		switch {
		case err == nil:
			err := r.handle(p, addr)
			PutBuffer(owned)
			if err != nil {
				return err
			}
		case isTimeout(err):
			r.sendDueAcks()
			if r.cfg.RetireAfter > 0 && time.Since(r.st.last) > r.cfg.RetireAfter && !r.f.isDone() {
				if r.cfg.Retired != nil {
					r.cfg.Retired(r.st.id)
				}
				return nil // the file goes on without this stream
			}
		case errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF):
			if r.f.isDone() {
				return nil
			}
			return fmt.Errorf("udp receive incomplete: written=%d expected=%d", r.f.written.Load(), r.cfg.ExpectedSize)
		default:
			return err
		}
	}
	if r.st.remote != nil {
		r.sendAck(r.st)
	}
	if r.completed && r.cfg.OnComplete != nil {
		if err := r.cfg.OnComplete(); err != nil {
			return err
		}
	}
	r.linger(ctx)
	return nil
}

// decode parses a data packet of this stream, or returns nil.
func (r *receiver) decode(p []byte) *receiveStream {
	if _, err := r.packet.Decode(p); err != nil || r.packet.SessionID != r.cfg.SessionKey || r.packet.StreamID != r.st.id {
		return nil
	}
	return r.st
}

// handle processes one datagram.
func (r *receiver) handle(p []byte, addr *net.UDPAddr) error {
	st := r.decode(p)
	if st == nil {
		return nil
	}
	if st.remote == nil {
		st.remote = addr
	} else if addr != nil && (!addr.IP.Equal(st.remote.IP) || addr.Port != st.remote.Port) {
		return nil
	}
	now := time.Now()
	st.last = now
	r.f.lastData.Store(now.UnixNano())
	r.cfg.Collector.ObservePacketReceive()
	r.cfg.Collector.ObserveNetworkReceive(len(r.packet.Payload))

	seq := r.packet.Seq
	gap := seq > st.highest+1
	isNew := st.received.OnPacket(seq)
	r.observe(st, seq, isNew)

	if !isNew {
		return nil // already in the file
	}
	if err := r.store(r.packet.Offset, r.packet.Payload); err != nil {
		return err
	}
	if r.ackDue(st, gap) {
		r.sendAck(st)
	}
	return nil
}

func (r *receiver) store(offset uint64, payload []byte) error {
	if len(payload) == 0 || offset >= r.cfg.ExpectedSize {
		return nil
	}
	payload = payload[:min(uint64(len(payload)), r.cfg.ExpectedSize-offset)]
	n, err := r.f.dst.WriteAt(payload, int64(offset))
	total := r.f.written.Add(uint64(n))
	r.cfg.Collector.ObserveReceive(n)
	if err != nil {
		return fmt.Errorf("write payload at %d: %w", offset, err)
	}
	if total >= r.cfg.ExpectedSize {
		r.f.finish.Do(func() {
			r.completed = true
			close(r.f.done)
		})
	}
	return nil
}

func (r *receiver) observe(st *receiveStream, seq uint32, isNew bool) {
	switch {
	case !isNew:
		r.cfg.Collector.ObserveDuplicate()
	case seq < st.highest:
		r.cfg.Collector.ObserveOutOfOrder()
	default:
		st.highest = seq
	}
	if n := st.received.Gaps(); n != st.gaps {
		r.cfg.Collector.AddGaps(n - st.gaps)
		st.gaps = n
	}
}

// ackDue counts a new packet and decides whether to acknowledge right away.
func (r *receiver) ackDue(st *receiveStream, gap bool) bool {
	st.sinceAck++
	return gap || st.sinceAck >= r.cfg.AckEveryPackets || time.Since(st.lastAck) >= r.cfg.AckEvery
}

// sendDueAcks acknowledges the stream if it went quiet with packets
// unacknowledged.
func (r *receiver) sendDueAcks() {
	if st := r.st; st.remote != nil && st.sinceAck > 0 && time.Since(st.lastAck) >= r.cfg.AckEvery {
		r.sendAck(st)
	}
}

func (r *receiver) sendAck(st *receiveStream) {
	ack := udpwire.StatusPacket{SessionID: r.cfg.SessionKey, StreamID: st.id}
	ack.AckSeq, ack.Sacks = st.received.Snapshot(udpwire.MaxSackRanges, st.sacks)
	if n, err := ack.Encode(r.ackBuf); err == nil {
		_, _ = r.transport.WritePacket(r.ackBuf[:n], st.remote)
		r.cfg.Collector.ObserveAckOut(n)
	}
	st.sacks = ack.Sacks[:0]
	st.sinceAck, st.lastAck = 0, time.Now()
}

// nextDeadline is when the stream's next ACK is due if it stays quiet.
func (r *receiver) nextDeadline(ctx context.Context) time.Time {
	deadline := time.Now().Add(receivePollEvery)
	if due := r.st.lastAck.Add(r.cfg.AckEvery); r.st.sinceAck > 0 && due.Before(deadline) {
		deadline = due
	}
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	return deadline
}

// linger acknowledges retransmissions after completion, in case the sender
// missed its final ACK.
func (r *receiver) linger(ctx context.Context) {
	end := time.Now().Add(r.cfg.Linger)
	for time.Now().Before(end) && ctx.Err() == nil {
		_ = r.transport.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		p, owned, _, err := r.read()
		if isTimeout(err) {
			continue
		}
		if err != nil {
			return
		}
		if st := r.decode(p); st != nil && st.remote != nil {
			st.received.OnPacket(r.packet.Seq)
			r.sendAck(st)
		}
		PutBuffer(owned)
	}
}
