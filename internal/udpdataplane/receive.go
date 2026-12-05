package udpdataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

const (
	defaultIdleTimeout = 30 * time.Second
	defaultLinger      = time.Second
	defaultAckPackets  = 32
	defaultAckEvery    = 5 * time.Millisecond
	receivePollEvery   = 250 * time.Millisecond
	maxDatagram        = 64 << 10
)

// ReceiveConfig describes one file arriving on one or more streams.
type ReceiveConfig struct {
	Transport    Transport
	SessionKey   uint32
	StreamIDs    []uint32
	ExpectedSize uint64 // must be positive; empty files need no data plane
	Collector    *metrics.Counters

	// An ACK is sent after this many packets or this long, whichever is first.
	AckEveryPackets int
	AckEvery        time.Duration

	// WriteFlushBytes joins packets into writes of this size; zero writes each
	// packet directly.
	WriteFlushBytes uint64

	// IdleTimeout fails the receive when no data arrives for this long.
	IdleTimeout time.Duration
	// OnComplete runs once every byte is written. The transfer layer uses it to
	// fsync and send DONE.
	OnComplete func() error
	// Linger keeps answering retransmissions after completion so the sender
	// sees its final ACK. Negative disables lingering.
	Linger time.Duration
}

type receiver struct {
	cfg      ReceiveConfig
	streams  map[uint32]*receiveStream
	writer   *fileWriter
	ackBuf   []byte
	packet   udpwire.DataPacket
	lastData time.Time
}

type receiveStream struct {
	id       uint32
	remote   *net.UDPAddr // learned from the first packet; where ACKs go
	received *udpwire.SackTracker
	sacks    []udpwire.SackRange // reused
	sinceAck int                 // packets
	lastAck  time.Time

	highest uint32 // highest sequence received
	gaps    int    // holes last reported to the collector
}

// Receive writes a file's payload into dst, acknowledging each stream. It
// returns the bytes written.
func Receive(ctx context.Context, cfg ReceiveConfig, dst io.WriterAt) (uint64, error) {
	if cfg.Transport == nil || dst == nil || cfg.ExpectedSize == 0 {
		return 0, errors.New("transport, destination, and expected size are required")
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
	r := &receiver{
		cfg:      cfg,
		streams:  make(map[uint32]*receiveStream, len(cfg.StreamIDs)),
		writer:   newFileWriter(dst, cfg.ExpectedSize, cfg.WriteFlushBytes),
		ackBuf:   make([]byte, udpwire.StatusHeaderLen+udpwire.MaxSackRanges*udpwire.SackBlockLen),
		lastData: time.Now(),
	}
	for _, id := range cfg.StreamIDs {
		if id != 0 {
			r.streams[id] = &receiveStream{id: id, received: udpwire.NewSackTracker(), lastAck: time.Now()}
		}
	}
	if len(r.streams) == 0 {
		return 0, errors.New("at least one non-zero stream id is required")
	}
	defer cfg.Transport.SetReadDeadline(time.Time{}) //nolint:errcheck
	defer func() {
		for _, st := range r.streams {
			cfg.Collector.AddGaps(-st.gaps)
		}
	}()
	err := r.run(ctx)
	return r.writer.written(), err
}

func (r *receiver) run(ctx context.Context) error {
	buf := make([]byte, maxDatagram)
	for !r.writer.complete() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.cfg.Transport.SetReadDeadline(r.nextDeadline(ctx)); err != nil {
			return err
		}
		n, addr, err := r.cfg.Transport.ReadPacket(buf)
		switch {
		case err == nil:
			if err := r.handle(buf[:n], addr); err != nil {
				return err
			}
		case isTimeout(err):
			r.sendDueAcks()
			if idle := time.Since(r.lastData); idle > r.cfg.IdleTimeout {
				return fmt.Errorf("udp receive idle for %s: received %d of %d bytes", idle.Round(time.Second), r.writer.written(), r.cfg.ExpectedSize)
			}
		case errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF):
			return fmt.Errorf("udp receive incomplete: durable=%d expected=%d", r.writer.written(), r.cfg.ExpectedSize)
		default:
			return err
		}
	}
	if err := r.writer.flush(); err != nil {
		return err
	}
	for _, st := range r.streams {
		if st.remote != nil {
			r.sendAck(st)
		}
	}
	if r.cfg.OnComplete != nil {
		if err := r.cfg.OnComplete(); err != nil {
			return err
		}
	}
	r.linger(ctx, buf)
	return nil
}

// decode parses a data packet of this session, or returns nil.
func (r *receiver) decode(p []byte) *receiveStream {
	if _, err := r.packet.Decode(p); err != nil || r.packet.SessionID != r.cfg.SessionKey {
		return nil
	}
	return r.streams[r.packet.StreamID]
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
	r.lastData = time.Now()
	r.cfg.Collector.ObservePacketReceive()
	if err := r.store(r.packet.Offset, r.packet.Payload); err != nil {
		return err
	}

	seq := r.packet.Seq
	upTo, _ := st.received.Snapshot(0, nil)
	gap := seq > upTo+1
	isNew := st.received.OnPacket(seq)
	r.observe(st, seq, isNew)
	if isNew && r.ackDue(st, gap) {
		r.sendAck(st)
	}
	return nil
}

func (r *receiver) store(offset uint64, payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	r.cfg.Collector.ObserveNetworkReceive(len(payload))
	if offset >= r.cfg.ExpectedSize {
		return nil
	}
	payload = payload[:min(uint64(len(payload)), r.cfg.ExpectedSize-offset)]
	added, err := r.writer.write(offset, payload)
	r.cfg.Collector.ObserveReceive(int(added))
	return err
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

// sendDueAcks acknowledges streams that went quiet with packets unacknowledged.
func (r *receiver) sendDueAcks() {
	for _, st := range r.streams {
		if st.remote != nil && st.sinceAck > 0 && time.Since(st.lastAck) >= r.cfg.AckEvery {
			r.sendAck(st)
		}
	}
}

func (r *receiver) sendAck(st *receiveStream) {
	ack := udpwire.StatusPacket{SessionID: r.cfg.SessionKey, StreamID: st.id}
	ack.AckSeq, ack.Sacks = st.received.Snapshot(udpwire.MaxSackRanges, st.sacks)
	if n, err := ack.Encode(r.ackBuf); err == nil {
		_, _ = r.cfg.Transport.WritePacket(r.ackBuf[:n], st.remote)
		r.cfg.Collector.ObserveAckOut(n)
	}
	st.sacks = ack.Sacks[:0]
	st.sinceAck, st.lastAck = 0, time.Now()
}

// nextDeadline is when the next quiet stream's ACK is due.
func (r *receiver) nextDeadline(ctx context.Context) time.Time {
	deadline := time.Now().Add(receivePollEvery)
	for _, st := range r.streams {
		if due := st.lastAck.Add(r.cfg.AckEvery); st.sinceAck > 0 && due.Before(deadline) {
			deadline = due
		}
	}
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	return deadline
}

// linger acknowledges retransmissions after completion, in case the sender
// missed its final ACK.
func (r *receiver) linger(ctx context.Context, buf []byte) {
	end := time.Now().Add(r.cfg.Linger)
	for time.Now().Before(end) && ctx.Err() == nil {
		_ = r.cfg.Transport.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		n, _, err := r.cfg.Transport.ReadPacket(buf)
		if isTimeout(err) {
			continue
		}
		if err != nil {
			return
		}
		if st := r.decode(buf[:n]); st != nil && st.remote != nil {
			st.received.OnPacket(r.packet.Seq)
			r.sendAck(st)
		}
	}
}
