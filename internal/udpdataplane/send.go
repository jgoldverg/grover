package udpdataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"syscall"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/udpwire"
)

const (
	defaultMTU             = 1500
	defaultWindowPackets   = 4096
	defaultBatchPackets    = 64
	defaultFeedbackTimeout = 15 * time.Second
	ackPollEvery           = 64 // packets sent between looks for ACKs
)

// SendConfig describes one stream.
type SendConfig struct {
	Transport     Transport
	SessionKey    uint32
	StreamID      uint32
	MTU           int
	FlowControl   string // "fixed" or "bbr"; see newController
	WindowPackets int
	BatchPackets  int
	// GSOSegments sends up to this many packets per send with UDP GSO (see
	// gsoWriter). 0 is automatic: as many as fit where the Transport supports
	// it, off elsewhere. 1 is off. More than 1 where unsupported is an error.
	GSOSegments int
	// ZeroCopy is whether batch sends skip the copy into the kernel (see
	// zeroCopier).
	ZeroCopy ZeroCopy
	// FeedbackTimeout fails the stream after this long without an ACK.
	FeedbackTimeout time.Duration
	// OnConfirmed reports payload bytes as the receiver acknowledges them.
	OnConfirmed func(n int)
	Collector   *metrics.Counters
}

type sender struct {
	cfg         SendConfig
	payloadSize int
	window      controller
	unacked     unacked

	seq       uint32
	sent      uint64 // payload bytes, over all chunks
	chunks    ChunkSource
	chunk     io.Reader    // the chunk being sent; nil between chunks
	next      uint64       // file offset of chunk's next byte
	batch     []sentPacket // encoded, not yet written to the socket
	packets   [][]byte     // reused by flush
	batchSize int64        // payload bytes in batch
	sincePoll int          // packets since the last look for ACKs
	pacer     pacer
	gso       int        // packets per GSO send; <= 1 is off
	zc        zeroCopier // nil when not using zero-copy

	ackBuf       []byte
	ack          udpwire.StatusPacket
	lastFeedback time.Time // last ACK, or the first send
	srtt         time.Duration

	delivered   int64     // payload bytes acknowledged so far
	deliveredAt time.Time // when delivered last changed, or the first send
	firstSentAt time.Time // when the newest acknowledged packet was sent
	lost        int64     // payload bytes found lost so far
	appLimited  bool      // the source is exhausted

	flightGauge, windowGauge, pacingGauge int64 // last reported to the collector
}

// ChunkSource hands a stream the parts of a file to send, one at a time. A
// file's streams share one, so a fast stream takes more chunks and none sits
// idle while another finishes. Packets carry their file offset, so chunks
// may come in any order; a stream's sequence numbers continue across them.
type ChunkSource interface {
	// Next returns the next chunk's file offset and its bytes, or io.EOF.
	Next() (offset uint64, r io.Reader, err error)
}

// OneChunk is a ChunkSource of a single chunk: r, starting at offset.
func OneChunk(offset uint64, r io.Reader) ChunkSource {
	return &oneChunk{offset: offset, r: r}
}

type oneChunk struct {
	offset uint64
	r      io.Reader
	taken  bool
}

func (c *oneChunk) Next() (uint64, io.Reader, error) {
	if c.taken {
		return 0, nil, io.EOF
	}
	c.taken = true
	return c.offset, c.r, nil
}

// Send transmits chunks as one stream and returns the payload bytes sent once
// every packet has been acknowledged.
func Send(ctx context.Context, cfg SendConfig, chunks ChunkSource) (uint64, error) {
	if cfg.Transport == nil {
		return 0, errors.New("transport is required")
	}
	if cfg.StreamID == 0 {
		return 0, errors.New("stream id is required")
	}
	if cfg.MTU <= 0 {
		cfg.MTU = defaultMTU
	}
	cfg.MTU = min(cfg.MTU, udpwire.MaxDatagram) // packets live in pooled buffers
	if cfg.WindowPackets <= 0 {
		cfg.WindowPackets = defaultWindowPackets
	}
	if cfg.BatchPackets <= 0 {
		cfg.BatchPackets = defaultBatchPackets
	}
	if cfg.FeedbackTimeout <= 0 {
		cfg.FeedbackTimeout = defaultFeedbackTimeout
	}
	payloadSize := max(cfg.MTU-udpwire.DataHeaderLen-4, 256)
	gso, err := gsoSegments(cfg)
	if err != nil {
		return 0, err
	}
	zc, err := zeroCopyFor(cfg, gso)
	if err != nil {
		return 0, err
	}
	gso, zc = fitZeroCopy(cfg, gso, zc)
	s := &sender{
		gso: gso, zc: zc,
		cfg: cfg, payloadSize: payloadSize, window: newController(cfg, payloadSize), chunks: chunks,
		ackBuf: make([]byte, udpwire.StatusHeaderLen+udpwire.MaxSackRanges*udpwire.SackBlockLen),
	}
	defer cfg.Transport.SetWriteDeadline(time.Time{}) //nolint:errcheck
	defer s.report(0, 0)
	err = s.run(ctx)
	return s.sent, err
}

func (s *sender) run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.window.full(s.unacked.inflight() + s.batchSize) {
			if err := s.flush(ctx); err != nil {
				return err
			}
			if err := s.readAcks(ctx, untilProgress); err != nil {
				return err
			}
			continue
		}
		_, readErr := s.queueNext()
		if len(s.batch) >= s.batchLimit() {
			if err := s.flush(ctx); err != nil {
				return err
			}
			// Look for ACKs between batches, never flushing early to do so: a
			// full window is handled above, by waiting for one.
			if s.shouldPoll() {
				s.sincePoll = 0
				s.drainZeroCopy()
				if err := s.readAcks(ctx, poll); err != nil {
					return err
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			s.appLimited = true
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if err := s.flush(ctx); err != nil {
		return err
	}
	return s.readAcks(ctx, untilDrained)
}

// queueNext reads one payload, encodes it, and adds it to the batch. Like
// io.Reader it may return both bytes and an error; io.EOF means no chunks
// are left. A packet never spans two chunks.
//
// The packet is read and encoded in a pooled buffer, which stays with it
// until it is acknowledged (unacked.ack returns it).
func (s *sender) queueNext() (int, error) {
	for s.chunk == nil {
		offset, r, err := s.chunks.Next()
		if err != nil {
			return 0, err
		}
		s.chunk, s.next = r, offset
	}
	owned := GetBuffer()
	buf := *owned
	start := time.Now()
	n, readErr := s.chunk.Read(buf[udpwire.DataHeaderLen : udpwire.DataHeaderLen+s.payloadSize])
	s.cfg.Collector.Spent(metrics.Source, time.Since(start))
	if errors.Is(readErr, io.EOF) {
		s.chunk, readErr = nil, nil // the next call takes the next chunk
	}
	if n <= 0 {
		PutBuffer(owned)
		return n, readErr
	}
	s.seq++
	size, err := udpwire.EncodeDataPacketInPlace(buf, s.cfg.SessionKey, s.cfg.StreamID, s.seq, s.next, n)
	if err != nil {
		PutBuffer(owned)
		return 0, fmt.Errorf("encode data packet: %w", err)
	}
	s.next += uint64(n)
	s.sent += uint64(n)
	s.batch = append(s.batch, sentPacket{seq: s.seq, payload: n, data: buf[:size], buf: owned})
	s.batchSize += int64(n)
	s.sincePoll++
	return n, readErr
}

// gsoSegments picks the packets per send from what was asked for and what the
// Transport supports (see gsoWriter): one send is at most one UDP
// datagram's worth, and the kernel takes at most 64 segments.
func gsoSegments(cfg SendConfig) (int, error) {
	_, supported := cfg.Transport.(gsoWriter)
	fit := max(1, min(65507/cfg.MTU, 64))
	switch {
	case cfg.GSOSegments == 1:
		return 1, nil
	case !supported && cfg.GSOSegments > 1:
		return 0, errors.New("udp gso is not supported here (it needs Linux)")
	case !supported:
		return 1, nil // automatic: off where unsupported
	case cfg.GSOSegments == 0:
		return fit, nil
	default:
		return min(cfg.GSOSegments, fit), nil
	}
}

// write sends a batch: as UDP GSO groups when enabled, else packet by packet.
// If the kernel turns GSO down, the stream falls back for good.
func (s *sender) write(ctx context.Context, packets [][]byte) error {
	if s.gso > 1 {
		w := s.cfg.Transport.(gsoWriter)
		err := writeGroups(ctx, s.cfg.Transport, w, gsoGroups(packets, s.cfg.MTU, s.gso), s.cfg.MTU)
		if s.zc != nil && s.cfg.ZeroCopy == ZeroCopyAuto && errors.Is(err, syscall.EMSGSIZE) {
			// A zero-copy send needed more pages than the kernel attaches to
			// one packet; without zero-copy the kernel copies and the limit
			// does not apply.
			slog.Warn("udp zero-copy turned off: a send needed too many pages", "stream", s.cfg.StreamID, "error", err)
			s.zc.DisableZeroCopy()
			s.zc = nil
			return s.write(ctx, packets)
		}
		if err == nil || !gsoUnsupported(err) {
			return err
		}
		slog.Warn("udp gso unavailable, sending packets one by one", "stream", s.cfg.StreamID, "error", err)
		s.gso = 1
	}
	return writePackets(ctx, s.cfg.Transport, packets)
}

// shouldPoll looks for ACKs every ackPollEvery packets. Each poll is a
// syscall that drains every ACK waiting (about two by then, at one per 32
// packets), so polling more often mostly finds nothing.
func (s *sender) shouldPoll() bool {
	return s.unacked.len() > 0 && s.sincePoll >= ackPollEvery
}

// pacedBatch caps batches when pacing, so packets leave in small, even bursts.
const pacedBatch = 16

func (s *sender) batchLimit() int {
	if s.window.pacingRate() > 0 {
		return min(s.cfg.BatchPackets, pacedBatch)
	}
	return s.cfg.BatchPackets
}

// flush writes the batch to the socket. Its packets are then in flight.
func (s *sender) flush(ctx context.Context) error {
	if len(s.batch) == 0 {
		return nil
	}
	paceStart := time.Now()
	if err := s.pacer.wait(ctx, int(s.batchSize), s.window.pacingRate()); err != nil {
		return err
	}
	start := time.Now()
	s.cfg.Collector.Spent(metrics.Pacing, start.Sub(paceStart))
	defer func() { s.cfg.Collector.Spent(metrics.Send, time.Since(start)) }()
	s.packets = s.packets[:0]
	for i := range s.batch {
		s.packets = append(s.packets, s.batch[i].data)
	}
	err := s.write(ctx, s.packets)
	clear(s.packets) // the buffers belong to unacked from here
	if err != nil {
		return err
	}
	now := time.Now()
	if s.lastFeedback.IsZero() {
		s.lastFeedback, s.deliveredAt, s.firstSentAt = now, now, now
	}
	for _, p := range s.batch {
		p.sentAt = now
		s.unacked.add(p)
		s.stamp(&s.unacked.packets[s.unacked.len()-1])
		s.cfg.Collector.ObservePacketSend()
		s.cfg.Collector.ObserveSend(p.payload, false)
	}
	clear(s.batch)
	s.batch, s.batchSize = s.batch[:0], 0
	s.report(s.unacked.bytes, s.window.bytes())
	return nil
}

type ackMode int

const (
	poll          ackMode = iota // take what has arrived
	untilProgress                // wait until something is acknowledged
	untilDrained                 // wait until everything is acknowledged
)

// readAcks processes ACKs and resends what they show to be missing. Waiting
// too long for one resends the oldest packets; the stream only fails after
// FeedbackTimeout of silence, so a briefly busy receiver (fsync, full socket
// buffer) does not kill it.
func (s *sender) readAcks(ctx context.Context, mode ackMode) error {
	start := time.Now()
	defer func() {
		switch mode {
		case untilProgress:
			s.cfg.Collector.Spent(metrics.Window, time.Since(start))
		case untilDrained:
			s.cfg.Collector.Spent(metrics.Confirm, time.Since(start))
		}
		s.report(s.unacked.bytes, s.windowGauge)
	}()
	var timeout time.Duration
	if mode != poll {
		timeout = s.window.ackTimeout()
	}
	for s.unacked.len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		ok, err := s.readAck(time.Now().Add(timeout), mode == poll)
		if isTimeout(err) {
			if mode == poll {
				return nil
			}
			if silent := time.Since(s.lastFeedback); silent >= s.cfg.FeedbackTimeout {
				return fmt.Errorf("udp stream %d: no feedback from receiver for %s (oldest unacked seq %d, %d packets in flight)",
					s.cfg.StreamID, silent.Round(time.Millisecond), s.unacked.packets[0].seq, s.unacked.len())
			}
			if err := s.resend(ctx, s.oldest(), true); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		acked := s.onAck(time.Now())
		if err := s.resend(ctx, s.missing(), false); err != nil {
			return err
		}
		if mode == untilProgress && acked > 0 {
			return nil
		}
	}
	return nil
}

// packetPoller is a Transport that can take a waiting datagram without
// blocking. Polling needs it: a read deadline of "now" never reads.
type packetPoller interface {
	PollPacket(buf []byte) (int, error) // timeout error when nothing waits
}

// readAck reads one datagram into s.ack; ok is false if it is not an ACK for
// this stream. When polling, it only takes one that is already waiting.
func (s *sender) readAck(deadline time.Time, polling bool) (ok bool, err error) {
	var n int
	if p, can := s.cfg.Transport.(packetPoller); polling && can {
		n, err = p.PollPacket(s.ackBuf)
	} else {
		if err := s.cfg.Transport.SetReadDeadline(deadline); err != nil {
			return false, err
		}
		n, _, err = s.cfg.Transport.ReadPacket(s.ackBuf)
	}
	if err != nil {
		return false, err
	}
	if _, err := s.ack.Decode(s.ackBuf[:n]); err != nil || s.ack.SessionID != s.cfg.SessionKey || s.ack.StreamID != s.cfg.StreamID {
		return false, nil
	}
	s.cfg.Collector.ObserveAckIn(n)
	return true, nil
}

// onAck applies s.ack and returns the payload bytes it newly acknowledges.
func (s *sender) onAck(at time.Time) int {
	s.lastFeedback = at
	bytes, newest, ok, lost := s.unacked.ack(&s.ack)
	if bytes > 0 {
		s.delivered += int64(bytes)
		s.deliveredAt = at
	}
	for _, p := range lost {
		s.lost += int64(p.payload)
		s.window.onLoss(lossSample{size: p.payload, txInFlight: p.txInFlight, lost: s.lost - p.lost,
			appLimited: p.appLimited, delivered: s.delivered})
	}
	if bytes == 0 {
		return 0
	}
	sample := ackSample{at: at, acked: bytes, inflight: s.unacked.inflight(), delivered: s.delivered,
		recovering: s.unacked.lost > 0}
	if ok {
		sample.priorDelivered = newest.delivered
		sample.txInFlight, sample.lost, sample.appLimited = newest.txInFlight, s.lost-newest.lost, newest.appLimited
		if !newest.resent {
			sample.rtt = max(at.Sub(newest.sentAt), 0)
			s.cfg.Collector.ObserveAck(sample.rtt)
			if s.srtt == 0 {
				s.srtt = sample.rtt
			} else {
				s.srtt = (7*s.srtt + sample.rtt) / 8
			}
		}
		// Bytes cannot arrive faster than they were sent, so the interval is
		// the longer of the send and the acknowledgement spans.
		if dt := max(at.Sub(newest.deliveredAt), newest.sentAt.Sub(newest.firstSentAt)); dt > 0 {
			sample.rate = float64(s.delivered-newest.delivered) / dt.Seconds()
			sample.interval = dt
		}
		s.firstSentAt = newest.sentAt
	}
	s.window.onAck(sample)
	s.cfg.Collector.ObserveConfirmed(bytes)
	if s.cfg.OnConfirmed != nil {
		s.cfg.OnConfirmed(bytes)
	}
	return bytes
}

// stamp records the sender's state on a packet as it is sent or resent.
func (s *sender) stamp(p *sentPacket) {
	p.delivered, p.deliveredAt, p.firstSentAt = s.delivered, s.deliveredAt, s.firstSentAt
	p.txInFlight, p.lost, p.appLimited = s.unacked.inflight(), s.lost, s.appLimited
}

// report updates the job's gauges, which sum over streams, by what changed.
func (s *sender) report(flight, window int64) {
	s.cfg.Collector.AddFlight(flight-s.flightGauge, window-s.windowGauge)
	s.flightGauge, s.windowGauge = flight, window
	pacing := int64(0)
	if window > 0 { // report(0, 0) when the stream ends
		pacing = int64(s.window.pacingRate())
	}
	s.cfg.Collector.AddPacing(pacing - s.pacingGauge)
	s.pacingGauge = pacing
}
