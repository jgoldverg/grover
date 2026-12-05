package udpdataplane

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	BaseOffset    uint64 // where the stream starts in the file
	MTU           int
	FlowControl   string // "fixed" or "bbr"; see newWindow
	WindowPackets int
	BatchPackets  int
	// FeedbackTimeout fails the stream after this long without an ACK.
	FeedbackTimeout time.Duration
	// OnConfirmed reports payload bytes as the receiver acknowledges them.
	OnConfirmed func(n int)
	Collector   *metrics.Counters
}

type sender struct {
	cfg         SendConfig
	payloadSize int
	window      window
	unacked     unacked

	seq       uint32
	offset    uint64
	batch     []sentPacket // encoded, not yet written to the socket
	batchSize int64        // payload bytes in batch
	sincePoll int          // packets since the last look for ACKs

	ackBuf       []byte
	ack          udpwire.StatusPacket
	lastFeedback time.Time // last ACK, or the first send
	srtt         time.Duration

	flightGauge, windowGauge int64 // last reported to the collector
}

// Send transmits src as one stream and returns once every packet has been
// acknowledged.
func Send(ctx context.Context, cfg SendConfig, src io.Reader) (uint64, error) {
	if cfg.Transport == nil {
		return 0, errors.New("transport is required")
	}
	if cfg.StreamID == 0 {
		return 0, errors.New("stream id is required")
	}
	if cfg.MTU <= 0 {
		cfg.MTU = defaultMTU
	}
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
	s := &sender{
		cfg: cfg, payloadSize: payloadSize, window: newWindow(cfg, payloadSize),
		ackBuf: make([]byte, udpwire.StatusHeaderLen+udpwire.MaxSackRanges*udpwire.SackBlockLen),
	}
	defer cfg.Transport.SetWriteDeadline(time.Time{}) //nolint:errcheck
	defer s.report(0, 0)
	err := s.run(ctx, src)
	return s.offset, err
}

func (s *sender) run(ctx context.Context, src io.Reader) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.window.full(s.unacked.len()+len(s.batch), s.unacked.bytes+s.batchSize) {
			if err := s.flush(ctx); err != nil {
				return err
			}
			if err := s.readAcks(ctx, untilProgress); err != nil {
				return err
			}
			continue
		}
		n, readErr := s.queueNext(src)
		if n > 0 && s.shouldPoll() {
			s.sincePoll = 0
			if err := s.flush(ctx); err != nil {
				return err
			}
			if err := s.readAcks(ctx, poll); err != nil {
				return err
			}
		}
		if len(s.batch) >= s.cfg.BatchPackets {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
		if errors.Is(readErr, io.EOF) {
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
// io.Reader it may return both bytes and an error.
func (s *sender) queueNext(src io.Reader) (int, error) {
	buf := make([]byte, udpwire.DataHeaderLen+s.payloadSize+4)
	start := time.Now()
	n, readErr := src.Read(buf[udpwire.DataHeaderLen : udpwire.DataHeaderLen+s.payloadSize])
	s.cfg.Collector.Spent(metrics.Source, time.Since(start))
	if n > 0 {
		s.seq++
		size, err := udpwire.EncodeDataPacketInPlace(buf, s.cfg.SessionKey, s.cfg.StreamID, s.seq, s.cfg.BaseOffset+s.offset, n)
		if err != nil {
			return 0, fmt.Errorf("encode data packet: %w", err)
		}
		s.offset += uint64(n)
		s.batch = append(s.batch, sentPacket{seq: s.seq, payload: n, data: buf[:size]})
		s.batchSize += int64(n)
		s.sincePoll++
	}
	return n, readErr
}

// shouldPoll looks for ACKs every so often, and constantly near a full window.
func (s *sender) shouldPoll() bool {
	inflight := s.unacked.len()
	return inflight > 0 && (s.sincePoll >= ackPollEvery || inflight >= s.cfg.WindowPackets-2*ackPollEvery)
}

// flush writes the batch to the socket. Its packets are then in flight.
func (s *sender) flush(ctx context.Context) error {
	if len(s.batch) == 0 {
		return nil
	}
	start := time.Now()
	defer func() { s.cfg.Collector.Spent(metrics.Send, time.Since(start)) }()
	packets := make([][]byte, len(s.batch))
	for i := range s.batch {
		packets[i] = s.batch[i].data
	}
	if err := writePackets(ctx, s.cfg.Transport, packets); err != nil {
		return err
	}
	now := time.Now()
	if s.lastFeedback.IsZero() {
		s.lastFeedback = now
	}
	for _, p := range s.batch {
		p.sentAt = now
		s.unacked.add(p)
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
		ok, err := s.readAck(time.Now().Add(timeout))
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

// readAck reads one datagram into s.ack; ok is false if it is not an ACK for
// this stream.
func (s *sender) readAck(deadline time.Time) (ok bool, err error) {
	if err := s.cfg.Transport.SetReadDeadline(deadline); err != nil {
		return false, err
	}
	n, _, err := s.cfg.Transport.ReadPacket(s.ackBuf)
	if err != nil {
		return false, err
	}
	if _, err := s.ack.Decode(s.ackBuf[:n]); err != nil || s.ack.StreamID != s.cfg.StreamID {
		return false, nil
	}
	s.cfg.Collector.ObserveAckIn(n)
	return true, nil
}

// onAck applies s.ack and returns the payload bytes it newly acknowledges.
func (s *sender) onAck(at time.Time) int {
	s.lastFeedback = at
	bytes := s.unacked.ack(&s.ack, at, func(payload int, rtt time.Duration) {
		if rtt > 0 {
			s.cfg.Collector.ObserveAck(rtt)
			if s.srtt == 0 {
				s.srtt = rtt
			} else {
				s.srtt = (7*s.srtt + rtt) / 8
			}
		}
		s.window.onAck(payload, rtt)
	})
	s.cfg.Collector.ObserveConfirmed(bytes)
	if bytes > 0 && s.cfg.OnConfirmed != nil {
		s.cfg.OnConfirmed(bytes)
	}
	return bytes
}

// report updates the job's gauges, which sum over streams, by what changed.
func (s *sender) report(flight, window int64) {
	s.cfg.Collector.AddFlight(flight-s.flightGauge, window-s.windowGauge)
	s.flightGauge, s.windowGauge = flight, window
}
