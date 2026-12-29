package udpdataplane

import (
	"context"
	"time"
)

const (
	maxResendPerAck     = 32
	maxResendPerTimeout = 64
)

// missing returns the packets the last ACK shows to be lost: not received,
// while something later was. Packets after the last range may still be on
// their way. ack has already removed everything the ACK covers, so the
// packets below its highest range are exactly the holes, at the front.
func (s *sender) missing() []int {
	var highest uint32
	for _, r := range s.ack.Sacks {
		highest = max(highest, r.End)
	}
	var out []int
	for i, p := range s.unacked.packets {
		if len(out) == maxResendPerAck || p.seq >= highest {
			break
		}
		out = append(out, i)
	}
	return out
}

// oldest returns the packets to resend when no ACK arrives in time.
func (s *sender) oldest() []int {
	out := make([]int, min(s.unacked.len(), maxResendPerTimeout))
	for i := range out {
		out[i] = i
	}
	return out
}

// resend sends unacked packets again, by index.
func (s *sender) resend(ctx context.Context, indices []int, timeout bool) error {
	// Every ACK repeats the same holes. Without a minimum gap of about one
	// round trip, a single loss becomes a burst of duplicates.
	minGap := min(max(2*s.srtt, 2*time.Millisecond), 100*time.Millisecond)
	now := time.Now()
	for _, i := range indices {
		p := &s.unacked.packets[i]
		if now.Sub(p.sentAt) < minGap {
			continue
		}
		if err := writePackets(ctx, s.cfg.Transport, [][]byte{p.data}); err != nil {
			return err
		}
		if p.lostMarked && !p.resent {
			s.unacked.lost -= int64(p.payload)
		}
		p.sentAt, p.resent = time.Now(), true
		s.stamp(p)
		s.cfg.Collector.ObserveSend(p.payload, true)
		s.cfg.Collector.ObservePacketSend()
		s.cfg.Collector.ObserveResend(timeout)
	}
	return nil
}
