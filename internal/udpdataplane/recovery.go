package udpdataplane

import (
	"context"
	"time"

	"github.com/jgoldverg/grover/internal/udpwire"
)

const (
	maxResendPerAck     = 32
	maxResendPerTimeout = 64
)

// missing returns the packets the last ACK shows to be lost: not received,
// while something later was. Packets after the last range may still be on
// their way.
func (s *sender) missing() []int {
	var out []int
	for i, p := range s.unacked.packets {
		if len(out) == maxResendPerAck {
			break
		}
		if isHole(s.ack.Sacks, p.seq) {
			out = append(out, i)
		}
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
		p.sentAt, p.resent = time.Now(), true
		s.cfg.Collector.ObserveSend(p.payload, true)
		s.cfg.Collector.ObservePacketSend()
		s.cfg.Collector.ObserveResend(timeout)
	}
	return nil
}

func isHole(sacks []udpwire.SackRange, seq uint32) bool {
	higher := false
	for _, r := range sacks {
		if r.Start <= seq && seq <= r.End {
			return false
		}
		higher = higher || r.End > seq
	}
	return higher
}
