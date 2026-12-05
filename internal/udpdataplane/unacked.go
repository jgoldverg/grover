package udpdataplane

import (
	"cmp"
	"slices"
	"time"

	"github.com/jgoldverg/grover/internal/udpwire"
)

// sentPacket is kept, encoded, until it is acknowledged.
type sentPacket struct {
	seq     uint32
	payload int // bytes
	data    []byte
	sentAt  time.Time
	resent  bool // never gives an RTT sample (Karn's rule)
}

// unacked holds the packets in flight, in sequence order.
type unacked struct {
	packets []sentPacket
	bytes   int64 // payload bytes in packets
}

func (u *unacked) len() int { return len(u.packets) }

func (u *unacked) add(p sentPacket) {
	u.packets = append(u.packets, p)
	u.bytes += int64(p.payload)
}

// ack removes the packets an ACK covers, calling observe once for each, and
// returns their payload bytes.
//
// Only one packet per ACK carries an RTT: the most recently sent one that was
// never resent. Older ones may have arrived long ago and only now be visible,
// because an ACK lists a limited number of ranges.
func (u *unacked) ack(status *udpwire.StatusPacket, at time.Time, observe func(payload int, rtt time.Duration)) int {
	byStart := func(a, b udpwire.SackRange) int { return cmp.Compare(a.Start, b.Start) }
	sacks := status.Sacks
	if !slices.IsSortedFunc(sacks, byStart) {
		sacks = slices.SortedFunc(slices.Values(sacks), byStart)
	}
	var acked []sentPacket
	newest, bytes := -1, 0
	keep := u.packets[:0]
	for _, p := range u.packets {
		for len(sacks) > 0 && sacks[0].End < p.seq {
			sacks = sacks[1:]
		}
		if p.seq > status.AckSeq && (len(sacks) == 0 || sacks[0].Start > p.seq) {
			keep = append(keep, p)
			continue
		}
		if !p.resent && !p.sentAt.IsZero() && (newest < 0 || p.sentAt.After(acked[newest].sentAt)) {
			newest = len(acked)
		}
		acked = append(acked, p)
		bytes += p.payload
	}
	clear(u.packets[len(keep):])
	u.packets = keep
	u.bytes -= int64(bytes)
	for i, p := range acked {
		var rtt time.Duration
		if i == newest {
			rtt = max(at.Sub(p.sentAt), 0)
		}
		observe(p.payload, rtt)
	}
	return bytes
}
