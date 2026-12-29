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
	payload int     // bytes
	data    []byte  // the encoded datagram, in buf
	buf     *[]byte // pooled; returned once the packet is acknowledged
	sentAt  time.Time
	resent  bool // never gives an RTT sample (Karn's rule)

	// The sender's delivered count and time when this packet was last sent,
	// for delivery-rate samples.
	delivered   int64
	deliveredAt time.Time
	// firstSentAt is when the newest packet acknowledged by then was sent;
	// sentAt-firstSentAt is how long this sample's bytes took to send.
	firstSentAt time.Time
	// txInFlight is in-flight bytes, this packet included, when it was sent;
	// lost is the sender's lost total then. appLimited means the sender had
	// no more data to send, so the sample understates the path.
	txInFlight int64
	lost       int64
	appLimited bool

	lostMarked bool // counted in unacked.lost until resent or acknowledged
}

// unacked holds the packets in flight, in sequence order.
type unacked struct {
	packets []sentPacket
	bytes   int64 // payload bytes in packets
	// lost is payload bytes known lost and not yet resent: below the highest
	// acknowledged sequence but not acknowledged.
	lost int64
}

// inflight is payload bytes that may still be on the way.
func (u *unacked) inflight() int64 { return u.bytes - u.lost }

func (u *unacked) len() int { return len(u.packets) }

func (u *unacked) add(p sentPacket) {
	u.packets = append(u.packets, p)
	u.bytes += int64(p.payload)
}

// ack removes the packets an ACK covers and returns their payload bytes, the
// most recently sent of them (which carries the ACK's RTT and delivery-rate
// sample), and the packets newly found lost: below the highest acknowledged
// sequence but not acknowledged. Packets the ACK covers may have arrived long
// ago and only now be visible, because an ACK lists a limited number of ranges.
//
// The packets are in sequence order (sent in order, resent in place), so the
// cumulative point and each SACK range are found by binary search: the cost is
// the packets acknowledged plus a search per range, not the whole window.
func (u *unacked) ack(status *udpwire.StatusPacket) (bytes int, newest sentPacket, ok bool, lost []sentPacket) {
	byStart := func(a, b udpwire.SackRange) int { return cmp.Compare(a.Start, b.Start) }
	sacks := status.Sacks
	if !slices.IsSortedFunc(sacks, byStart) {
		sacks = slices.SortedFunc(slices.Values(sacks), byStart)
	}
	highest := status.AckSeq
	for _, r := range sacks {
		highest = max(highest, r.End)
	}
	take := func(p *sentPacket) {
		if p.lostMarked && !p.resent {
			u.lost -= int64(p.payload)
		}
		if !p.sentAt.IsZero() && (!ok || p.sentAt.After(newest.sentAt)) {
			newest, ok = *p, true
		}
		bytes += p.payload
		PutBuffer(p.buf)
	}
	after := func(ps []sentPacket, seq uint32) int { // first index with seq > seq
		i, _ := slices.BinarySearchFunc(ps, seq+1, func(p sentPacket, s uint32) int { return cmp.Compare(p.seq, s) })
		return i
	}

	// Everything up to AckSeq.
	cum := 0
	if status.AckSeq > 0 {
		cum = after(u.packets, status.AckSeq)
	}
	for i := range u.packets[:cum] {
		take(&u.packets[i])
	}
	clear(u.packets[:cum])
	rest := u.packets[cum:]

	// Each SACK range is a span of rest; spans are disjoint and in order.
	type span struct{ lo, hi int }
	var spans []span
	from := 0
	for _, r := range sacks {
		if r.End < r.Start {
			continue
		}
		lo := max(from, after(rest, r.Start-1))
		if r.Start == 0 {
			lo = from
		}
		hi := max(lo, after(rest, r.End))
		if lo < hi {
			spans = append(spans, span{lo, hi})
			from = hi
		}
	}
	// Take the spans and close the gaps by moving the packets kept before
	// the last span to the right; the tail after it does not move.
	if len(spans) > 0 {
		end := spans[len(spans)-1].hi
		w, s := end, len(spans)-1
		for k := end - 1; k >= 0; k-- {
			for s >= 0 && k < spans[s].lo {
				s--
			}
			if s >= 0 && k < spans[s].hi {
				take(&rest[k])
				continue
			}
			w--
			rest[w] = rest[k]
		}
		clear(rest[:w])
		rest = rest[w:]
	}
	u.packets = rest
	u.bytes -= int64(bytes)

	// What is left below the highest acknowledged sequence was lost.
	for i := range u.packets {
		p := &u.packets[i]
		if p.seq >= highest {
			break
		}
		if !p.lostMarked && !p.resent {
			p.lostMarked = true
			u.lost += int64(p.payload)
			lost = append(lost, *p)
			lost[len(lost)-1].data, lost[len(lost)-1].buf = nil, nil
		}
	}
	newest.data, newest.buf = nil, nil // returned to the pool above
	return bytes, newest, ok, lost
}
