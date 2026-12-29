package udpdataplane

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/udpwire"
)

// refAck is the original ack, which walked every packet in flight. The
// binary-search version must give exactly its results.
func refAck(u *unacked, status *udpwire.StatusPacket) (bytes int, newest sentPacket, ok bool, lost []sentPacket) {
	byStart := func(a, b udpwire.SackRange) int { return cmp.Compare(a.Start, b.Start) }
	sacks := status.Sacks
	if !slices.IsSortedFunc(sacks, byStart) {
		sacks = slices.SortedFunc(slices.Values(sacks), byStart)
	}
	highest := status.AckSeq
	for _, r := range sacks {
		highest = max(highest, r.End)
	}
	keep := u.packets[:0]
	for _, p := range u.packets {
		for len(sacks) > 0 && sacks[0].End < p.seq {
			sacks = sacks[1:]
		}
		if p.seq > status.AckSeq && (len(sacks) == 0 || sacks[0].Start > p.seq) {
			keep = append(keep, p)
			continue
		}
		if p.lostMarked && !p.resent {
			u.lost -= int64(p.payload)
		}
		if !p.sentAt.IsZero() && (!ok || p.sentAt.After(newest.sentAt)) {
			newest, ok = p, true
		}
		bytes += p.payload
	}
	clear(u.packets[len(keep):])
	u.packets = keep
	u.bytes -= int64(bytes)
	for i := range u.packets {
		p := &u.packets[i]
		if p.seq >= highest {
			break
		}
		if !p.lostMarked && !p.resent {
			p.lostMarked = true
			u.lost += int64(p.payload)
			lost = append(lost, *p)
		}
	}
	return bytes, newest, ok, lost
}

// randomWindow is packets in flight: increasing sequence numbers with gaps
// (earlier ACKs removed some), some resent, some already known lost.
func randomWindow(r *rand.Rand) unacked {
	var u unacked
	seq := uint32(1 + r.IntN(50))
	now := time.Now()
	for range r.IntN(300) {
		seq += uint32(1 + r.IntN(3))
		p := sentPacket{seq: seq, payload: 1 + r.IntN(9000), sentAt: now.Add(-time.Duration(r.IntN(1e6)) * time.Microsecond),
			resent: r.IntN(10) == 0, lostMarked: r.IntN(8) == 0}
		u.add(p)
		if p.lostMarked && !p.resent {
			u.lost += int64(p.payload)
		}
	}
	return u
}

func randomAck(r *rand.Rand, top uint32) udpwire.StatusPacket {
	ack := udpwire.StatusPacket{}
	if r.IntN(4) > 0 {
		ack.AckSeq = uint32(r.IntN(int(top) + 2))
	}
	for range r.IntN(8) {
		a, b := uint32(r.IntN(int(top)+5)), uint32(r.IntN(int(top)+5))
		if a > b && r.IntN(5) > 0 {
			a, b = b, a // sometimes leave an inverted range in
		}
		ack.Sacks = append(ack.Sacks, udpwire.SackRange{Start: a, End: b})
	}
	return ack
}

func seqs(ps []sentPacket) []uint32 {
	out := make([]uint32, len(ps))
	for i, p := range ps {
		out[i] = p.seq
	}
	return out
}

func TestAckMatchesFullWalk(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 5000 {
		got := randomWindow(r)
		want := unacked{packets: slices.Clone(got.packets), bytes: got.bytes, lost: got.lost}
		top := uint32(0)
		if len(got.packets) > 0 {
			top = got.packets[len(got.packets)-1].seq
		}
		ack := randomAck(r, top)
		ackCopy := ack
		ackCopy.Sacks = slices.Clone(ack.Sacks)
		b1, n1, ok1, l1 := got.ack(&ack)
		b2, n2, ok2, l2 := refAck(&want, &ackCopy)
		switch {
		case b1 != b2 || ok1 != ok2 || (ok1 && n1.seq != n2.seq):
			t.Fatalf("case %d: bytes %d/%d newest %d/%d (%v/%v), ack %+v", i, b1, b2, n1.seq, n2.seq, ok1, ok2, ack)
		case !slices.Equal(seqs(l1), seqs(l2)):
			t.Fatalf("case %d: lost %v, want %v", i, seqs(l1), seqs(l2))
		case !slices.Equal(seqs(got.packets), seqs(want.packets)):
			t.Fatalf("case %d: left %v, want %v (ack %+v)", i, seqs(got.packets), seqs(want.packets), ack)
		case got.bytes != want.bytes || got.lost != want.lost:
			t.Fatalf("case %d: bytes %d/%d lost %d/%d", i, got.bytes, want.bytes, got.lost, want.lost)
		}
		for k := range got.packets {
			if got.packets[k].lostMarked != want.packets[k].lostMarked {
				t.Fatalf("case %d: packet %d lost mark differs", i, got.packets[k].seq)
			}
		}
	}
}

// benchAck is a stream's steady state: a full window, and each ACK covering
// the next 32 packets, with a SACK range when lossy.
func benchAck(b *testing.B, ack func(*unacked, *udpwire.StatusPacket), lossy bool) {
	const window, perAck = 4096, 32
	var u unacked
	next := uint32(1)
	for range window {
		u.add(sentPacket{seq: next, payload: 8942})
		next++
	}
	acked := uint32(0)
	b.ResetTimer()
	for range b.N {
		status := udpwire.StatusPacket{AckSeq: acked + perAck}
		if lossy { // the next packet is missing; the 31 after it arrived
			status = udpwire.StatusPacket{AckSeq: acked, Sacks: []udpwire.SackRange{{Start: acked + 2, End: acked + perAck}}}
		}
		ack(&u, &status)
		if lossy { // the hole is resent and arrives
			ack(&u, &udpwire.StatusPacket{AckSeq: acked + perAck})
		}
		acked += perAck
		for range perAck {
			u.add(sentPacket{seq: next, payload: 8942})
			next++
		}
	}
}

func BenchmarkAck(b *testing.B) {
	search := func(u *unacked, s *udpwire.StatusPacket) { u.ack(s) }
	walk := func(u *unacked, s *udpwire.StatusPacket) { refAck(u, s) }
	b.Run("search", func(b *testing.B) { benchAck(b, search, false) })
	b.Run("walk", func(b *testing.B) { benchAck(b, walk, false) })
	b.Run("search/lossy", func(b *testing.B) { benchAck(b, search, true) })
	b.Run("walk/lossy", func(b *testing.B) { benchAck(b, walk, true) })
}
