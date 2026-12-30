// Package stun is a minimal STUN client (RFC 8489, Binding only, IPv4). It asks
// a server which public address a UDP socket's packets arrive from. It knows
// nothing about Grover: callers bring the socket.
//
// Sockets without another reader use Query. Sockets that already have a reader
// (a receiver's data port) send Request themselves and hand replies to a
// Pending from the reader's rare path, where Is tells STUN apart from Grover
// packets.
package stun

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	headerLen            = 20
	magicCookie          = 0x2112A442
	typeBindingRequest   = 0x0001
	typeBindingSuccess   = 0x0101
	attrMappedAddress    = 0x0001 // RFC 3489 servers
	attrXORMappedAddress = 0x0020
	familyIPv4           = 0x01

	resendEvery = 250 * time.Millisecond
)

var (
	ErrNotSTUN    = errors.New("not a STUN message")
	ErrNotSuccess = errors.New("STUN response is not a Binding success")
	ErrNoAddress  = errors.New("STUN response has no mapped IPv4 address")
)

// TxID identifies one request; the response echoes it.
type TxID [12]byte

// NewTxID returns a random transaction id.
func NewTxID() TxID {
	var tx TxID
	_, _ = rand.Read(tx[:]) // crypto/rand.Read never fails
	return tx
}

// Request returns a Binding request: type | length 0 | cookie | tx.
func Request(tx TxID) []byte {
	b := make([]byte, headerLen)
	binary.BigEndian.PutUint16(b[0:], typeBindingRequest)
	binary.BigEndian.PutUint32(b[4:], magicCookie)
	copy(b[8:], tx[:])
	return b
}

// Is reports whether p looks like a STUN message: a 20-byte header whose top
// two bits are zero and whose bytes 4-7 are the magic cookie. Grover data
// packets also start with 01 01, so a reader must check this before treating
// an unknown packet as data.
func Is(p []byte) bool {
	return len(p) >= headerLen && p[0]&0xC0 == 0 && binary.BigEndian.Uint32(p[4:]) == magicCookie
}

// ParseResponse returns the transaction id and the mapped address of a Binding
// success. XOR-MAPPED-ADDRESS is preferred over MAPPED-ADDRESS; other
// attributes are skipped.
func ParseResponse(p []byte) (TxID, netip.AddrPort, error) {
	var tx TxID
	if !Is(p) {
		return tx, netip.AddrPort{}, ErrNotSTUN
	}
	copy(tx[:], p[8:headerLen])
	if typ := binary.BigEndian.Uint16(p); typ != typeBindingSuccess {
		return tx, netip.AddrPort{}, fmt.Errorf("%w (type %#04x)", ErrNotSuccess, typ)
	}
	length := int(binary.BigEndian.Uint16(p[2:]))
	if headerLen+length > len(p) {
		return tx, netip.AddrPort{}, fmt.Errorf("%w: length %d exceeds packet", ErrNotSTUN, length)
	}
	attrs := p[headerLen : headerLen+length]
	var mapped netip.AddrPort
	for len(attrs) > 0 {
		if len(attrs) < 4 {
			return tx, netip.AddrPort{}, fmt.Errorf("%w: truncated attribute header", ErrNotSTUN)
		}
		typ, n := binary.BigEndian.Uint16(attrs), int(binary.BigEndian.Uint16(attrs[2:]))
		if 4+n > len(attrs) {
			return tx, netip.AddrPort{}, fmt.Errorf("%w: truncated attribute %#04x", ErrNotSTUN, typ)
		}
		value := attrs[4 : 4+n]
		switch typ {
		case attrXORMappedAddress:
			if addr, ok := ipv4Address(value, true); ok {
				return tx, addr, nil
			}
		case attrMappedAddress:
			if addr, ok := ipv4Address(value, false); ok {
				mapped = addr
			}
		}
		attrs = attrs[min(len(attrs), 4+n+(-n&3)):] // values are padded to 4 bytes
	}
	if mapped.IsValid() {
		return tx, mapped, nil
	}
	return tx, netip.AddrPort{}, ErrNoAddress
}

// ipv4Address decodes reserved | family | port | address.
func ipv4Address(v []byte, xor bool) (netip.AddrPort, bool) {
	if len(v) != 8 || v[1] != familyIPv4 {
		return netip.AddrPort{}, false
	}
	port, ip := binary.BigEndian.Uint16(v[2:]), binary.BigEndian.Uint32(v[4:])
	if xor {
		port ^= magicCookie >> 16
		ip ^= magicCookie
	}
	var a [4]byte
	binary.BigEndian.PutUint32(a[:], ip)
	return netip.AddrPortFrom(netip.AddrFrom4(a), port), true
}

// Query asks server (host:port) from conn and returns conn's public address.
// It resends every 250 ms until a matching response arrives or ctx ends, and
// ignores everything else it reads. conn must be unconnected (a connected
// socket can neither send to the server nor receive from it) and must have no
// other reader while Query runs.
func Query(ctx context.Context, conn *net.UDPConn, server string) (netip.AddrPort, error) {
	raddr, err := net.ResolveUDPAddr("udp4", server)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("stun %s: %w", server, err)
	}
	tx := NewTxID()
	req := Request(tx)
	defer conn.SetReadDeadline(time.Time{}) //nolint:errcheck
	buf := make([]byte, 1500)
	for {
		if err := ctx.Err(); err != nil {
			return netip.AddrPort{}, fmt.Errorf("stun %s: no answer: %w", server, err)
		}
		if _, err := conn.WriteToUDP(req, raddr); err != nil {
			return netip.AddrPort{}, fmt.Errorf("stun %s: %w", server, err)
		}
		resend := time.Now().Add(resendEvery)
		if d, ok := ctx.Deadline(); ok && d.Before(resend) {
			resend = d
		}
		for {
			_ = conn.SetReadDeadline(resend)
			n, _, err := conn.ReadFromUDP(buf)
			if err != nil {
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					break
				}
				return netip.AddrPort{}, fmt.Errorf("stun %s: %w", server, err)
			}
			got, addr, err := ParseResponse(buf[:n])
			if got != tx || err != nil {
				continue // someone else's packet, or not ours to answer
			}
			return addr, nil
		}
	}
}

// Pending matches responses for a socket that already has a reader. The
// caller registers a transaction with Expect, sends Request itself from that
// socket, and the reader calls Deliver for packets where Is is true; with a
// SO_REUSEPORT group the reply may reach any socket of the group. Safe for
// concurrent use.
type Pending struct {
	mu      sync.Mutex
	waiting map[TxID]chan netip.AddrPort
}

// Expect registers tx. The returned channel gets the mapped address once.
func (p *Pending) Expect(tx TxID) <-chan netip.AddrPort {
	ch := make(chan netip.AddrPort, 1)
	p.mu.Lock()
	if p.waiting == nil {
		p.waiting = map[TxID]chan netip.AddrPort{}
	}
	p.waiting[tx] = ch
	p.mu.Unlock()
	return ch
}

// Forget drops tx, e.g. after a timeout.
func (p *Pending) Forget(tx TxID) {
	p.mu.Lock()
	delete(p.waiting, tx)
	p.mu.Unlock()
}

// Deliver hands a response to whoever expects it, without blocking, and
// reports whether pkt answered a registered transaction. Unexpected or
// malformed STUN packets are dropped.
func (p *Pending) Deliver(pkt []byte) bool {
	tx, addr, err := ParseResponse(pkt)
	if err != nil {
		return false
	}
	p.mu.Lock()
	ch, ok := p.waiting[tx]
	delete(p.waiting, tx)
	p.mu.Unlock()
	if !ok {
		return false
	}
	ch <- addr // buffered and delivered at most once: never blocks
	return true
}
