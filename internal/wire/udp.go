package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"

	"github.com/jgoldverg/grover/internal/udpwire"
)

// UDP control packets share the destination's data socket with udpwire data
// and status packets. Every control packet starts with
//
//	"GRVRUDP2" | kind u8 | session key u32
//
// Relays use only that prefix (see RoutingKey). Data/status packets start with
// udpwire.Version (1), so the two never collide.
const (
	udpMagic           = "GRVRUDP2"
	udpPrefixLen       = len(udpMagic) + 1 + 4
	maxUDPPayload      = udpwire.MaxDatagram
	UDPStart      byte = 1 // sender -> receiver: open a file session (resent until READY/DONE)
	UDPReady      byte = 2 // receiver -> sender: session accepted, send data
	UDPDone       byte = 3 // receiver -> sender: file complete and synced
	UDPError      byte = 4 // receiver -> sender: session rejected or failed; body is a message

	// NAT traversal (punched sessions). None of these create state.
	UDPPunch byte = 5 // either way: opens a NAT/firewall entry toward the peer; dropped on arrival
	UDPPing  byte = 6 // sender -> receiver: token [16]; answered with PONG if the token matches
	UDPPong  byte = 7 // receiver -> sender: echoes the PING's key
	// sender -> receiver: token [16] | count u16 | count x (IPv4 [4] | port u16):
	// send PUNCH to these addresses. Answered with PUNCHED (same key) if the
	// token matches.
	UDPPunchReq byte = 8
	UDPPunched  byte = 9
	// receiver -> relay: secret [16]. A relay whose next hop cannot be reached
	// first sends that hop's data to wherever a check-in with the right secret
	// came from. Never forwarded.
	UDPCheckIn byte = 10

	// MaxPunchAddrs keeps a PUNCH_REQ within one 1500-byte Ethernet frame.
	MaxPunchAddrs = 200
)

// UDPStart describes one file. The receiver writes into
// Destination/RelativePath and expects data on the listed stream ids.
type UDPStartPacket struct {
	SessionKey uint32
	Token      []byte
	FileSize   uint64
	StreamIDs  []uint32
	// Receiver-side tuning for this file; zero means the receiver's default.
	AckEveryPackets uint32
	AckEveryMs      uint32
	JobID           string
	RouteID         string
	Destination     string
	RelativePath    string
}

func (s UDPStartPacket) Encode() ([]byte, error) {
	if len(s.Token) != TokenLen {
		return nil, fmt.Errorf("token must be %d bytes", TokenLen)
	}
	if len(s.StreamIDs) == 0 || len(s.StreamIDs) > 1024 {
		return nil, fmt.Errorf("stream count must be 1-1024, got %d", len(s.StreamIDs))
	}
	strs := []string{s.JobID, s.RouteID, s.Destination, s.RelativePath}
	buf := appendUDPPrefix(nil, UDPStart, s.SessionKey)
	buf = append(buf, s.Token...)
	buf = binary.BigEndian.AppendUint64(buf, s.FileSize)
	buf = binary.BigEndian.AppendUint32(buf, s.AckEveryPackets)
	buf = binary.BigEndian.AppendUint32(buf, s.AckEveryMs)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(s.StreamIDs)))
	for _, id := range s.StreamIDs {
		if id == 0 {
			return nil, errors.New("stream id must be non-zero")
		}
		buf = binary.BigEndian.AppendUint32(buf, id)
	}
	for _, str := range strs {
		if len(str) > maxString {
			return nil, errors.New("udp start field too long")
		}
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(str)))
	}
	for _, str := range strs {
		buf = append(buf, str...)
	}
	if len(buf) > maxUDPPayload {
		return nil, fmt.Errorf("udp start packet is %d bytes, exceeds datagram limit", len(buf))
	}
	return buf, nil
}

// DecodeUDPStart parses a START packet. ok=false means p is not a START packet.
func DecodeUDPStart(p []byte) (s UDPStartPacket, ok bool, err error) {
	kind, key, ok := PeekUDPControl(p)
	if !ok || kind != UDPStart {
		return s, false, nil
	}
	s.SessionKey = key
	b := p[udpPrefixLen:]
	need := func(n int) error {
		if len(b) < n {
			return errors.New("truncated udp start packet")
		}
		return nil
	}
	if err := need(TokenLen + 8 + 4 + 4 + 2); err != nil {
		return s, true, err
	}
	s.Token = append([]byte(nil), b[:TokenLen]...)
	b = b[TokenLen:]
	s.FileSize = binary.BigEndian.Uint64(b)
	s.AckEveryPackets = binary.BigEndian.Uint32(b[8:])
	s.AckEveryMs = binary.BigEndian.Uint32(b[12:])
	n := int(binary.BigEndian.Uint16(b[16:]))
	b = b[18:]
	if n == 0 {
		return s, true, errors.New("udp start packet has no streams")
	}
	if err := need(n*4 + 8); err != nil {
		return s, true, err
	}
	s.StreamIDs = make([]uint32, n)
	for i := range s.StreamIDs {
		s.StreamIDs[i] = binary.BigEndian.Uint32(b[i*4:])
		if s.StreamIDs[i] == 0 {
			return s, true, errors.New("udp start packet has stream id 0")
		}
	}
	b = b[n*4:]
	lens := [4]int{}
	total := 0
	for i := range lens {
		lens[i] = int(binary.BigEndian.Uint16(b[i*2:]))
		total += lens[i]
	}
	b = b[8:]
	if len(b) != total {
		return s, true, errors.New("udp start packet string lengths do not match")
	}
	strs := make([]string, 4)
	for i, l := range lens {
		strs[i] = string(b[:l])
		b = b[l:]
	}
	s.JobID, s.RouteID, s.Destination, s.RelativePath = strs[0], strs[1], strs[2], strs[3]
	return s, true, nil
}

// EncodeUDPPing builds a PING for key carrying token.
func EncodeUDPPing(key uint32, token []byte) ([]byte, error) {
	if len(token) != TokenLen {
		return nil, fmt.Errorf("token must be %d bytes", TokenLen)
	}
	return append(appendUDPPrefix(make([]byte, 0, udpPrefixLen+TokenLen), UDPPing, key), token...), nil
}

// DecodeUDPPing returns the key and token of a PING. ok=false means p is not
// a well-formed PING.
func DecodeUDPPing(p []byte) (key uint32, token []byte, ok bool) {
	kind, key, ok := PeekUDPControl(p)
	if !ok || kind != UDPPing || len(p) < udpPrefixLen+TokenLen {
		return 0, nil, false
	}
	return key, p[udpPrefixLen : udpPrefixLen+TokenLen], true
}

// EncodeUDPPunchReq asks the receiver to send PUNCH to each of addrs (IPv4).
func EncodeUDPPunchReq(key uint32, token []byte, addrs []netip.AddrPort) ([]byte, error) {
	if len(token) != TokenLen {
		return nil, fmt.Errorf("token must be %d bytes", TokenLen)
	}
	if len(addrs) == 0 || len(addrs) > MaxPunchAddrs {
		return nil, fmt.Errorf("punch request needs 1-%d addresses, got %d", MaxPunchAddrs, len(addrs))
	}
	buf := appendUDPPrefix(make([]byte, 0, udpPrefixLen+TokenLen+2+6*len(addrs)), UDPPunchReq, key)
	buf = append(buf, token...)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(addrs)))
	for _, a := range addrs {
		if !a.Addr().Is4() {
			return nil, fmt.Errorf("punch request address %s is not IPv4", a)
		}
		ip := a.Addr().As4()
		buf = append(buf, ip[:]...)
		buf = binary.BigEndian.AppendUint16(buf, a.Port())
	}
	return buf, nil
}

// DecodeUDPPunchReq parses a PUNCH_REQ. ok=false means p is not a well-formed one.
func DecodeUDPPunchReq(p []byte) (key uint32, token []byte, addrs []netip.AddrPort, ok bool) {
	kind, key, ok := PeekUDPControl(p)
	if !ok || kind != UDPPunchReq || len(p) < udpPrefixLen+TokenLen+2 {
		return 0, nil, nil, false
	}
	b := p[udpPrefixLen:]
	token, b = b[:TokenLen], b[TokenLen:]
	n := int(binary.BigEndian.Uint16(b))
	b = b[2:]
	if n == 0 || n > MaxPunchAddrs || len(b) != 6*n {
		return 0, nil, nil, false
	}
	addrs = make([]netip.AddrPort, n)
	for i := range addrs {
		addrs[i] = netip.AddrPortFrom(netip.AddrFrom4([4]byte(b[:4])), binary.BigEndian.Uint16(b[4:]))
		b = b[6:]
	}
	return key, token, addrs, true
}

// EncodeUDPCheckIn builds a check-in packet: the 13-byte control prefix (kind
// 10, key 0) followed by the 16-byte secret, 29 bytes in all.
func EncodeUDPCheckIn(secret []byte) ([]byte, error) {
	if len(secret) != TokenLen {
		return nil, fmt.Errorf("check-in secret must be %d bytes", TokenLen)
	}
	return append(appendUDPPrefix(make([]byte, 0, udpPrefixLen+TokenLen), UDPCheckIn, 0), secret...), nil
}

// DecodeUDPCheckIn returns a check-in packet's secret. ok=false means p is not
// a well-formed check-in.
func DecodeUDPCheckIn(p []byte) (secret []byte, ok bool) {
	kind, _, ok := PeekUDPControl(p)
	if !ok || kind != UDPCheckIn || len(p) != udpPrefixLen+TokenLen {
		return nil, false
	}
	return p[udpPrefixLen:], true
}

// EncodeUDPControl builds READY/DONE/PUNCH/PONG packets, or ERROR with a message.
func EncodeUDPControl(kind byte, key uint32, msg string) []byte {
	buf := appendUDPPrefix(nil, kind, key)
	if kind == UDPError {
		if len(msg) > 1024 {
			msg = msg[:1024]
		}
		buf = append(buf, msg...)
	}
	return buf
}

// PeekUDPControl returns the kind and session key of a control packet.
func PeekUDPControl(p []byte) (kind byte, key uint32, ok bool) {
	if len(p) < udpPrefixLen || string(p[:len(udpMagic)]) != udpMagic {
		return 0, 0, false
	}
	return p[len(udpMagic)], binary.BigEndian.Uint32(p[len(udpMagic)+1:]), true
}

// UDPErrorMessage returns the message carried by an ERROR packet.
func UDPErrorMessage(p []byte) string {
	if len(p) <= udpPrefixLen {
		return ""
	}
	return string(p[udpPrefixLen:])
}

// RoutingKey is what relays use: the session key of a control packet travelling
// toward the receiver (ingress: START) or back toward the sender (egress: the rest).
func RoutingKey(p []byte, ingress bool) (uint32, bool) {
	kind, key, ok := PeekUDPControl(p)
	if !ok {
		return 0, false
	}
	if ingress != (kind == UDPStart) {
		return 0, false
	}
	return key, true
}

func appendUDPPrefix(buf []byte, kind byte, key uint32) []byte {
	buf = append(buf, udpMagic...)
	buf = append(buf, kind)
	return binary.BigEndian.AppendUint32(buf, key)
}
