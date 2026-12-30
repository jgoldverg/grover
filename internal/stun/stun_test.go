package stun

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// rfc5769IPv4 is the sample IPv4 response from RFC 5769 §2.2, which maps to
// 192.0.2.1:32853. Its SOFTWARE, MESSAGE-INTEGRITY and FINGERPRINT attributes
// must be skipped.
const rfc5769IPv4 = "0101003c2112a442b7e7a701bc34d686fa87dfae" +
	"8022000b7465737420766563746f7220" +
	"002000080001a147e112a643" +
	"000800142b91f599fd9e90c38c7489f92af9ba53f06be7d7" +
	"80280004c07d4c96"

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestParseRFC5769Sample(t *testing.T) {
	tx, addr, err := ParseResponse(mustHex(t, rfc5769IPv4))
	if err != nil {
		t.Fatal(err)
	}
	if want := netip.MustParseAddrPort("192.0.2.1:32853"); addr != want {
		t.Fatalf("addr = %v, want %v", addr, want)
	}
	if hex.EncodeToString(tx[:]) != "b7e7a701bc34d686fa87dfae" {
		t.Fatalf("tx = %x", tx)
	}
}

func TestRequest(t *testing.T) {
	tx := NewTxID()
	req := Request(tx)
	if len(req) != headerLen || !Is(req) {
		t.Fatalf("request %x is not a 20-byte STUN message", req)
	}
	if binary.BigEndian.Uint16(req) != typeBindingRequest || binary.BigEndian.Uint16(req[2:]) != 0 {
		t.Fatalf("bad type/length in %x", req)
	}
	if TxID(req[8:]) != tx {
		t.Fatal("transaction id not copied")
	}
	if NewTxID() == tx {
		t.Fatal("transaction ids repeat")
	}
}

func TestIsRejectsGroverPackets(t *testing.T) {
	data := make([]byte, 64)
	data[0], data[1] = 1, 1 // udpwire Version, KindData: same first bytes as a Binding success
	binary.BigEndian.PutUint32(data[2:], 0xdeadbeef)
	if Is(data) {
		t.Fatal("grover data packet taken for STUN")
	}
	if Is([]byte("GRVRUDP2\x01\x00\x00\x00\x01 and some more bytes")) {
		t.Fatal("grover control packet taken for STUN")
	}
	if Is(Request(NewTxID())[:19]) {
		t.Fatal("short packet taken for STUN")
	}
}

// response builds a Binding response with the given type and attributes.
func response(typ uint16, tx TxID, attrs ...[]byte) []byte {
	var body []byte
	for _, a := range attrs {
		body = append(body, a...)
	}
	b := make([]byte, headerLen, headerLen+len(body))
	binary.BigEndian.PutUint16(b, typ)
	binary.BigEndian.PutUint16(b[2:], uint16(len(body)))
	binary.BigEndian.PutUint32(b[4:], magicCookie)
	copy(b[8:], tx[:])
	return append(b, body...)
}

func attr(typ uint16, value []byte) []byte {
	b := binary.BigEndian.AppendUint16(nil, typ)
	b = binary.BigEndian.AppendUint16(b, uint16(len(value)))
	b = append(b, value...)
	return append(b, make([]byte, -len(value)&3)...)
}

func addrValue(addr netip.AddrPort, xor bool) []byte {
	port, ip := addr.Port(), binary.BigEndian.Uint32(addr.Addr().AsSlice())
	if xor {
		port ^= magicCookie >> 16
		ip ^= magicCookie
	}
	v := []byte{0, familyIPv4}
	v = binary.BigEndian.AppendUint16(v, port)
	return binary.BigEndian.AppendUint32(v, ip)
}

func TestParseResponse(t *testing.T) {
	tx := NewTxID()
	a := netip.MustParseAddrPort("203.0.113.7:61234")
	b := netip.MustParseAddrPort("198.51.100.9:4000")
	ipv6 := append([]byte{0, 0x02, 0, 1}, make([]byte, 16)...)

	cases := []struct {
		name string
		pkt  []byte
		want netip.AddrPort
		err  error
	}{
		{"xor mapped", response(typeBindingSuccess, tx, attr(attrXORMappedAddress, addrValue(a, true))), a, nil},
		{"mapped only", response(typeBindingSuccess, tx, attr(attrMappedAddress, addrValue(b, false))), b, nil},
		{"xor preferred", response(typeBindingSuccess, tx,
			attr(attrMappedAddress, addrValue(b, false)), attr(attrXORMappedAddress, addrValue(a, true))), a, nil},
		{"unknown attribute skipped", response(typeBindingSuccess, tx,
			attr(0x8022, []byte("odd")), attr(attrXORMappedAddress, addrValue(a, true))), a, nil},
		{"ipv6 only", response(typeBindingSuccess, tx, attr(attrXORMappedAddress, ipv6)), netip.AddrPort{}, ErrNoAddress},
		{"no address", response(typeBindingSuccess, tx), netip.AddrPort{}, ErrNoAddress},
		{"error response", response(0x0111, tx, attr(attrXORMappedAddress, addrValue(a, true))), netip.AddrPort{}, ErrNotSuccess},
		{"not stun", []byte("GRVRUDP2 not stun at all"), netip.AddrPort{}, ErrNotSTUN},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, addr, err := ParseResponse(c.pkt)
			if !errors.Is(err, c.err) {
				t.Fatalf("err = %v, want %v", err, c.err)
			}
			if addr != c.want {
				t.Fatalf("addr = %v, want %v", addr, c.want)
			}
			if c.err == nil && got != tx {
				t.Fatal("wrong transaction id")
			}
		})
	}
}

func TestParseResponseTruncated(t *testing.T) {
	tx := NewTxID()
	full := response(typeBindingSuccess, tx, attr(attrXORMappedAddress, addrValue(netip.MustParseAddrPort("203.0.113.7:1"), true)))

	short := append([]byte(nil), full[:len(full)-3]...) // header length now exceeds the packet
	if _, _, err := ParseResponse(short); !errors.Is(err, ErrNotSTUN) {
		t.Fatalf("short packet: err = %v", err)
	}
	lying := append([]byte(nil), full...)
	binary.BigEndian.PutUint16(lying[headerLen+2:], 40) // attribute claims more than the message holds
	if _, _, err := ParseResponse(lying); !errors.Is(err, ErrNotSTUN) || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("truncated attribute: err = %v", err)
	}
}

// fakeServer answers Binding requests with the address it saw them from. With
// decoy set it first sends a response with another transaction id.
func fakeServer(t *testing.T, decoy bool) string {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if !Is(buf[:n]) || binary.BigEndian.Uint16(buf) != typeBindingRequest {
				continue
			}
			tx := TxID(buf[8:headerLen])
			seen := from.AddrPort()
			seen = netip.AddrPortFrom(seen.Addr().Unmap(), seen.Port())
			if decoy {
				wrong := netip.AddrPortFrom(seen.Addr(), seen.Port()+1)
				_, _ = conn.WriteToUDP(response(typeBindingSuccess, NewTxID(), attr(attrXORMappedAddress, addrValue(wrong, true))), from)
			}
			_, _ = conn.WriteToUDP(response(typeBindingSuccess, tx, attr(attrXORMappedAddress, addrValue(seen, true))), from)
		}
	}()
	return conn.LocalAddr().String()
}

func localConn(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestQuery(t *testing.T) {
	for _, decoy := range []bool{false, true} {
		server := fakeServer(t, decoy)
		conn := localConn(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		addr, err := Query(ctx, conn, server)
		cancel()
		if err != nil {
			t.Fatalf("decoy=%v: %v", decoy, err)
		}
		if want := conn.LocalAddr().(*net.UDPAddr).AddrPort(); addr != want {
			t.Fatalf("decoy=%v: addr = %v, want %v", decoy, addr, want)
		}
	}
}

func TestQueryGivesUp(t *testing.T) {
	silent := localConn(t) // reads nothing, answers nothing
	conn := localConn(t)
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Query(ctx, conn, silent.LocalAddr().String())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("Query did not stop at the context deadline")
	}
}

func TestPending(t *testing.T) {
	var p Pending
	a := netip.MustParseAddrPort("203.0.113.7:61234")
	tx := NewTxID()
	ch := p.Expect(tx)
	reply := response(typeBindingSuccess, tx, attr(attrXORMappedAddress, addrValue(a, true)))

	if !p.Deliver(reply) {
		t.Fatal("expected reply not delivered")
	}
	if got := <-ch; got != a {
		t.Fatalf("got %v, want %v", got, a)
	}
	if p.Deliver(reply) {
		t.Fatal("a second copy of the reply was delivered")
	}
	if p.Deliver(response(typeBindingSuccess, NewTxID(), attr(attrXORMappedAddress, addrValue(a, true)))) {
		t.Fatal("unexpected reply delivered")
	}
	if p.Deliver([]byte("not stun")) {
		t.Fatal("garbage delivered")
	}

	other := NewTxID()
	p.Expect(other)
	p.Forget(other)
	if p.Deliver(response(typeBindingSuccess, other, attr(attrXORMappedAddress, addrValue(a, true)))) {
		t.Fatal("forgotten transaction delivered")
	}
}
