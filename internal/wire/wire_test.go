package wire

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/netip"
	"reflect"
	"testing"
)

func TestHelloRoundTrip(t *testing.T) {
	tok := NewToken()
	var buf bytes.Buffer
	if err := WriteHello(&buf, tok); err != nil {
		t.Fatal(err)
	}
	got, err := ReadHello(&buf)
	if err != nil || !TokenEqual(got, tok) {
		t.Fatalf("hello: %v %x", err, got)
	}
	if TokenEqual(got, NewToken()) {
		t.Fatal("different tokens compared equal")
	}
	buf.Reset()
	_ = WriteHelloStatus(&buf, false)
	if err := ReadHelloStatus(&buf); err == nil {
		t.Fatal("rejected hello should error")
	}
}

func TestRangeHeaderRoundTrip(t *testing.T) {
	h := RangeHeader{JobID: "j", RouteID: "r", Destination: "/dst", RelativePath: "a/b.bin", StreamID: 3, FileSize: 100, Offset: 40, Length: 60}
	enc, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(bytes.NewReader(enc))
	got, err := ReadRangeHeader(r)
	if err != nil || got != h {
		t.Fatalf("got %+v err %v", got, err)
	}
	if _, err := ReadRangeHeader(r); err != io.EOF {
		t.Fatalf("clean end should be io.EOF, got %v", err)
	}
	if _, err := (RangeHeader{FileSize: 10, Offset: 5, Length: 6}).Encode(); err == nil {
		t.Fatal("range past end of file should fail")
	}
}

func TestRangeReply(t *testing.T) {
	var buf bytes.Buffer
	_ = WriteRangeReply(&buf, nil)
	_ = WriteRangeReply(&buf, errors.New("disk full"))
	if err := ReadRangeReply(&buf); err != nil {
		t.Fatal(err)
	}
	err := ReadRangeReply(&buf)
	if !errors.Is(err, ErrRemote) || err.Error() != "destination error: disk full" {
		t.Fatalf("got %v", err)
	}
}

func TestUDPStartRoundTrip(t *testing.T) {
	s := UDPStartPacket{SessionKey: 42, Token: NewToken(), FileSize: 9, StreamIDs: []uint32{1, 2}, AckEveryPackets: 64, AckEveryMs: 2, JobID: "j", RouteID: "r", Destination: "/d", RelativePath: "x"}
	enc, err := s.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := DecodeUDPStart(enc)
	if !ok || err != nil || !reflect.DeepEqual(got, s) {
		t.Fatalf("got %+v ok=%v err=%v", got, ok, err)
	}
	if key, ok := RoutingKey(enc, true); !ok || key != 42 {
		t.Fatal("relay ingress routing key")
	}
	if _, ok := RoutingKey(enc, false); ok {
		t.Fatal("start is not an egress packet")
	}
	done := EncodeUDPControl(UDPDone, 42, "")
	if key, ok := RoutingKey(done, false); !ok || key != 42 {
		t.Fatal("relay egress routing key")
	}
	e := EncodeUDPControl(UDPError, 7, "nope")
	if UDPErrorMessage(e) != "nope" {
		t.Fatal("error message")
	}
	if _, ok, _ := DecodeUDPStart([]byte{1, 1, 0}); ok {
		t.Fatal("data packet misdetected as start")
	}
}

func TestUDPPing(t *testing.T) {
	token := NewToken()
	p, err := EncodeUDPPing(42, token)
	if err != nil {
		t.Fatal(err)
	}
	if len(p) != udpPrefixLen+TokenLen {
		t.Fatalf("minimal ping is %d bytes", len(p))
	}
	key, got, ok := DecodeUDPPing(p)
	if !ok || key != 42 || !TokenEqual(got, token) {
		t.Fatalf("decode = %d %x %v", key, got, ok)
	}
	if _, err := EncodeUDPPing(1, token[:3]); err == nil {
		t.Fatal("short token accepted")
	}
	if _, _, ok := DecodeUDPPing(p[:udpPrefixLen+TokenLen-1]); ok {
		t.Fatal("truncated ping decoded")
	}
	if _, _, ok := DecodeUDPPing(EncodeUDPControl(UDPPong, 42, "")); ok {
		t.Fatal("pong decoded as ping")
	}
	if kind, key, ok := PeekUDPControl(EncodeUDPControl(UDPPong, 42, "")); !ok || kind != UDPPong || key != 42 {
		t.Fatal("pong does not peek")
	}
	// Relays route by key only for START (toward the receiver) and replies;
	// NAT traversal packets never look like START.
	if _, ok := RoutingKey(p, true); ok {
		t.Fatal("ping routed as START")
	}
}

func TestUDPPunchReq(t *testing.T) {
	token := NewToken()
	addrs := []netip.AddrPort{netip.MustParseAddrPort("174.62.117.210:61234"), netip.MustParseAddrPort("128.205.220.164:30011")}
	p, err := EncodeUDPPunchReq(9, token, addrs)
	if err != nil {
		t.Fatal(err)
	}
	key, got, out, ok := DecodeUDPPunchReq(p)
	if !ok || key != 9 || !TokenEqual(got, token) || !reflect.DeepEqual(out, addrs) {
		t.Fatalf("decode = %d %x %v %v", key, got, out, ok)
	}
	if _, _, _, ok := DecodeUDPPunchReq(p[:len(p)-1]); ok {
		t.Fatal("truncated request decoded")
	}
	many := make([]netip.AddrPort, MaxPunchAddrs+1)
	for i := range many {
		many[i] = addrs[0]
	}
	if _, err := EncodeUDPPunchReq(1, token, many); err == nil {
		t.Fatal("too many addresses accepted")
	}
	if full, err := EncodeUDPPunchReq(1, token, many[:MaxPunchAddrs]); err != nil || len(full) > 1472 {
		t.Fatalf("a full request is %d bytes (%v); it must fit one Ethernet frame", len(full), err)
	}
	if _, err := EncodeUDPPunchReq(1, token, []netip.AddrPort{netip.MustParseAddrPort("[::1]:5")}); err == nil {
		t.Fatal("IPv6 address accepted")
	}
}

func TestUDPCheckIn(t *testing.T) {
	secret := NewToken()
	p, err := EncodeUDPCheckIn(secret)
	if err != nil {
		t.Fatal(err)
	}
	if len(p) != 29 || string(p[:8]) != "GRVRUDP2" || p[8] != UDPCheckIn {
		t.Fatalf("check-in packet % x", p)
	}
	got, ok := DecodeUDPCheckIn(p)
	if !ok || !TokenEqual(got, secret) {
		t.Fatal("check-in does not decode")
	}
	if _, ok := DecodeUDPCheckIn(p[:28]); ok {
		t.Fatal("short check-in decoded")
	}
	if _, ok := DecodeUDPCheckIn(append(p, 0)); ok {
		t.Fatal("long check-in decoded")
	}
	if _, err := EncodeUDPCheckIn(secret[:4]); err == nil {
		t.Fatal("short secret accepted")
	}
}
