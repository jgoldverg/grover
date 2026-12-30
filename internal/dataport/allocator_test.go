package dataport

import (
	"net"
	"net/netip"
	"strconv"
	"testing"
)

func TestEphemeralAllocation(t *testing.T) {
	a, err := New(Options{BindHost: "127.0.0.1", AdvertiseHost: "example.test"})
	if err != nil {
		t.Fatal(err)
	}
	u, err := a.AllocateUDP()
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	if u.Port == 0 || u.UDP == nil || u.AdvertiseHost != "example.test" {
		t.Fatalf("bad udp lease: %+v", u)
	}
	tl, err := a.AllocateTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer tl.Close()
	if tl.Port == 0 || tl.TCP == nil {
		t.Fatalf("bad tcp lease: %+v", tl)
	}
}

func TestRangeAllocationReusesReleasedPorts(t *testing.T) {
	// Find two adjacent free ports.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := probe.Addr().(*net.TCPAddr).Port
	probe.Close()
	a, err := New(Options{BindHost: "127.0.0.1", MinPort: base, MaxPort: base})
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.AllocateTCP()
	if err != nil {
		t.Skipf("port %d not available: %v", base, err)
	}
	if _, err := a.AllocateTCP(); err == nil {
		t.Fatal("range of one should be exhausted")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	_ = first.Close() // idempotent
	again, err := a.AllocateTCP()
	if err != nil {
		t.Fatalf("released port should be reusable: %v", err)
	}
	defer again.Close()
	if strconv.Itoa(again.Port) != strconv.Itoa(base) {
		t.Fatalf("got port %d want %d", again.Port, base)
	}
}

func TestInvalidRange(t *testing.T) {
	if _, err := New(Options{MinPort: 10}); err == nil {
		t.Fatal("expected error")
	}
}

// A shared UDP lease is several sockets on one port where the kernel spreads
// flows across them (Linux, with a port range), and one socket otherwise.
func TestSharedUDPLease(t *testing.T) {
	ranged, err := New(Options{BindHost: "127.0.0.1", MinPort: 39100, MaxPort: 39120})
	if err != nil {
		t.Fatal(err)
	}
	l, err := ranged.AllocateUDPShared(4)
	if err != nil {
		t.Fatal(err)
	}
	want := 1
	if reusePortSpreads {
		want = 4
	}
	if len(l.Readers) != want || l.UDP != l.Readers[0] {
		t.Fatalf("got %d sockets, want %d", len(l.Readers), want)
	}
	for _, c := range l.Readers {
		if c.LocalAddr().(*net.UDPAddr).Port != l.Port {
			t.Fatalf("socket on %v, lease port %d", c.LocalAddr(), l.Port)
		}
	}
	// The port is groverd's until released, and every socket closes with it.
	next, err := ranged.AllocateUDPShared(4)
	if err != nil {
		t.Fatal(err)
	}
	if next.Port == l.Port {
		t.Fatal("a leased port was handed out again")
	}
	_ = next.Close()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	for _, c := range l.Readers {
		if _, err := c.WriteToUDP([]byte("x"), c.LocalAddr().(*net.UDPAddr)); err == nil {
			t.Fatal("a socket outlived its lease")
		}
	}

	// Without a range the OS picks the port, which reuse-port could share
	// with another group, so it is one socket.
	ephemeral, _ := New(Options{BindHost: "127.0.0.1"})
	e, err := ephemeral.AllocateUDPShared(4)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if len(e.Readers) != 1 {
		t.Fatalf("ephemeral port got %d sockets", len(e.Readers))
	}
}

func TestConnectUDPKeepsPort(t *testing.T) {
	a, err := New(Options{BindHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	l, err := a.AllocateUDP()
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	peer, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := l.ConnectUDP(peer.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.UDP.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	_, from, err := peer.ReadFromUDP(buf)
	if err != nil {
		t.Fatal(err)
	}
	if from.Port != l.Port {
		t.Fatalf("connected socket sends from port %d, lease is %d", from.Port, l.Port)
	}
	if len(l.Readers) != 1 || l.Readers[0] != l.UDP {
		t.Fatal("readers not updated")
	}
	if err := l.ConnectUDP(peer.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal("reconnecting a connected lease should work too:", err)
	}
}

func TestMTUOfLocalAddress(t *testing.T) {
	a, err := New(Options{BindHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	mtu, ok := a.MTU(netip.MustParseAddr("127.0.0.1"))
	if !ok || mtu < 1280 {
		t.Fatalf("loopback MTU = %d, %v (interfaces %v)", mtu, ok, a.InterfaceMTUs())
	}
	if _, ok := a.MTU(netip.MustParseAddr("192.0.2.77")); ok {
		t.Fatal("an address no interface has got an MTU")
	}
}
