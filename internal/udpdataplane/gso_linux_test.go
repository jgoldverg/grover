package udpdataplane

import (
	"net"
	"testing"
	"time"
)

// One GSO send of three full packets and a short one arrives as four
// datagrams, each exactly one packet.
func TestWriteGSOArrivesAsSeparateDatagrams(t *testing.T) {
	recv, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer recv.Close()
	conn, err := net.DialUDP("udp", nil, recv.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const seg = 1000
	group := [][]byte{make([]byte, seg), make([]byte, seg), make([]byte, seg), make([]byte, 300)}
	for i, p := range group {
		p[0] = byte(i + 1)
	}
	tr := NewUDPConnTransport(conn)
	if n, err := tr.WriteGSO([][][]byte{group}, seg); err != nil || n != 1 {
		if gsoUnsupported(err) {
			t.Skipf("kernel without UDP GSO: %v", err)
		}
		t.Fatalf("sent %d groups: %v", n, err)
	}
	buf := make([]byte, 65536)
	for i, want := range []int{seg, seg, seg, 300} {
		_ = recv.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, err := recv.Read(buf)
		if err != nil || n != want || buf[0] != byte(i+1) {
			t.Fatalf("datagram %d: %d bytes starting %d (%v), want %d starting %d", i, n, buf[0], err, want, i+1)
		}
	}
}

func TestUDPSegmentCmsg(t *testing.T) {
	b := udpSegmentCmsg(8972)
	if len(b) == 0 {
		t.Fatal("empty control message")
	}
}
