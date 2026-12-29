package udpdataplane

import (
	"net"
	"testing"
	"time"
)

// Zero-copy sends work and their notices drain. Over loopback the kernel
// copies anyway, and the notices say so.
func TestZeroCopyOverLoopbackReportsCopied(t *testing.T) {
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
	tr := NewUDPConnTransport(conn)
	if err := tr.EnableZeroCopy(); err != nil {
		t.Skipf("kernel without UDP zero-copy: %v", err)
	}
	packets := [][]byte{make([]byte, 1000), make([]byte, 1000)}
	if _, err := tr.WriteBatch(packets); err != nil {
		t.Fatal(err)
	}
	copied := false
	for i := 0; i < 50 && !copied; i++ {
		if copied, err = tr.DrainZeroCopy(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !copied {
		t.Fatal("no 'copied' notice for a loopback send")
	}
	if _, err := tr.DrainZeroCopy(); err != nil {
		t.Fatalf("draining an empty queue: %v", err)
	}
}
