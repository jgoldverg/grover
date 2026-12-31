package relay

import (
	"net"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/dataport"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/udpwire"
	"github.com/jgoldverg/grover/internal/wire"
)

func udpSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func dataPacket(t *testing.T) []byte {
	t.Helper()
	buf := make([]byte, 64)
	n, err := udpwire.EncodeDataPacketInPlace(buf, 7, 1, 0, 0, 8)
	if err != nil {
		t.Fatal(err)
	}
	return buf[:n]
}

// A forward whose next hop checks in sends only to the address a check-in
// with the right secret came from.
func TestCheckInNeedsTheSecret(t *testing.T) {
	ports, err := dataport.New(dataport.Options{BindHost: "127.0.0.1", AdvertiseHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(ports, Buffers{})
	defer m.Close()
	fw, err := m.Create(&pb.CreateForwardRequest{Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP, EgressFromReceiver: true})
	if err != nil {
		t.Fatal(err)
	}
	if fw.GetCheckIn().GetPort() == 0 || len(fw.GetCheckInSecret()) != wire.TokenLen || fw.GetEgress() != nil {
		t.Fatalf("forward: check_in %v, secret %d bytes, egress %v", fw.GetCheckIn(), len(fw.GetCheckInSecret()), fw.GetEgress())
	}
	relaySocket := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(fw.GetCheckIn().GetPort())}
	ingress := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(fw.GetIngress().GetPort())}
	sender, receiver, intruder := udpSocket(t), udpSocket(t), udpSocket(t)

	gets := func(c *net.UDPConn) bool {
		_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		buf := make([]byte, 2048)
		n, err := c.Read(buf)
		return err == nil && udpwire.IsDataPacket(buf[:n])
	}
	send := func() {
		if _, err := sender.WriteToUDP(dataPacket(t), ingress); err != nil {
			t.Fatal(err)
		}
	}

	wrong, _ := wire.EncodeUDPCheckIn(wire.NewToken())
	_, _ = intruder.WriteToUDP(wrong, relaySocket)
	time.Sleep(50 * time.Millisecond)
	send()
	if gets(intruder) || gets(receiver) {
		t.Fatal("data went somewhere before a check-in with the right secret")
	}

	right, _ := wire.EncodeUDPCheckIn(fw.GetCheckInSecret())
	_, _ = receiver.WriteToUDP(right, relaySocket)
	time.Sleep(50 * time.Millisecond)
	send()
	if !gets(receiver) {
		t.Fatal("the receiver that checked in with the secret gets nothing")
	}
	send()
	if gets(intruder) {
		t.Fatal("the intruder gets data")
	}
	if f, _ := m.Get(fw.ForwardId); f.GetStats().GetErrors() == 0 {
		t.Fatal("a wrong check-in should count as an error")
	}
}
