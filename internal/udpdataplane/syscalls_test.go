//go:build linux || darwin

package udpdataplane

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
)

// countingTransport counts what the sender asks of the socket.
type countingTransport struct {
	*UDPConnTransport
	batches, batchPackets, singles, polls, pollHits, reads int
}

func (c *countingTransport) WriteBatch(p [][]byte) (int, error) {
	c.batches++
	c.batchPackets += len(p)
	return c.UDPConnTransport.WriteBatch(p)
}
func (c *countingTransport) WritePacket(p []byte, a *net.UDPAddr) (int, error) {
	c.singles++
	return c.UDPConnTransport.WritePacket(p, a)
}
func (c *countingTransport) PollPacket(b []byte) (int, error) {
	c.polls++
	n, err := c.UDPConnTransport.PollPacket(b)
	if err == nil {
		c.pollHits++
	}
	return n, err
}
func (c *countingTransport) ReadPacket(b []byte) (int, *net.UDPAddr, error) {
	c.reads++
	return c.UDPConnTransport.ReadPacket(b)
}

// The sender batches sends and polls for ACKs only every so often. With BBR
// it once flushed and polled after every packet near a full window: two
// syscalls per packet instead of about one per ten.
func TestSenderSyscallsPerPacket(t *testing.T) {
	for _, flow := range []string{"fixed", "bbr"} {
		recvConn, _ := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		sendConn, _ := net.DialUDP("udp", nil, recvConn.LocalAddr().(*net.UDPAddr))
		const size = 200 << 20
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		done := make(chan error, 1)
		go func() {
			done <- Receive(ctx, ReceiveConfig{Streams: map[uint32]Transport{1: NewUDPConnTransport(recvConn)}, SessionKey: 7,
				ExpectedSize: size, Linger: -1, Collector: new(metrics.Counters)}, discardAt{})
		}()
		ct := &countingTransport{UDPConnTransport: NewUDPConnTransport(sendConn)}
		start := time.Now()
		_, err := Send(ctx, SendConfig{Transport: ct, SessionKey: 7, StreamID: 1, MTU: 8972, FlowControl: flow,
			WindowPackets: 4096, Collector: new(metrics.Counters)}, OneChunk(0, bytes.NewReader(make([]byte, size))))
		if err != nil {
			t.Fatal(err)
		}
		<-done
		cancel()
		pkts := size / (8972 - 26 - 4)
		t.Logf("%s: %v, %d packets: %d sendmmsg (%.1f pkts each), %d single sends, %d polls (%d found an ACK), %d blocking reads; syscalls/packet %.2f",
			flow, time.Since(start).Round(time.Millisecond), pkts, ct.batches, float64(ct.batchPackets)/float64(max(ct.batches, 1)),
			ct.singles, ct.polls, ct.pollHits, ct.reads, float64(ct.batches+ct.singles+ct.polls+ct.reads)/float64(pkts))
		if perPacket := float64(ct.batches+ct.singles+ct.polls+ct.reads) / float64(pkts); perPacket > 0.3 {
			t.Errorf("%s: %.2f syscalls per packet", flow, perPacket)
		}
		_ = sendConn.Close()
		_ = recvConn.Close()
	}
}
