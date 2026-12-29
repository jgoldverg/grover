package udpdataplane

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
)

// sharedChunks hands out fixed-size chunks of data to whichever stream asks.
type sharedChunks struct {
	mu    sync.Mutex
	data  []byte
	chunk int
	next  int
}

func (c *sharedChunks) Next() (uint64, io.Reader, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.next >= len(c.data) {
		return 0, nil, io.EOF
	}
	off := c.next
	end := min(off+c.chunk, len(c.data))
	c.next = end
	return uint64(off), bytes.NewReader(c.data[off:end]), nil
}

// Two streams share one chunk source: each takes whatever chunk is next, its
// sequence numbers continuing across chunks, and the file arrives intact.
func TestStreamsShareChunks(t *testing.T) {
	const size, chunk = 3<<20 + 12345, 256 << 10 // the last chunk is short
	data := make([]byte, size)
	r := rand.New(rand.NewPCG(3, 4))
	for i := range data {
		data[i] = byte(r.Uint32())
	}
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	recv1, recv2 := listen(), listen()
	dst := newRecordingWriterAt()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Receive(ctx, ReceiveConfig{Streams: map[uint32]Transport{1: NewUDPConnTransport(recv1), 2: NewUDPConnTransport(recv2)},
			SessionKey: 7, ExpectedSize: size, Linger: -1, Collector: new(metrics.Counters)}, dst)
	}()
	source := &sharedChunks{data: data, chunk: chunk}
	var wg sync.WaitGroup
	sent := make([]uint64, 2)
	for i, to := range []*net.UDPConn{recv1, recv2} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.DialUDP("udp", nil, to.LocalAddr().(*net.UDPAddr))
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			n, err := Send(ctx, SendConfig{Transport: NewUDPConnTransport(conn), SessionKey: 7, StreamID: uint32(i + 1),
				MTU: 8972, WindowPackets: 256, Collector: new(metrics.Counters)}, source)
			if err != nil {
				t.Error(err)
			}
			sent[i] = n
		}()
	}
	wg.Wait()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if sent[0]+sent[1] != size || sent[0] == 0 || sent[1] == 0 {
		t.Fatalf("streams sent %d and %d of %d bytes; both should take chunks", sent[0], sent[1], size)
	}
	if !bytes.Equal([]byte(dst.file(size)), data) {
		t.Fatal("the received file differs")
	}
}
