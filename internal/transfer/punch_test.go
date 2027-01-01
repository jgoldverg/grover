package transfer

import (
	"context"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/dataport"
	"github.com/jgoldverg/grover/internal/stun"
	"github.com/jgoldverg/grover/internal/tuning"
	"github.com/jgoldverg/grover/internal/wire"
)

func listenLoopback(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// A destination data port answers PING only with its own token, and hands
// STUN replies (which start like data packets) to whoever asked.
func TestDataPortAnswersPingAndSTUN(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	port := listenLoopback(t)
	token := wire.NewToken()
	e := newUDPEndpoint(ctx, []*net.UDPConn{port}, token, newReceiver("", nil), tuning.Defaults())
	go e.serve()

	peer, err := net.DialUDP("udp4", nil, port.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := pingUntilPong(ctx, peer, token, time.Second); err != nil {
		t.Fatalf("ping with the right token: %v", err)
	}
	if err := pingUntilPong(ctx, peer, wire.NewToken(), 600*time.Millisecond); err == nil {
		t.Fatal("ping with a wrong token was answered")
	}

	// A STUN success arriving on the data port reaches the waiting request.
	want := netip.MustParseAddrPort("203.0.113.9:40000")
	tx := stun.NewTxID()
	got := e.stun.Expect(tx)
	resp := stunSuccess(tx, want)
	if _, err := listenLoopback(t).WriteToUDP(resp, port.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	select {
	case addr := <-got:
		if addr != want {
			t.Fatalf("stun reply %v, want %v", addr, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stun reply did not reach the waiting request")
	}
}

func stunSuccess(tx stun.TxID, addr netip.AddrPort) []byte {
	b := []byte{0x01, 0x01, 0, 12, 0x21, 0x12, 0xA4, 0x42}
	b = append(b, tx[:]...)
	ip := addr.Addr().As4()
	port := addr.Port() ^ 0x2112
	return append(b, 0, 0x20, 0, 8, 0, 1, byte(port>>8), byte(port),
		ip[0]^0x21, ip[1]^0x12, ip[2]^0xA4, ip[3]^0x42)
}

// Keepalive marks the path lost after rounds without PONGs on the control
// socket, and the session then refuses new files.
func TestKeepaliveNoticesLostPath(t *testing.T) {
	ports, err := dataport.New(dataport.Options{BindHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	silent := listenLoopback(t) // a destination that never answers
	ps := &punchedSockets{peer: silent.LocalAddr().(*net.UDPAddr), token: wire.NewToken(), free: make(chan int, maxPunchSockets), every: 20 * time.Millisecond}
	for i := range 3 {
		l, err := ports.AllocateUDP()
		if err != nil {
			t.Fatal(err)
		}
		if err := l.ConnectUDP(ps.peer); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			ps.ctrl = l
			continue
		}
		ps.data = append(ps.data, l)
		ps.free <- i - 1
	}
	defer ps.close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ps.keepalive(ctx)

	deadline := time.Now().Add(15 * time.Second)
	for ps.err() == nil && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if err := ps.err(); err == nil || !strings.Contains(err.Error(), "lost") {
		t.Fatalf("lost path not noticed: %v", err)
	}
	if _, _, err := ps.take(ctx, 1); err == nil {
		t.Fatal("a lost session still lends sockets")
	}
}

// A node behind a floating IP is offered at advertised-address:local-port as
// well as where STUN saw it, without repeats.
func TestPunchAddressesIncludeAdvertised(t *testing.T) {
	ports, err := dataport.New(dataport.Options{BindHost: "127.0.0.1", AdvertiseHost: "203.0.113.5"})
	if err != nil {
		t.Fatal(err)
	}
	a, _ := ports.AllocateUDP()
	b, _ := ports.AllocateUDP()
	defer a.Close()
	defer b.Close()
	ps := &punchedSockets{ports: ports}
	stunA := netip.MustParseAddrPort("203.0.113.5:61000")                           // NAT changed a's port
	stunB := netip.AddrPortFrom(netip.MustParseAddr("203.0.113.5"), uint16(b.Port)) // b kept its port
	got := ps.withAdvertised([]*dataport.Lease{a, b}, []netip.AddrPort{stunA, stunB})
	want := []netip.AddrPort{stunA, stunB, netip.AddrPortFrom(netip.MustParseAddr("203.0.113.5"), uint16(a.Port))}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	noAdvertise, _ := dataport.New(dataport.Options{BindHost: "127.0.0.1"})
	if out := (&punchedSockets{ports: noAdvertise}).withAdvertised([]*dataport.Lease{a}, []netip.AddrPort{stunA}); len(out) != 1 {
		t.Fatalf("without an advertised address only STUN's: %v", out)
	}
}

func TestSocketsNeeded(t *testing.T) {
	for _, c := range []struct {
		conc, par   uint32
		files, want int
	}{
		{4, 8, 1, 8},    // one file uses only its own streams
		{4, 8, 3, 24},   // three files in flight
		{4, 8, 100, 32}, // many files: concurrency x parallelism
	} {
		if got := socketsNeeded(tuning.Tuning{Concurrency: c.conc, Parallelism: c.par}, c.files); got != c.want {
			t.Fatalf("%+v: got %d, want %d", c, got, c.want)
		}
	}
}

func TestEnergyLogSetAsideWhenLayoutChanges(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/energy.csv"
	if err := os.WriteFile(path, []byte("timestamp_ns,tick,active_job_count,job_id,route_id,energy_uj_pkg,energy_uj_dram,energy_uj_dram_1\n1,0,0,,,5,6,7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	header := []string{"timestamp_ns", "tick", "active_job_count", "job_id", "route_id", "energy_uj_pkg", "energy_uj_dram"}
	if err := setAsideIfHeaderDiffers(path, header); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("a log with another layout should have been moved")
	}
	kept, _ := filepath.Glob(dir + "/energy.*.csv")
	if len(kept) != 1 {
		t.Fatalf("set-aside files: %v", kept)
	}
	// A matching header is kept in place.
	if err := os.WriteFile(path, []byte(strings.Join(header, ",")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := setAsideIfHeaderDiffers(path, header); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("a log with the same layout should stay")
	}
}

// A destination job's time ends when its last stream finishes, not after the
// idle wait that confirms no more files are coming.
func TestReceiveFinishIsLastStreamNotIdleWait(t *testing.T) {
	r := newReceiver("", nil)
	h := r.begin(receiveInfo{JobID: "j", Destination: Discard, RelativePath: "a", FileSize: 10, StreamID: 1, Length: 10})
	h.Done(nil)
	ended := time.Now()
	time.Sleep(200 * time.Millisecond) // stands in for the 5 s idle wait
	j := r.get("j")
	j.finalize.Stop()
	r.finish(j)
	if got := j.finishedAt; got.After(ended) || ended.Sub(got) > 50*time.Millisecond {
		t.Fatalf("finished at %v, last stream ended at %v: the idle wait was counted", got, ended)
	}
}
