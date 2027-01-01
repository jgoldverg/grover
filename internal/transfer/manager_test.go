package transfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/dataport"
	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/tuning"
	"github.com/jgoldverg/grover/internal/udpdataplane"
	"github.com/jgoldverg/grover/internal/udpwire"
	"github.com/jgoldverg/grover/internal/wire"
)

// fakeSessions is a minimal in-memory Sessions implementation.
type fakeSessions struct {
	mu     sync.Mutex
	s      map[string]*pb.RouteSession
	active map[string]string
}

func newFakeSessions() *fakeSessions {
	return &fakeSessions{s: map[string]*pb.RouteSession{}, active: map[string]string{}}
}

func (f *fakeSessions) put(s *pb.RouteSession) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.s[s.SessionId] = s
}

func (f *fakeSessions) Claim(id, job string) (*pb.RouteSession, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.s[id]
	if s == nil {
		return nil, ErrNotFound
	}
	if f.active[id] != "" {
		return nil, fmt.Errorf("session busy with %s", f.active[id])
	}
	f.active[id] = job
	return s, nil
}

func (f *fakeSessions) Release(id, job string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active[id] == job {
		delete(f.active, id)
	}
}

func newTestManager(t *testing.T, sessions Sessions) *Manager {
	t.Helper()
	ports, err := dataport.New(dataport.Options{BindHost: "127.0.0.1", AdvertiseHost: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(Options{Ports: ports, Sessions: sessions, JobLogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

// makeTree writes n random files under dir and returns their relative paths.
func makeTree(t *testing.T, dir string, n int, size int) []string {
	t.Helper()
	var rels []string
	for i := 0; i < n; i++ {
		rel := filepath.Join(fmt.Sprintf("d%d", i%3), fmt.Sprintf("f%03d.bin", i))
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, size+i*17)
		_, _ = rand.Read(b)
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		rels = append(rels, rel)
	}
	return rels
}

func sameFile(t *testing.T, a, b string) {
	t.Helper()
	x, err := os.ReadFile(a)
	if err != nil {
		t.Fatal(err)
	}
	y, err := os.ReadFile(b)
	if err != nil {
		t.Fatalf("missing destination file: %v", err)
	}
	if sha256.Sum256(x) != sha256.Sum256(y) {
		t.Fatalf("%s and %s differ (%d vs %d bytes)", a, b, len(x), len(y))
	}
}

func waitJob(t *testing.T, m *Manager, id string) *pb.Job {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		j, err := m.GetJob(id, pb.FileView_FILE_VIEW_ACTIVE)
		if err != nil {
			t.Fatal(err)
		}
		if isTerminal(j.GetState()) {
			return j
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("job %s did not finish", id)
	return nil
}

func TestLocalCopy(t *testing.T) {
	m := newTestManager(t, nil)
	src, dst := t.TempDir(), t.TempDir()
	rels := makeTree(t, src, 5, 1000)
	job, err := m.StartJob(context.Background(), &pb.StartJobRequest{JobId: "local", Sources: []string{src}, Destination: dst})
	if err != nil {
		t.Fatal(err)
	}
	if job.GetFilesTotal() != 5 {
		t.Fatalf("planned %d files", job.GetFilesTotal())
	}
	final := waitJob(t, m, "local")
	if final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE || final.GetBytesDone() != final.GetBytesTotal() {
		t.Fatalf("final: %v", final)
	}
	for _, rel := range rels {
		sameFile(t, filepath.Join(src, rel), filepath.Join(dst, rel))
	}
	for _, f := range []string{ManifestFile, FinalFile, SnapshotsFile} {
		if _, err := os.Stat(filepath.Join(m.opts.JobLogDir, "local", f)); err != nil {
			t.Errorf("job log %s missing: %v", f, err)
		}
	}
}

// pairOverNetwork prepares a destination endpoint on dst and a session on src.
func pairOverNetwork(t *testing.T, proto pb.DataProtocol) (src, dst *Manager, sessions *fakeSessions) {
	sessions = newFakeSessions()
	src = newTestManager(t, sessions)
	dst = newTestManager(t, nil)
	ep, err := dst.PrepareEndpoint(&pb.PrepareEndpointRequest{SessionId: "s1", Role: pb.EndpointRole_ENDPOINT_ROLE_DESTINATION, Protocol: proto})
	if err != nil {
		t.Fatal(err)
	}
	sessions.put(&pb.RouteSession{SessionId: "s1", RouteId: "r1", Protocol: proto,
		ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE, Destination: ep, Data: ep.Data})
	return src, dst, sessions
}

func TestNetworkTransfer(t *testing.T) {
	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP} {
		for _, par := range []uint32{1, 4} {
			t.Run(fmt.Sprintf("%s/parallelism=%d", proto, par), func(t *testing.T) {
				src, dst, _ := pairOverNetwork(t, proto)
				srcDir, dstDir := t.TempDir(), t.TempDir()
				rels := makeTree(t, srcDir, 6, 300_000)
				id := "net-job"
				_, err := src.StartJob(context.Background(), &pb.StartJobRequest{
					JobId: id, SessionId: "s1", Destination: dstDir,
					Sources: []string{srcDir, SyntheticSource(1<<20, "synthetic/zeros.bin"), SyntheticSource(0, "empty.bin")},
					Tuning:  &pb.Tuning{Concurrency: 3, Parallelism: par},
				})
				if err != nil {
					t.Fatal(err)
				}
				final := waitJob(t, src, id)
				if final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE {
					t.Fatalf("job ended %s: %s", final.GetState(), final.GetError())
				}
				for _, rel := range rels {
					sameFile(t, filepath.Join(srcDir, rel), filepath.Join(dstDir, rel))
				}
				zeros, err := os.ReadFile(filepath.Join(dstDir, "synthetic", "zeros.bin"))
				if err != nil || len(zeros) != 1<<20 || !bytes.Equal(zeros, make([]byte, 1<<20)) {
					t.Fatalf("synthetic file wrong: len=%d err=%v", len(zeros), err)
				}
				if info, err := os.Stat(filepath.Join(dstDir, "empty.bin")); err != nil || info.Size() != 0 {
					t.Fatalf("empty file: %v", err)
				}
				recv, err := dst.GetJob(id, pb.FileView_FILE_VIEW_NONE)
				if err != nil {
					t.Fatalf("destination has no receive record: %v", err)
				}
				if recv.GetRole() != pb.EndpointRole_ENDPOINT_ROLE_DESTINATION || recv.GetBytesDone() != final.GetBytesTotal() {
					t.Fatalf("receive record bytes=%d want %d", recv.GetBytesDone(), final.GetBytesTotal())
				}
			})
		}
	}
}

func TestDestinationOriginTCPReusesConnections(t *testing.T) {
	sessions := newFakeSessions()
	src := newTestManager(t, sessions)
	dst := newTestManager(t, nil)
	srcEP, err := src.PrepareEndpoint(&pb.PrepareEndpointRequest{SessionId: "s2", Role: pb.EndpointRole_ENDPOINT_ROLE_SOURCE,
		Protocol: pb.DataProtocol_DATA_PROTOCOL_TCP, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION})
	if err != nil {
		t.Fatal(err)
	}
	dstEP, err := dst.PrepareEndpoint(&pb.PrepareEndpointRequest{SessionId: "s2", Role: pb.EndpointRole_ENDPOINT_ROLE_DESTINATION,
		Protocol: pb.DataProtocol_DATA_PROTOCOL_TCP, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION,
		Dial: srcEP.Data, Token: srcEP.Token, Connections: 3})
	if err != nil {
		t.Fatal(err)
	}
	sessions.put(&pb.RouteSession{SessionId: "s2", Protocol: pb.DataProtocol_DATA_PROTOCOL_TCP,
		ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION, Source: srcEP, Destination: dstEP})

	srcDir, dstDir := t.TempDir(), t.TempDir()
	rels := makeTree(t, srcDir, 40, 2000)           // far more ranges than connections
	for _, id := range []string{"rev-1", "rev-2"} { // the session is reusable
		if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{JobId: id, SessionId: "s2", Sources: []string{srcDir}, Destination: dstDir,
			Tuning: &pb.Tuning{Concurrency: 8, Parallelism: 2}}); err != nil {
			t.Fatal(err)
		}
		if final := waitJob(t, src, id); final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE {
			t.Fatalf("%s ended %s: %s", id, final.GetState(), final.GetError())
		}
	}
	for _, rel := range rels {
		sameFile(t, filepath.Join(srcDir, rel), filepath.Join(dstDir, rel))
	}
}

func TestSessionIsExclusive(t *testing.T) {
	src, _, _ := pairOverNetwork(t, pb.DataProtocol_DATA_PROTOCOL_TCP)
	req := &pb.StartJobRequest{SessionId: "s1", Sources: []string{SyntheticSource(200<<20, "big.bin")}, Destination: t.TempDir()}
	first, err := src.StartJob(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.StartJob(context.Background(), req); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Fatalf("second job on a busy session should fail, got %v", err)
	}
	if _, err := src.AbortJob(first.GetJobId()); err != nil {
		t.Fatal(err)
	}
	if final := waitJob(t, src, first.GetJobId()); final.GetState() != pb.RuntimeState_RUNTIME_STATE_ABORTED {
		t.Fatalf("abort: %s", final.GetState())
	}
	if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{SessionId: "s1", Sources: []string{SyntheticSource(10, "x")}, Destination: t.TempDir()}); err != nil {
		t.Fatalf("session should be free after abort: %v", err)
	}
}

func TestBadTokenIsRejected(t *testing.T) {
	src, _, sessions := pairOverNetwork(t, pb.DataProtocol_DATA_PROTOCOL_TCP)
	s, _ := sessions.Claim("s1", "x")
	sessions.Release("s1", "x")
	s.Destination.Token = wire.NewToken()
	if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{JobId: "bad", SessionId: "s1", Sources: []string{SyntheticSource(10, "x")}, Destination: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	final := waitJob(t, src, "bad")
	if final.GetState() != pb.RuntimeState_RUNTIME_STATE_FAILED || !strings.Contains(final.GetError(), "bad token") {
		t.Fatalf("expected token rejection, got %s: %s", final.GetState(), final.GetError())
	}
}

func TestDestinationErrorsAreReported(t *testing.T) {
	src, _, _ := pairOverNetwork(t, pb.DataProtocol_DATA_PROTOCOL_TCP)
	blocker := filepath.Join(t.TempDir(), "file")
	_ = os.WriteFile(blocker, nil, 0o644)
	// Destination "directory" is a regular file, so mkdir fails on the receiver.
	if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{JobId: "deny", SessionId: "s1", Sources: []string{SyntheticSource(10, "a/b")}, Destination: blocker}); err != nil {
		t.Fatal(err)
	}
	final := waitJob(t, src, "deny")
	if final.GetState() != pb.RuntimeState_RUNTIME_STATE_FAILED || !strings.Contains(final.GetError(), "destination error") {
		t.Fatalf("got %s: %s", final.GetState(), final.GetError())
	}
}

func TestProbe(t *testing.T) {
	ctx := context.Background()
	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP} {
		m := newTestManager(t, nil)
		ep, err := m.PrepareEndpoint(&pb.PrepareEndpointRequest{Role: pb.EndpointRole_ENDPOINT_ROLE_DESTINATION, Protocol: proto})
		if err != nil {
			t.Fatal(err)
		}
		if err := Probe(ctx, proto, ep.Data); err != nil {
			t.Errorf("%s: live endpoint: %v", proto, err)
		}
		if err := m.CloseEndpoint(ep.EndpointId); err != nil {
			t.Fatal(err)
		}
		if err := Probe(ctx, proto, ep.Data); err == nil {
			t.Errorf("%s: closed endpoint should not answer", proto)
		}
	}
}

func TestTuneJobValidates(t *testing.T) {
	m := newTestManager(t, nil)
	j, err := m.StartJob(context.Background(), &pb.StartJobRequest{Sources: []string{SyntheticSource(1<<30, "x")}, Destination: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.TuneJob(j.GetJobId(), tuning.Tuning{ChunkSizeBytes: 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected invalid tuning error, got %v", err)
	}
	got, err := m.TuneJob(j.GetJobId(), tuning.Tuning{Concurrency: 9})
	if err != nil || got.GetTuning().GetConcurrency() != 9 {
		t.Fatalf("tune: %v %v", got.GetTuning(), err)
	}
	_, _ = m.AbortJob(j.GetJobId())
}

func TestPlanAndPaths(t *testing.T) {
	if _, err := PlanSources(context.Background(), []string{"relative/path"}); err == nil {
		t.Fatal("relative source should fail")
	}
	if _, err := PlanSources(context.Background(), []string{"synthetic://10/../escape"}); err == nil {
		t.Fatal("escaping synthetic path should fail")
	}
	for _, rel := range []string{"../x", "a/../../x", "/abs", ""} {
		if _, err := DestinationPath("/dst", rel); err == nil {
			t.Errorf("DestinationPath accepted %q", rel)
		}
	}
	if _, err := DestinationPath("relative", "x"); err == nil {
		t.Fatal("relative destination should fail")
	}
	if p, err := DestinationPath("/dst", "a/b.bin"); err != nil || p != filepath.FromSlash("/dst/a/b.bin") {
		t.Fatalf("got %s %v", p, err)
	}
}

func TestMetricsFromBothEnds(t *testing.T) {
	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP} {
		t.Run(proto.String(), func(t *testing.T) {
			src, dst, _ := pairOverNetwork(t, proto)
			const size = 20 << 20
			if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{JobId: "m", SessionId: "s1", Destination: t.TempDir(),
				Sources: []string{SyntheticSource(size, "x.bin")}, Tuning: &pb.Tuning{Parallelism: 2, UdpWindowPackets: 256}}); err != nil {
				t.Fatal(err)
			}
			s := waitJob(t, src, "m")
			d, err := dst.GetJob("m", pb.FileView_FILE_VIEW_NONE)
			if err != nil || s.State != pb.RuntimeState_RUNTIME_STATE_DONE {
				t.Fatalf("%v %v", s, err)
			}
			if s.BytesDone != size || s.Send.BytesConfirmed != size || d.BytesDone != size {
				t.Errorf("done=%d confirmed=%d received=%d, want %d", s.BytesDone, s.Send.BytesConfirmed, d.BytesDone, size)
			}
			if s.Send.SendSeconds <= 0 || s.Send.ConfirmSeconds <= 0 || d.Receive.WaitSeconds <= 0 || d.Receive.WriteSeconds <= 0 || d.Receive.SyncSeconds <= 0 {
				t.Errorf("missing times: send %v receive %v", s.Send, d.Receive)
			}
			if proto == pb.DataProtocol_DATA_PROTOCOL_TCP {
				return
			}
			if s.Send.InflightBytes != 0 || s.Send.WindowBytes != 0 || d.Receive.Gaps != 0 || d.Receive.QueuePackets != 0 {
				t.Errorf("gauges should return to zero: %v %v", s.Send, d.Receive)
			}
			if s.Send.WindowSeconds <= 0 || s.Send.RttMinMs <= 0 || s.Send.AcksReceived == 0 || d.Receive.AcksSent < s.Send.AcksReceived {
				t.Errorf("sender: %v receiver: %v", s.Send, d.Receive)
			}
			if resent := s.Send.RetransmitsGap + s.Send.RetransmitsTimeout; resent != s.Retransmits {
				t.Errorf("causes add up to %d, total is %d", resent, s.Retransmits)
			}
			if d.Receive.Packets == 0 || d.Receive.Packets > s.Send.PacketsSent {
				t.Errorf("received %d of %d packets", d.Receive.Packets, s.Send.PacketsSent)
			}
		})
	}
}

func TestParseSocketDrops(t *testing.T) {
	table := `   sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode ref pointer drops
  512: 00000000:7531 00000000:0000 07 00000000:00000000 00:00000000 00000000  1000        0 12345 2 0000000000000000 4711
  513: 00000000:0035 00000000:0000 07 00000000:00000000 00:00000000 00000000     0        0 12346 2 0000000000000000 9
`
	if got := parseSocketDrops(table, 30001); got != 4711 {
		t.Fatalf("got %d", got)
	}
	if got := parseSocketDrops(table, 1); got != 0 {
		t.Fatalf("got %d", got)
	}
}

// Due ACKs are sent when a read times out, so packets that are already waiting
// must not hide a deadline that has passed.
func TestChanTransportDeadlineBeatsWaitingPackets(t *testing.T) {
	ch := make(chan udpPacket, 1)
	buf := udpdataplane.GetBuffer()
	(*buf)[0] = 'x'
	ch <- udpPacket{buf: buf, n: 1}
	tr := &chanTransport{ch: ch, clock: new(receiveClock)}
	_ = tr.SetReadDeadline(time.Now().Add(-time.Second))
	if _, _, err := tr.ReadPacket(make([]byte, 8)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	_ = tr.SetReadDeadline(time.Now().Add(time.Second))
	got := make([]byte, 8)
	if n, _, err := tr.ReadPacket(got); n != 1 || err != nil || got[0] != 'x' {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

// A lent packet arrives in the buffer it was dispatched in, uncopied.
func TestChanTransportLendsTheDispatchedBuffer(t *testing.T) {
	ch := make(chan udpPacket, 1)
	buf := udpdataplane.GetBuffer()
	ch <- udpPacket{buf: buf, n: 3}
	tr := &chanTransport{ch: ch, clock: new(receiveClock)}
	got, n, _, err := tr.ReadOwned()
	if err != nil || got != buf || n != 3 {
		t.Fatalf("got %p n=%d err=%v, want %p", got, n, err, buf)
	}
	udpdataplane.PutBuffer(got)
}

func TestFinishedFileReleasesQueueKeepsDrops(t *testing.T) {
	r := newReceiver("", nil)
	h := r.begin(receiveInfo{JobID: "q", RelativePath: "x", Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP})
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	q := newUDPSession([]uint32{1, 2})
	q.dropped.Store(7)
	h.setQueue(q, conn)
	if m := h.j.snapshot(pb.FileView_FILE_VIEW_NONE).Receive; m.QueueCapacity != 2*udpStreamQueue {
		t.Errorf("running: queue capacity %d, want both streams' %d", m.QueueCapacity, 2*udpStreamQueue)
	}
	h.Done(nil)
	if h.s.queue != nil {
		t.Error("finished file still holds its packet queue")
	}
	if m := h.j.snapshot(pb.FileView_FILE_VIEW_NONE).Receive; m.QueueDrops != 7 || m.QueueCapacity != 0 {
		t.Errorf("%v", m)
	}
}

// A repeated START is answered READY only once the file is ready to receive;
// before that the sender's next START gets the answer.
func TestRepeatedStartWaitsUntilTheFileIsReady(t *testing.T) {
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	conn, sender := listen(), listen()
	token := wire.NewToken()
	e := newUDPEndpoint(context.Background(), []*net.UDPConn{conn}, token, newReceiver("", nil), tuning.Defaults())
	sess := newUDPSession([]uint32{1})
	e.sessions[7] = sess
	start := wire.UDPStartPacket{SessionKey: 7, Token: token, FileSize: 10, StreamIDs: []uint32{1}}
	reply := func() (byte, bool) {
		_ = sender.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		buf := make([]byte, 256)
		n, err := sender.Read(buf)
		if err != nil {
			return 0, false
		}
		kind, _, ok := wire.PeekUDPControl(buf[:n])
		return kind, ok
	}
	e.handleStart(start, sender.LocalAddr().(*net.UDPAddr))
	if kind, ok := reply(); ok {
		t.Fatalf("answered %d while the file was not ready", kind)
	}
	sess.ready.Store(true)
	e.handleStart(start, sender.LocalAddr().(*net.UDPAddr))
	if kind, ok := reply(); !ok || kind != wire.UDPReady {
		t.Fatalf("got %d (%v), want READY", kind, ok)
	}
}

// An endpoint reads all its sockets, and a file's streams may arrive on
// different ones (on Linux the kernel spreads flows across a reuse-port
// group); the file still completes.
func TestUDPEndpointReadsEverySocket(t *testing.T) {
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	a, b, sender := listen(), listen(), listen()
	token := wire.NewToken()
	dir := t.TempDir()
	e := newUDPEndpoint(context.Background(), []*net.UDPConn{a, b}, token, newReceiver("", nil), tuning.Defaults())
	go e.serve()

	start, err := wire.UDPStartPacket{SessionKey: 9, Token: token, FileSize: 8, StreamIDs: []uint32{1, 2},
		JobID: "j", RouteID: "r", Destination: dir, RelativePath: "f.bin"}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	await := func(want byte) {
		t.Helper()
		buf := make([]byte, 2048)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			_ = sender.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
			n, err := sender.Read(buf)
			if err != nil {
				if want == wire.UDPReady {
					_, _ = sender.WriteToUDP(start, a.LocalAddr().(*net.UDPAddr)) // as the sender resends
				}
				continue
			}
			if kind, _, ok := wire.PeekUDPControl(buf[:n]); ok && kind == want {
				return
			}
		}
		t.Fatalf("no %d from the receiver", want)
	}
	if _, err := sender.WriteToUDP(start, a.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	await(wire.UDPReady)
	// Stream 1 to one socket, stream 2 to the other.
	for i, to := range []*net.UDPConn{a, b} {
		id := uint32(i + 1)
		pkt := make([]byte, 64)
		copy(pkt[26:], fmt.Sprintf("s%d..", id))
		n, err := udpwire.EncodeDataPacketInPlace(pkt, 9, id, 1, uint64(i*4), 4)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sender.WriteToUDP(pkt[:n], to.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
	}
	await(wire.UDPDone)
	got, err := os.ReadFile(filepath.Join(dir, "f.bin"))
	if err != nil || string(got) != "s1..s2.." {
		t.Fatalf("file %q, %v", got, err)
	}
}

// discard:// receives over TCP and UDP (and copies locally) without storing
// anything; the job still completes with every byte counted at both ends.
func TestDiscardDestination(t *testing.T) {
	const size = 3 << 20
	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP} {
		t.Run(proto.String(), func(t *testing.T) {
			src, dst, _ := pairOverNetwork(t, proto)
			_, err := src.StartJob(context.Background(), &pb.StartJobRequest{
				JobId: "discard", SessionId: "s1", Destination: Discard,
				Sources: []string{SyntheticSource(size, "a.bin"), SyntheticSource(size, "b.bin")},
				Tuning:  &pb.Tuning{Concurrency: 2, Parallelism: 4},
			})
			if err != nil {
				t.Fatal(err)
			}
			final := waitJob(t, src, "discard")
			if final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE || final.GetBytesDone() != 2*size {
				t.Fatalf("job ended %s with %d bytes: %s", final.GetState(), final.GetBytesDone(), final.GetError())
			}
			recv, err := dst.GetJob("discard", pb.FileView_FILE_VIEW_NONE)
			if err != nil || recv.GetBytesDone() != 2*size {
				t.Fatalf("receiver counted %d bytes: %v", recv.GetBytesDone(), err)
			}
		})
	}
	t.Run("local", func(t *testing.T) {
		m := newTestManager(t, newFakeSessions())
		if _, err := m.StartJob(context.Background(), &pb.StartJobRequest{JobId: "local-discard", Destination: Discard,
			Sources: []string{SyntheticSource(size, "c.bin")}}); err != nil {
			t.Fatal(err)
		}
		if final := waitJob(t, m, "local-discard"); final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE {
			t.Fatalf("local copy ended %s: %s", final.GetState(), final.GetError())
		}
	})
	if _, err := newTestManager(t, newFakeSessions()).StartJob(context.Background(),
		&pb.StartJobRequest{Destination: "relative", Sources: []string{SyntheticSource(1, "x")}}); err == nil {
		t.Fatal("a relative destination is still rejected")
	}
}

// A UDP file larger than a chunk is cut into chunks that its streams share,
// so it arrives intact however the streams divide the work.
func TestUDPStreamsShareChunks(t *testing.T) {
	src, dst, _ := pairOverNetwork(t, pb.DataProtocol_DATA_PROTOCOL_UDP)
	srcDir, dstDir := t.TempDir(), t.TempDir()
	data := make([]byte, 6<<20+777) // 7 chunks of 1 MiB for 4 streams
	_, _ = rand.Read(data)
	if err := os.WriteFile(filepath.Join(srcDir, "big.bin"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := src.StartJob(context.Background(), &pb.StartJobRequest{JobId: "chunks", SessionId: "s1", Destination: dstDir,
		Sources: []string{filepath.Join(srcDir, "big.bin")}, Tuning: &pb.Tuning{Parallelism: 4}}); err != nil {
		t.Fatal(err)
	}
	if final := waitJob(t, src, "chunks"); final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE {
		t.Fatalf("job ended %s: %s", final.GetState(), final.GetError())
	}
	sameFile(t, filepath.Join(srcDir, "big.bin"), filepath.Join(dstDir, "big.bin"))
	if recv, err := dst.GetJob("chunks", pb.FileView_FILE_VIEW_NONE); err != nil || recv.GetBytesDone() != uint64(len(data)) {
		t.Fatalf("receiver counted %d bytes: %v", recv.GetBytesDone(), err)
	}
}

// A stopped UDP piece gives its unread bytes back: they are sent by another
// stream, and the bytes read stay with the stopped stream.
func TestUDPPieceGivesBackUnreadBytes(t *testing.T) {
	f := &udpFile{src: zeroSource{}, pieces: &pieceList{size: 10 << 20}, t: &FileTask{Counters: new(metrics.Counters)}}
	var stop atomic.Bool
	sp := &streamPieces{f: f, stop: &stop}
	f.t.Tuning = tuning.Tuning{Parallelism: 1, PieceSizeBytes: 4 << 20}
	off, r, err := sp.Next()
	if err != nil || off != 0 {
		t.Fatalf("first piece at %d: %v", off, err)
	}
	buf := make([]byte, 1<<20)
	if n, err := r.Read(buf); n != 1<<20 || err != nil {
		t.Fatalf("read %d: %v", n, err)
	}
	stop.Store(true)
	if n, err := r.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("after stop: read %d, %v", n, err)
	}
	if _, _, err := sp.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("a stopped stream took another piece: %v", err)
	}
	other := &streamPieces{f: f, stop: new(atomic.Bool)}
	off, _, err = other.Next()
	if err != nil || off != 1<<20 {
		t.Fatalf("the next stream starts at %d (%v), want the first unsent byte %d", off, err, 1<<20)
	}
	if left := f.pieces.left(); left != 6<<20 { // all but the first 4 MiB piece
		t.Fatalf("%d bytes left to hand out", left)
	}
}

// A TCP file in flight follows the job's parallelism: raising it adds
// streams at once, lowering it lets streams stop after their current piece.
func TestTCPFileFollowsParallelism(t *testing.T) {
	j := newJob("tune", []FilePlan{{RelativePath: "big.bin", Size: 1 << 40}}, tuning.Tuning{Parallelism: 2})
	task := &FileTask{JobID: "tune", Plan: j.files[0].plan, Progress: fileProgress{j, j.files[0]},
		live: func() (tuning.Tuning, int, <-chan struct{}) { return j.live(j.files[0]) }}

	var mu sync.Mutex
	sending, most := 0, 0
	release := make(chan struct{})
	send := func(ctx context.Context, _ *FileTask, _ uint32, _ StreamProgress, _ byteRange) error {
		mu.Lock()
		sending++
		mu.Unlock()
		select {
		case <-release:
		case <-ctx.Done():
		}
		mu.Lock()
		sending--
		mu.Unlock()
		return ctx.Err()
	}
	streams := func() int {
		mu.Lock()
		defer mu.Unlock()
		most = max(most, sending)
		return sending
	}
	waitFor := func(want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for streams() != want {
			if time.Now().After(deadline) {
				t.Fatalf("%d streams sending, want %d", streams(), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	tune := func(p uint32) {
		j.mu.Lock()
		j.tuning.Parallelism = p
		close(j.retuned)
		j.retuned = make(chan struct{})
		j.mu.Unlock()
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runPieces(ctx, task, send) }()

	waitFor(2)
	tune(6)
	waitFor(6) // added while the first two are still mid-piece
	tune(3)
	// Nobody is interrupted: all six finish their pieces, then three stop.
	for i := 0; i < 6; i++ {
		release <- struct{}{}
	}
	waitFor(3)
	time.Sleep(20 * time.Millisecond)
	if n := streams(); n != 3 || most != 6 {
		t.Fatalf("%d streams after lowering to 3 (most %d)", n, most)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("runPieces: %v", err)
	}
}

func TestPieceListCoversTheFileOnce(t *testing.T) {
	for _, size := range []int64{1, tcpMinPiece - 1, tcpMinPiece*3 + 7, 10 * tcpMaxPiece} {
		l := &pieceList{size: size}
		covered := make(map[int64]int64) // offset -> length
		var total int64
		for streams := 1; ; streams = streams%9 + 1 { // parallelism changing as it goes
			r, ok := l.take(pieceSize(tuning.Tuning{}, l.left(), streams, tcpMinPiece, tcpMaxPiece))
			if !ok {
				break
			}
			if r.length <= 0 || r.length > tcpMaxPiece {
				t.Fatalf("size %d: piece %+v", size, r)
			}
			if streams == 3 && r.length > 2 { // a stopped stream gives back its unsent tail
				keep := r.length / 2
				l.giveBack(byteRange{r.offset + keep, r.length - keep})
				r.length = keep
			}
			covered[r.offset] = r.length
			total += r.length
		}
		if total != size {
			t.Fatalf("size %d: pieces cover %d", size, total)
		}
		var at int64
		for range covered {
			n, ok := covered[at]
			if !ok {
				t.Fatalf("size %d: no piece starts at %d", size, at)
			}
			at += n
		}
	}
}

func TestPieceSizeSetting(t *testing.T) {
	if n := pieceSize(tuning.Tuning{PieceSizeBytes: 16 << 20}, 1<<40, 8, tcpMinPiece, tcpMaxPiece); n != 16<<20 {
		t.Fatalf("set piece size: %d", n)
	}
	if n := pieceSize(tuning.Tuning{}, 1<<40, 8, tcpMinPiece, tcpMaxPiece); n != tcpMaxPiece {
		t.Fatalf("automatic, lots left: %d", n)
	}
	if n := pieceSize(tuning.Tuning{}, 8<<20, 8, tcpMinPiece, tcpMaxPiece); n != tcpMinPiece {
		t.Fatalf("automatic, little left: %d", n)
	}
}

// Lowering concurrency pauses the newest TCP files instead of cancelling
// them: their streams finish the piece they are on and stop, and the file
// resumes where it stopped when a slot frees.
func TestLowerConcurrencyPausesNewestFile(t *testing.T) {
	plans := []FilePlan{{RelativePath: "a", Size: 1 << 40}, {RelativePath: "b", Size: 1 << 40}}
	j := newJob("pause", plans, tuning.Tuning{Concurrency: 2, Parallelism: 2})
	j.target = &target{protocol: pb.DataProtocol_DATA_PROTOCOL_TCP}
	a, b := j.files[0], j.files[1]
	j.inflight, j.active = []*fileRun{a, b}, 2

	var mu sync.Mutex
	sending := map[string]int{}
	var offsets []int64
	release := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}
	send := func(ctx context.Context, task *FileTask, _ uint32, _ StreamProgress, r byteRange) error {
		name := task.Plan.RelativePath
		mu.Lock()
		sending[name]++
		if name == "b" {
			offsets = append(offsets, r.offset)
		}
		mu.Unlock()
		defer func() { mu.Lock(); sending[name]--; mu.Unlock() }()
		select {
		case <-release[name]:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	count := func(name string) int { mu.Lock(); defer mu.Unlock(); return sending[name] }
	waitFor := func(name string, want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for count(name) != want {
			if time.Now().After(deadline) {
				t.Fatalf("file %s: %d streams sending, want %d", name, count(name), want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	run := func(f *fileRun) {
		task := &FileTask{JobID: "pause", Plan: f.plan, Progress: fileProgress{j, f},
			live: func() (tuning.Tuning, int, <-chan struct{}) { return j.live(f) }}
		go func() { _ = runPieces(ctx(t), task, send) }()
	}
	run(a)
	run(b)
	waitFor("a", 2)
	waitFor("b", 2)

	j.mu.Lock()
	j.tuning.Concurrency = 1
	j.rebalance()
	j.retune()
	j.mu.Unlock()
	if b.state != pb.RuntimeState_RUNTIME_STATE_PAUSED || a.paused {
		t.Fatalf("a paused=%v, b state %s", a.paused, b.state)
	}
	release["b"] <- struct{}{}
	release["b"] <- struct{}{}
	waitFor("b", 0) // both streams finished their piece, neither took another
	time.Sleep(20 * time.Millisecond)
	if count("b") != 0 || count("a") != 2 {
		t.Fatalf("a %d b %d streams while b is paused", count("a"), count("b"))
	}

	j.mu.Lock() // a finishes: b takes its slot
	j.inflight = j.inflight[1:]
	j.rebalance()
	j.retune()
	j.mu.Unlock()
	waitFor("b", 2)
	mu.Lock()
	defer mu.Unlock()
	if len(offsets) != 4 || offsets[2] <= max(offsets[0], offsets[1]) {
		t.Fatalf("b's pieces %v: resuming should continue after the ones already sent", offsets)
	}
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return c
}

// UDP files follow live tuning end to end: more streams join mid-file (the
// receiver creates them on their first packet), lowering concurrency pauses
// a file (its streams drain and give back their unsent bytes) and raising
// it resumes the file on new stream ids, and every byte arrives once.
func TestUDPLiveTuning(t *testing.T) {
	src, dst, _ := pairOverNetwork(t, pb.DataProtocol_DATA_PROTOCOL_UDP)
	srcDir, dstDir := t.TempDir(), t.TempDir()
	size := 48 << 20
	data := make([]byte, size)
	_, _ = rand.Read(data)
	for _, name := range []string{"a.bin", "b.bin"} {
		if err := os.WriteFile(filepath.Join(srcDir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// A small window and pieces keep the files in flight long enough to tune.
	_, err := src.StartJob(context.Background(), &pb.StartJobRequest{
		JobId: "live", SessionId: "s1", Destination: dstDir, Sources: []string{srcDir},
		Tuning: &pb.Tuning{Concurrency: 2, Parallelism: 1, UdpWindowPackets: 16, PieceSizeBytes: 1 << 20, UdpMtu: 1400},
	})
	if err != nil {
		t.Fatal(err)
	}
	streams := func() (running int, ids map[uint32]bool, paused int) {
		j, err := src.GetJob("live", pb.FileView_FILE_VIEW_ALL)
		if err != nil {
			t.Fatal(err)
		}
		ids = map[uint32]bool{}
		for _, f := range j.GetFiles() {
			if f.GetState() == pb.RuntimeState_RUNTIME_STATE_PAUSED {
				paused++
			}
			for _, s := range f.GetStreams() {
				ids[s.GetStreamId()] = true
				if s.GetState() == pb.RuntimeState_RUNTIME_STATE_RUNNING {
					running++
				}
			}
		}
		return running, ids, paused
	}
	until := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				r, ids, p := streams()
				t.Fatalf("%s: %d streams running, ids %v, %d paused", what, r, ids, p)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	until("two files sending", func() bool { r, _, _ := streams(); return r == 2 })
	if _, err := src.TuneJob("live", tuning.Tuning{Parallelism: 4}); err != nil {
		t.Fatal(err)
	}
	until("streams joined mid-file", func() bool { r, _, _ := streams(); return r == 8 })
	if _, err := src.TuneJob("live", tuning.Tuning{Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	until("one file paused and drained", func() bool { r, _, p := streams(); return p == 1 && r == 4 })
	if _, err := src.TuneJob("live", tuning.Tuning{Concurrency: 2}); err != nil {
		t.Fatal(err)
	}
	final := waitJob(t, src, "live")
	if final.GetState() != pb.RuntimeState_RUNTIME_STATE_DONE {
		t.Fatalf("job ended %s: %s", final.GetState(), final.GetError())
	}
	for _, name := range []string{"a.bin", "b.bin"} {
		sameFile(t, filepath.Join(srcDir, name), filepath.Join(dstDir, name))
	}
	resumed := false // the paused file came back on ids it had not used
	all, err := src.GetJob("live", pb.FileView_FILE_VIEW_ALL)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range all.GetFiles() {
		for _, s := range f.GetStreams() {
			resumed = resumed || s.GetStreamId() > 4
		}
	}
	if !resumed {
		t.Error("no stream id above 4: the paused file did not resume on new ids")
	}
	if recv, err := dst.GetJob("live", pb.FileView_FILE_VIEW_NONE); err != nil || recv.GetBytesDone() != uint64(2*size) {
		t.Fatalf("receiver counted %d bytes, want %d: %v", recv.GetBytesDone(), 2*size, err)
	}
}
