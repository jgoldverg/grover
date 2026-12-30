package integration

import (
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/stun"
	"github.com/jgoldverg/grover/internal/transfer"
)

// fakeSTUN answers Binding requests with the address it saw them from, as a
// real STUN server does. On loopback that is the socket's own address, so the
// "public" addresses are reachable and punching runs end to end.
func fakeSTUN(t *testing.T) string {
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
			if !stun.Is(buf[:n]) {
				continue
			}
			ip := from.IP.To4()
			resp := make([]byte, 32)
			binary.BigEndian.PutUint16(resp, 0x0101)
			binary.BigEndian.PutUint16(resp[2:], 12)
			copy(resp[4:20], buf[4:20]) // cookie + transaction id
			binary.BigEndian.PutUint16(resp[20:], 0x0020)
			binary.BigEndian.PutUint16(resp[22:], 8)
			resp[25] = 0x01
			binary.BigEndian.PutUint16(resp[26:], uint16(from.Port)^0x2112)
			binary.BigEndian.PutUint32(resp[28:], binary.BigEndian.Uint32(ip)^0x2112A442)
			_, _ = conn.WriteToUDP(resp, from)
		}
	}()
	return conn.LocalAddr().String()
}

func TestPunchedSession(t *testing.T) {
	ctx := context.Background()
	servers := []string{fakeSTUN(t), fakeSTUN(t)}
	src := startNodeWith(t, "127.0.0.1", "127.0.0.1", servers)
	dst := startNodeWith(t, "127.0.0.1", "127.0.0.1", servers)
	pool := newPool(t)
	spec := orchestrate.Spec{
		RouteID: "punched", Source: src.addr, Destination: dst.addr,
		Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE,
		Punch: true,
	}
	sess, err := orchestrate.Prepare(ctx, pool, spec)
	if err != nil {
		t.Fatal(err)
	}
	// The control socket plus the node's default concurrency (4) x parallelism (1).
	if got := len(sess.GetSource().GetPublic()); sess.GetSource().GetEndpointId() == "" || got != 5 {
		t.Fatalf("punched source endpoint: %d public addresses, id %q", got, sess.GetSource().GetEndpointId())
	}
	c, _ := pool.Get(ctx, src.addr)
	sockets := func() int {
		t.Helper()
		ep, err := c.Transfers.PunchEndpoint(ctx, &pb.PunchEndpointRequest{EndpointId: sess.Source.EndpointId})
		if err != nil {
			t.Fatal(err)
		}
		return len(ep.GetPublic()) - 1
	}
	if pub := sess.GetDestination().GetPublic(); len(pub) != 1 || sess.GetData().GetPort() != pub[0].GetPort() {
		t.Fatalf("session sends to %v, destination public %v", sess.GetData(), pub)
	}
	if sess.GetSource().GetMappingVaries() || sess.GetDestination().GetMappingVaries() {
		t.Fatal("loopback STUN answers should agree")
	}

	// Several jobs over the same borrowed sockets: files, streams, and jobs
	// reuse them, and stale ACKs from earlier files must not confuse later ones.
	// The first job needs 4 x 3 sockets, so the session punches 8 more.
	srcDir, rels := makeFiles(t, 20, 96<<10)
	for range 2 {
		dstDir := t.TempDir()
		final := runJob(t, pool, src, sess.SessionId,
			[]string{srcDir, transfer.SyntheticSource(4<<20, "synthetic.bin")}, dstDir,
			&pb.Tuning{Concurrency: 4, Parallelism: 3})
		if final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
			t.Fatalf("job %s: %s", final.State, final.Error)
		}
		assertSame(t, srcDir, dstDir, rels)
	}
	if n := sockets(); n != 12 {
		t.Fatalf("%d data sockets after a 4 x 3 job, want 12", n)
	}

	// Tuning a running job up punches the extra sockets before files use them.
	many, manyRels := makeFiles(t, 60, 256<<10)
	manyDst := t.TempDir()
	job, err := c.Transfers.StartJob(ctx, &pb.StartJobRequest{SessionId: sess.SessionId, Sources: []string{many}, Destination: manyDst,
		Tuning: &pb.Tuning{Concurrency: 1, Parallelism: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Transfers.TuneJob(ctx, &pb.TuneJobRequest{JobId: job.JobId, Tuning: &pb.Tuning{Concurrency: 6, Parallelism: 4}}); err != nil {
		t.Fatal(err)
	}
	final, err := orchestrate.Watch(ctx, c, job.JobId, 100*time.Millisecond, pb.FileView_FILE_VIEW_ACTIVE, nil)
	if err != nil || final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
		t.Fatalf("tuned job: %v %s", err, final.GetError())
	}
	assertSame(t, many, manyDst, manyRels)
	if n := sockets(); n != 24 {
		t.Fatalf("%d data sockets after tuning to 6 x 4, want 24", n)
	}

	// Acquire reuses the live punched session after probing it...
	again, err := orchestrate.Acquire(ctx, pool, spec)
	if err != nil || again.SessionId != sess.SessionId {
		t.Fatalf("acquire: %v (got %s, want %s)", err, again.GetSessionId(), sess.SessionId)
	}
	// ...and replaces it once the far end is gone (as after an address change
	// or a restart): its probe gets no PONGs.
	dc, _ := pool.Get(ctx, dst.addr)
	if _, err := dc.Transfers.CloseEndpoint(ctx, &pb.EndpointRef{EndpointId: sess.Destination.EndpointId}); err != nil {
		t.Fatal(err)
	}
	fresh, err := orchestrate.Acquire(ctx, pool, spec)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.SessionId == sess.SessionId {
		t.Fatal("dead punched session was reused")
	}
	if _, err := c.Transfers.CloseEndpoint(ctx, &pb.EndpointRef{EndpointId: sess.Source.EndpointId}); status.Code(err) != codes.NotFound {
		t.Fatalf("the dead session's punched sockets should be closed, got %v", err)
	}
	if final := runJob(t, pool, src, fresh.SessionId, []string{transfer.SyntheticSource(1<<20, "y.bin")}, t.TempDir(), nil); final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
		t.Fatalf("job on the replacement session: %s", final.Error)
	}
	if err := orchestrate.Close(ctx, pool, src.addr, fresh.SessionId); err != nil {
		t.Fatal(err)
	}
}

// Without --punch, NAT traversal is the fallback when no direct address works:
// here the destination advertises an address nothing listens on.
func TestPunchIsTheFallback(t *testing.T) {
	ctx := context.Background()
	servers := []string{fakeSTUN(t)}
	src := startNodeWith(t, "127.0.0.1", "127.0.0.1", servers)
	dst := startNodeWith(t, "127.0.0.1", "127.0.0.2", servers)
	pool := newPool(t)
	sess, err := orchestrate.Prepare(ctx, pool, orchestrate.Spec{
		Source: src.addr, Destination: dst.addr, Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sess.GetSource().GetEndpointId() == "" {
		t.Fatal("session was not punched")
	}
	if final := runJob(t, pool, src, sess.SessionId, []string{transfer.SyntheticSource(2<<20, "z.bin")}, t.TempDir(), nil); final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
		t.Fatalf("job: %s", final.Error)
	}
}

// With NAT traversal off, the direct failure is reported as it was.
func TestPunchNeedsSTUN(t *testing.T) {
	ctx := context.Background()
	src := startNodeOn(t, "127.0.0.1", "127.0.0.1")
	dst := startNodeOn(t, "127.0.0.1", "127.0.0.1")
	_, err := orchestrate.Prepare(ctx, newPool(t), orchestrate.Spec{
		Source: src.addr, Destination: dst.addr, Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP, Punch: true,
	})
	if err == nil || !strings.Contains(err.Error(), "stun_servers is empty") {
		t.Fatalf("err = %v", err)
	}
	_, err = orchestrate.Prepare(ctx, newPool(t), orchestrate.Spec{Source: src.addr, Destination: dst.addr, Punch: true})
	if err == nil || !strings.Contains(err.Error(), "needs a UDP path") {
		t.Fatalf("tcp --punch: err = %v", err)
	}
}
