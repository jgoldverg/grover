package integration

import (
	"context"
	"testing"

	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/transfer"
)

// A destination that nothing can reach first (here: it advertises an address
// nobody listens on, like buff behind UB's firewall) receives through a relay
// on one route: UDP by checking in with the relay, TCP by dialing it.
func TestDestinationChecksInWithRelay(t *testing.T) {
	ctx := context.Background()
	src := startNodeOn(t, "127.0.0.1", "127.0.0.1")
	relay := startNodeOn(t, "127.0.0.1", "127.0.0.1")
	dst := startNodeOn(t, "127.0.0.1", "127.0.0.2")
	pool := newPool(t)
	route := &pb.Route{Name: "via-relay", A: src.addr, B: dst.addr, Via: []string{relay.addr}, Dialer: dst.addr}

	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_UDP, pb.DataProtocol_DATA_PROTOCOL_TCP} {
		spec, err := orchestrate.RouteSpec(route, src.addr, dst.addr, proto)
		if err != nil {
			t.Fatal(err)
		}
		sess, err := orchestrate.Acquire(ctx, pool, spec)
		if err != nil {
			t.Fatalf("%s: %v", proto, err)
		}
		if len(sess.GetHops()) != 1 {
			t.Fatalf("%s: %d hops", proto, len(sess.GetHops()))
		}
		if proto == pb.DataProtocol_DATA_PROTOCOL_UDP && sess.GetHops()[0].GetMethod() != "check-in" {
			t.Fatalf("udp hop method %q, want check-in", sess.GetHops()[0].GetMethod())
		}
		srcDir, rels := makeFiles(t, 12, 200<<10)
		dstDir := t.TempDir()
		final := runJob(t, pool, src, sess.SessionId, []string{srcDir, transfer.SyntheticSource(3<<20, "big.bin")}, dstDir,
			&pb.Tuning{Concurrency: 3, Parallelism: 3})
		if final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
			t.Fatalf("%s job: %s", proto, final.Error)
		}
		assertSame(t, srcDir, dstDir, rels)

		// The session is reused: Acquire's end-to-end probe goes through the
		// relay to the checked-in destination.
		again, err := orchestrate.Acquire(ctx, pool, spec)
		if err != nil || again.SessionId != sess.SessionId {
			t.Fatalf("%s: reuse: %v (%s vs %s)", proto, err, again.GetSessionId(), sess.SessionId)
		}
		if err := orchestrate.Close(ctx, pool, src.addr, sess.SessionId); err != nil {
			t.Fatal(err)
		}
	}
}
