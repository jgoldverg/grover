package integration

import (
	"context"
	"net"
	"path/filepath"
	"testing"

	"github.com/jgoldverg/grover/internal/config"
	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/server"
	"github.com/jgoldverg/grover/internal/transfer"
)

// startUnreachableRelay starts a node that cannot accept data connections:
// its only data port is already taken, so it could not listen if it tried.
func startUnreachableRelay(t *testing.T) *node {
	t.Helper()
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	port := taken.Addr().(*net.TCPAddr).Port
	cfg := config.DefaultServer()
	cfg.InsecureControl = true
	cfg.DataBindHost, cfg.DataAdvertiseHost = "127.0.0.1", "127.0.0.1"
	cfg.DataPortMin, cfg.DataPortMax = port, port
	cfg.JobLogDir = t.TempDir()
	cfg.RouteStoreFile = filepath.Join(t.TempDir(), "routes.json")
	srv, err := server.New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx, ln); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return &node{addr: ln.Addr().String(), srv: srv, logs: cfg.JobLogDir}
}

// A relay nobody can reach opens both connections: the source and the
// destination listen, and the relay dials each and joins them. With relays
// on either side of it, those forward as usual.
func TestRelayDialsBothEnds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after int // ordinary relays before and after the dialing one
	}{
		{"only-relay", 0, 0},
		{"between-relays", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			src, dst, dialer := startNode(t), startNode(t), startUnreachableRelay(t)
			var via []string
			for range tc.before {
				via = append(via, startNode(t).addr)
			}
			via = append(via, dialer.addr)
			for range tc.after {
				via = append(via, startNode(t).addr)
			}
			pool := newPool(t)
			route := &pb.Route{Name: "rd", A: src.addr, B: dst.addr, Via: via, Dialer: dialer.addr}
			spec, err := orchestrate.RouteSpec(route, src.addr, dst.addr, pb.DataProtocol_DATA_PROTOCOL_TCP)
			if err != nil {
				t.Fatal(err)
			}
			spec.Connections = 4
			sess, err := orchestrate.Prepare(ctx, pool, spec)
			if err != nil {
				t.Fatal(err)
			}
			if sess.ConnectFrom != pb.ConnectionOrigin_CONNECTION_ORIGIN_RELAY || len(sess.Hops) != len(via) {
				t.Fatalf("session: connect_from %s, %d hops", sess.ConnectFrom, len(sess.Hops))
			}
			hop := sess.Hops[tc.before]
			rc, _ := pool.Get(ctx, dialer.addr)
			fw, err := rc.Relays.GetForward(ctx, &pb.ForwardRef{ForwardId: hop.ForwardId})
			if err != nil || hop.Method != "dials-both" || fw.GetIngress() != nil || fw.GetDialSource() == nil {
				t.Fatalf("dialing relay's forward: %v (method %q) err=%v", fw, hop.Method, err)
			}

			srcDir, rels := makeFiles(t, 6, 256<<10)
			dstDir := t.TempDir()
			final := runJob(t, pool, src, sess.SessionId, []string{srcDir, transfer.SyntheticSource(8<<20, "big.bin")}, dstDir,
				&pb.Tuning{Concurrency: 2, Parallelism: 3})
			if final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
				t.Fatalf("job %s: %s", final.State, final.Error)
			}
			assertSame(t, srcDir, dstDir, rels)
			if fw, _ = rc.Relays.GetForward(ctx, &pb.ForwardRef{ForwardId: hop.ForwardId}); fw.GetStats().GetBytesIn() < final.BytesTotal {
				t.Fatalf("the dialing relay carried %d of %d bytes", fw.GetStats().GetBytesIn(), final.BytesTotal)
			}
			// The session is reused, and closes cleanly, forwards included.
			if again := runJob(t, pool, src, sess.SessionId, []string{transfer.SyntheticSource(1000, "again.bin")}, dstDir, nil); again.State != pb.RuntimeState_RUNTIME_STATE_DONE {
				t.Fatalf("second job: %s", again.Error)
			}
			if err := orchestrate.Close(ctx, pool, src.addr, sess.SessionId); err != nil {
				t.Fatal(err)
			}
			if _, err := rc.Relays.GetForward(ctx, &pb.ForwardRef{ForwardId: hop.ForwardId}); err == nil {
				t.Fatal("the dialing relay's forward outlived the session")
			}
		})
	}
}

func TestRelayDialerIsTCPOnly(t *testing.T) {
	route := &pb.Route{Name: "rd", A: "a:1", B: "b:1", Via: []string{"r:1"}, Dialer: "r:1"}
	if _, err := orchestrate.RouteSpec(route, "a:1", "b:1", pb.DataProtocol_DATA_PROTOCOL_UDP); err == nil {
		t.Fatal("a relay dialer over udp should be refused, not ignored")
	}
	spec, err := orchestrate.RouteSpec(route, "b:1", "a:1", pb.DataProtocol_DATA_PROTOCOL_TCP)
	if err != nil || spec.ConnectFrom != pb.ConnectionOrigin_CONNECTION_ORIGIN_RELAY || spec.DialerRelay != "r:1" {
		t.Fatalf("either direction: %+v %v", spec, err)
	}
}
