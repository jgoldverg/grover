package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
)

// Tuning a running job through a relay: the relay learns streams that join
// mid-file from their first packet, and a file paused by lower concurrency
// resumes on new stream ids, over both protocols.
func TestTuneRunningJobThroughRelay(t *testing.T) {
	for _, proto := range []pb.DataProtocol{pb.DataProtocol_DATA_PROTOCOL_UDP, pb.DataProtocol_DATA_PROTOCOL_TCP} {
		t.Run(proto.String(), func(t *testing.T) {
			ctx := context.Background()
			src, dst, relay := startNode(t), startNode(t), startNode(t)
			pool := newPool(t)
			sess, err := orchestrate.Prepare(ctx, pool, orchestrate.Spec{
				RouteID: "tune", Source: src.addr, Destination: dst.addr, Via: []string{relay.addr},
				Protocol: proto, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE,
			})
			if err != nil {
				t.Fatal(err)
			}
			srcDir, rels := makeFiles(t, 2, 32<<20)
			dstDir := t.TempDir()
			c, err := pool.Get(ctx, src.addr)
			if err != nil {
				t.Fatal(err)
			}
			job, err := c.Transfers.StartJob(ctx, &pb.StartJobRequest{SessionId: sess.SessionId, Sources: []string{srcDir}, Destination: dstDir,
				Tuning: &pb.Tuning{Concurrency: 2, Parallelism: 1, UdpWindowPackets: 16, UdpMtu: 1400, PieceSizeBytes: 1 << 20}})
			if err != nil {
				t.Fatal(err)
			}
			tune := func(tn *pb.Tuning) {
				t.Helper()
				if _, err := c.Transfers.TuneJob(ctx, &pb.TuneJobRequest{JobId: job.JobId, Tuning: tn}); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(50 * time.Millisecond)
			tune(&pb.Tuning{Parallelism: 4})
			time.Sleep(50 * time.Millisecond)
			tune(&pb.Tuning{Concurrency: 1})
			time.Sleep(50 * time.Millisecond)
			tune(&pb.Tuning{Concurrency: 2})
			final, err := orchestrate.Watch(ctx, c, job.JobId, 50*time.Millisecond, pb.FileView_FILE_VIEW_ACTIVE, nil)
			if err != nil {
				t.Fatal(err)
			}
			if final.State != pb.RuntimeState_RUNTIME_STATE_DONE {
				t.Fatalf("job %s: %s", final.State, final.Error)
			}
			assertSame(t, srcDir, dstDir, rels)
			var total int64
			for _, rel := range rels {
				info, _ := os.Stat(filepath.Join(srcDir, rel))
				total += info.Size()
			}
			dc, _ := pool.Get(ctx, dst.addr)
			recv, err := dc.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: job.JobId})
			if err != nil || recv.BytesDone != uint64(total) {
				t.Fatalf("destination counted %d of %d bytes: %v", recv.GetBytesDone(), total, err)
			}
		})
	}
}
