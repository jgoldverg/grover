package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jgoldverg/grover/internal/metrics"
	"github.com/jgoldverg/grover/internal/wire"
)

// tcpExecutor sends a file as byte-range pieces. Its workers, one per stream,
// take the next piece from a shared position in the file and send it over a
// pooled connection. The number of workers follows the job's parallelism
// while the file is in flight: raising it starts workers at once, lowering it
// lets workers exit after the piece they are sending.
//
// A connection that fails before the destination replied is discarded and the
// piece is retried on a fresh one; errors the destination reports (disk full,
// bad path) are not retried.
type tcpExecutor struct{}

const tcpRangeAttempts = 3

// Automatic pieces (no piece size set) are a quarter of each stream's share
// of what is left, within these bounds: large enough that the per-piece reply wait is small next to sending
// it, small enough that a stream told to stop does so soon and streams finish
// together at the end.
const (
	tcpMinPiece = 4 << 20
	tcpMaxPiece = 64 << 20
)

func (tcpExecutor) TransferFile(ctx context.Context, t *FileTask) error {
	if t.Plan.Size == 0 {
		// One empty range, so the destination still creates the file.
		stream := t.Progress.StartStream(1, 0, 0)
		err := sendTCPPiece(ctx, t, 1, stream, byteRange{0, 0})
		stream.Done(err)
		return err
	}
	return runPieces(ctx, t, sendTCPPiece)
}

// pieceSender sends one piece of a file on stream id.
type pieceSender func(ctx context.Context, t *FileTask, id uint32, stream StreamProgress, r byteRange) error

// runPieces keeps as many workers sending pieces as the job's parallelism.
func runPieces(ctx context.Context, t *FileTask, send pieceSender) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	f := &tcpFile{pieces: &pieceList{size: int64(t.Plan.Size)}, exited: make(chan uint32, 64), send: send}
	for {
		want, retuned := t.parallelism()
		for f.running < want && !f.pieces.empty() && f.failed() == nil && ctx.Err() == nil {
			f.running++
			f.live.Add(1)
			go f.worker(ctx, cancel, t, f.freeID())
		}
		if f.running == 0 {
			if want > 0 || f.pieces.empty() || f.failed() != nil || ctx.Err() != nil {
				break
			}
			// Paused: every stream has stopped; wait to be resumed.
			select {
			case <-retuned:
				continue
			case <-ctx.Done():
				continue
			}
		}
		select {
		case id := <-f.exited:
			f.running--
			f.ids[id] = false
		case <-retuned:
		}
	}
	if err := f.failed(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// tcpFile is one file's workers. running and ids belong to runPieces' loop;
// workers share live.
type tcpFile struct {
	pieces  *pieceList
	live    atomic.Int32 // workers still taking pieces
	running int          // workers not yet exited
	ids     []bool       // stream ids in use, by id
	exited  chan uint32
	send    pieceSender
	errMu   sync.Mutex
	err     error
}

// freeID is the lowest stream id not in use, so ids stay 1..parallelism.
func (f *tcpFile) freeID() uint32 {
	for id := 1; ; id++ {
		if id >= len(f.ids) {
			f.ids = append(f.ids, make([]bool, id+1-len(f.ids))...)
		}
		if !f.ids[id] {
			f.ids[id] = true
			return uint32(id)
		}
	}
}

func (f *tcpFile) failed() error {
	f.errMu.Lock()
	defer f.errMu.Unlock()
	return f.err
}

// worker sends pieces until there are none left, the file fails, or there
// are more workers than the job's parallelism, in which case it is one of
// the ones to stop.
func (f *tcpFile) worker(ctx context.Context, cancel context.CancelFunc, t *FileTask, id uint32) {
	stream := t.Progress.StartStream(id, 0, 0) // its pieces are decided as it goes
	var err error
	defer func() {
		stream.Done(err)
		f.exited <- id
	}()
	for {
		// Read the job's parallelism before every piece (a lock per piece,
		// not per packet), so a change is seen by the next piece of every stream.
		tun, want, _ := t.current()
		for n := f.live.Load(); n > int32(want); n = f.live.Load() {
			if f.live.CompareAndSwap(n, n-1) {
				return // one of the streams to stop
			}
		}
		r, ok := f.pieces.take(pieceSize(tun, f.pieces.left(), want, tcpMinPiece, tcpMaxPiece))
		if !ok || ctx.Err() != nil {
			f.live.Add(-1)
			return
		}
		if err = f.send(ctx, t, id, stream, r); err != nil {
			f.live.Add(-1)
			f.errMu.Lock()
			if f.err == nil && ctx.Err() == nil {
				f.err = err
			}
			f.errMu.Unlock()
			cancel() // the file has failed; stop the other workers
			return
		}
	}
}

func sendTCPPiece(ctx context.Context, t *FileTask, streamID uint32, stream StreamProgress, r byteRange) error {
	hdr, err := wire.RangeHeader{
		JobID:        t.JobID,
		RouteID:      t.RouteID,
		Destination:  t.Destination,
		RelativePath: t.Plan.RelativePath,
		StreamID:     streamID,
		FileSize:     t.Plan.Size,
		Offset:       uint64(r.offset),
		Length:       uint64(r.length),
	}.Encode()
	if err != nil {
		return err
	}
	buf := make([]byte, chunkSize(t.Tuning))
	for attempt := 1; ; attempt++ {
		sent, err := sendRangeOnce(ctx, t, hdr, r, buf, stream)
		if err == nil {
			return nil
		}
		stream.Add(-sent) // the retry resends these bytes
		if ctx.Err() != nil || errors.Is(err, wire.ErrRemote) || attempt >= tcpRangeAttempts {
			return err
		}
		slog.Debug("retrying tcp piece on a new connection", "job_id", t.JobID, "path", t.Plan.RelativePath, "stream", streamID, "attempt", attempt, "error", err)
	}
}

// sendRangeOnce returns the payload bytes it wrote, so a retry can undo them.
func sendRangeOnce(ctx context.Context, t *FileTask, hdr []byte, r byteRange, buf []byte, stream StreamProgress) (int64, error) {
	src, err := openRange(t.Plan, r.offset, r.length)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	conn, err := t.Target.conns.Get(ctx)
	if err != nil {
		return 0, err
	}
	t.tcp.use(conn)
	// Unblock reads/writes if the job is cancelled mid-range.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()

	readsDisk := !IsSynthetic(t.Plan.SourcePath)
	var sent int64
	spent := func(p metrics.Phase) func(time.Duration) {
		return func(d time.Duration) { t.Counters.Spent(p, d) }
	}
	w := &countingWriter{w: timedWriter{conn, spent(metrics.Send)}, onWrite: func(n int) {
		sent += int64(n)
		t.Counters.ObserveSend(n, false)
		stream.Add(int64(n))
	}}
	reader := &countingReader{r: timedReader{src, spent(metrics.Source)}, onRead: func(n int) {
		if readsDisk {
			t.Counters.ObserveDiskRead(n)
		}
	}}
	err = func() error {
		if _, err := conn.Write(hdr); err != nil {
			return err
		}
		n, err := io.CopyBuffer(w, reader, buf)
		if err != nil {
			return err
		}
		if n != r.length {
			return fmt.Errorf("source file shrank: sent %d of %d bytes", n, r.length)
		}
		start := time.Now()
		err = wire.ReadRangeReply(conn)
		t.Counters.Spent(metrics.Confirm, time.Since(start))
		if err == nil {
			t.Counters.ObserveConfirmed(int(r.length))
		}
		return err
	}()
	switch {
	case err == nil:
		t.Target.conns.Put(conn)
	case errors.Is(err, wire.ErrRemote):
		t.Target.conns.Put(conn) // the connection is still in sync
	default:
		t.tcp.discard(conn)
		t.Target.conns.Discard(conn)
		if ctx.Err() != nil {
			err = ctx.Err()
		}
	}
	return sent, err
}

var _ connSource = (*dialPool)(nil)
var _ connSource = (*reversePool)(nil)
