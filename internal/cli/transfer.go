package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/routes"
)

type transferOpts struct {
	route, jobID          string
	protocol, connectFrom string
	via                   []string
	detach, showFiles     bool
	interval              time.Duration
	tune                  tuningFlags
}

func transferCommand(a *app) *cobra.Command {
	o := &transferOpts{}
	cmd := &cobra.Command{
		Use:     "transfer [flags] <source>... <destination-dir>",
		Aliases: []string{"cp"},
		Short:   "Copy files between groverd nodes (groverd moves the bytes)",
		Long: `Copy files into a destination directory. A source file lands at
<destination-dir>/<name>; a source directory's contents land under <destination-dir>/.

With --route, the bytes follow a saved route. Direction comes from the nodes you
name, so one route serves both ways. What the route needs is opened on first use
and kept for later transfers.

Without --route, grover opens a temporary path (through --via relays if given)
and closes it afterwards. If both locations are on the same node, the node
copies locally.

Ctrl-C detaches from a --route job (it keeps running; see "grover job watch")
and aborts a one-off job.

The destination discard:// receives everything and stores nothing, like
/dev/null. With a synthetic:// source, the transfer measures the network and
the protocol alone, comparable to iperf3.`,
		Example: `  grover transfer uc:/data/run1 tacc:/scratch/in
  grover transfer --via dall uc:/data/run1 tacc:/scratch/in
  grover transfer --route uc-tacc -P 8 uc:/data/run1 tacc:/scratch/in
  grover transfer --route uc-tacc --protocol udp tacc:/scratch/out uc:/data/in
  grover transfer uc:synthetic://10737418240/10g.bin tacc:/scratch/
  grover transfer --protocol udp -P 16 uc:synthetic://10737418240/10g.bin tacc:discard://`,
		Args: cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error { return runTransfer(cmd, a, o, args) },
	}
	f := cmd.Flags()
	f.StringVarP(&o.route, "route", "r", "", "send over this saved route")
	f.StringVar(&o.jobID, "job-id", "", "job id (default: generated)")
	f.StringVar(&o.protocol, "protocol", "tcp", "data protocol: tcp|udp")
	f.StringVar(&o.connectFrom, "connect-from", "source", "one-off only: which side dials, source|destination")
	f.StringSliceVar(&o.via, "via", nil, "one-off only: relays, in order from source to destination")
	f.BoolVarP(&o.detach, "detach", "d", false, "start the job and return (with --route)")
	f.BoolVar(&o.showFiles, "files", false, "print the per-file table when the job ends")
	f.DurationVar(&o.interval, "interval", time.Second, "progress refresh interval")
	o.tune.register(f)
	return cmd
}

func runTransfer(cmd *cobra.Command, a *app, o *transferOpts, args []string) error {
	ctx := cmd.Context()
	t, err := o.tune.tuning()
	if err != nil {
		return err
	}
	srcs, dst, err := parseLocations(args)
	if err != nil {
		return err
	}
	req := &pb.StartJobRequest{JobId: o.jobID, Destination: dst.Path, Tuning: t.PB()}

	var (
		srcConn   *client.Conn
		ephemeral *pb.RouteSession
	)
	if o.route != "" {
		for _, name := range []string{"connect-from", "via"} {
			if cmd.Flags().Changed(name) {
				return errorf("--%s is part of the route and cannot be combined with --route", name)
			}
		}
		var spec orchestrate.Spec
		if srcConn, spec, err = a.onRoute(ctx, o.route, srcs, dst, o.protocol); err != nil {
			return err
		}
		s, err := orchestrate.Acquire(ctx, a.pool, spec)
		if err != nil {
			return err
		}
		req.SessionId = s.SessionId
	} else {
		if o.detach {
			return errorf("--detach needs --route (a one-off path closes when the job ends)")
		}
		var dstAddr string
		if srcConn, dstAddr, err = a.ends(ctx, srcs, dst); err != nil {
			return err
		}
		sameNode := dstAddr == srcConn.Node.Addr && len(o.via) == 0
		if !sameNode || cmd.Flags().Changed("protocol") || cmd.Flags().Changed("connect-from") {
			proto, err := routes.ParseProtocol(o.protocol)
			if err != nil {
				return err
			}
			origin, err := routes.ParseOrigin(o.connectFrom)
			if err != nil {
				return err
			}
			ephemeral, err = orchestrate.Prepare(ctx, a.pool, orchestrate.Spec{
				Source: srcConn.Node.Addr, Destination: dstAddr, Via: splitList(o.via), Protocol: proto, ConnectFrom: origin,
			})
			if err != nil {
				return err
			}
			req.SessionId = ephemeral.SessionId
			defer func() {
				if err := orchestrate.Close(context.WithoutCancel(ctx), a.pool, srcConn.Node.Addr, ephemeral.SessionId); err != nil {
					slog.Warn("closing temporary session failed", "session_id", ephemeral.SessionId, "error", err)
				}
			}()
		}
	}
	for _, s := range srcs {
		req.Sources = append(req.Sources, s.Path)
	}

	job, err := srcConn.Transfers.StartJob(ctx, req)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	if o.detach {
		if a.machine() {
			return a.emit(out, job, nil)
		}
		fmt.Fprintf(out, "started job %s on %s\nwatch with: grover job watch %s --node %s\n", job.JobId, srcConn.Node.Name, job.JobId, srcConn.Node.Name)
		return nil
	}
	final, err := watchJob(ctx, a, srcConn, job.JobId, o.interval, out)
	if err != nil {
		if ctx.Err() == nil {
			return err
		}
		if ephemeral != nil {
			_, _ = srcConn.Transfers.AbortJob(context.WithoutCancel(ctx), &pb.JobRef{JobId: job.JobId})
			fmt.Fprintf(out, "\ncanceled job %s\n", job.JobId)
		} else {
			fmt.Fprintf(out, "\ndetached; job %s keeps running. watch: grover job watch %s --node %s\n", job.JobId, job.JobId, srcConn.Node.Name)
		}
		return ctx.Err()
	}
	return reportFinal(a, out, srcConn, final, o.showFiles)
}

// watchJob shows live progress until the job ends.
func watchJob(ctx context.Context, a *app, c *client.Conn, id string, interval time.Duration, out io.Writer) (*pb.Job, error) {
	live := isTTY(out) && !a.machine()
	view := newScreen(out)
	lastPrint := time.Now() // without a terminal, a line every 10 s; short jobs print only the summary
	var prev ends
	var peerRetry time.Time // when to ask an unresponsive receiving node again
	return orchestrate.Watch(ctx, c, id, interval, pb.FileView_FILE_VIEW_NONE, func(j *pb.Job) {
		switch {
		case a.machine():
		case live && j.GetRole() == pb.EndpointRole_ENDPOINT_ROLE_SOURCE && !orchestrate.IsTerminal(j.State):
			now := ends{src: j}
			if start := time.Now(); start.After(peerRetry) {
				now = a.bothEnds(ctx, j)
				if now.dst == nil && time.Since(start) >= peerTimeout {
					peerRetry = time.Now().Add(30 * time.Second)
				}
			}
			var recent ends
			if prev.src != nil {
				recent = now.subtract(prev)
			}
			view.draw(now.liveLines(recent))
			prev = now
		case live:
			view.draw([]string{liveHeader(j), progressBody(j)})
		case orchestrate.IsTerminal(j.State): // the summary follows
		case time.Since(lastPrint) >= 10*time.Second:
			fmt.Fprintln(out, progressLine(j))
			lastPrint = time.Now()
		}
	})
}

// reportFinal prints the result, with every node's energy for the job, and
// turns a failed job into a non-zero exit.
func reportFinal(a *app, out io.Writer, c *client.Conn, j *pb.Job, files bool) error {
	e := ends{src: j}
	if full, err := a.getBoth(context.Background(), c, j.JobId, fileView(files)); err == nil {
		e = full
	}
	r := a.withEnergy(context.Background(), a.newReport(e, c))
	if err := a.printReport(out, r); err != nil {
		return err
	}
	if j.State != pb.RuntimeState_RUNTIME_STATE_DONE {
		return errorf("job %s %s", j.JobId, stateName(j.State))
	}
	return nil
}

// printReport prints a job from every node on its path.
func (a *app) printReport(out io.Writer, r report) error {
	return a.emit(out, r.proto(), func() error {
		r.print(out)
		return nil
	})
}

// printReports prints several jobs: a list for -f, one after another, each
// top down, for people.
func (a *app) printReports(out io.Writer, rs []report) error {
	list := make([]*pb.JobReport, len(rs))
	for i, r := range rs {
		list[i] = r.proto()
	}
	return a.emit(out, list, func() error {
		for i, r := range rs {
			if i > 0 {
				fmt.Fprintln(out, "\n"+strings.Repeat("─", 40)+"\n")
			}
			r.print(out)
		}
		return nil
	})
}

// watchJobs follows jobs until all have ended, one live block per job.
func watchJobs(ctx context.Context, a *app, conns []*client.Conn, ids []string, interval time.Duration, out io.Writer) ([]*pb.Job, error) {
	if len(ids) == 1 {
		j, err := watchJob(ctx, a, conns[0], ids[0], interval, out)
		return []*pb.Job{j}, err
	}
	live := isTTY(out) && !a.machine()
	var mu sync.Mutex
	latest := make([]*pb.Job, len(ids))
	finals := make([]*pb.Job, len(ids))
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			finals[i], errs[i] = orchestrate.Watch(ctx, conns[i], ids[i], interval, pb.FileView_FILE_VIEW_NONE, func(j *pb.Job) {
				mu.Lock()
				latest[i] = j
				mu.Unlock()
			})
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	view := newScreen(out)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	var lastPrint time.Time
	for {
		ended := false
		select {
		case <-done:
			ended = true
		case <-tick.C:
		}
		mu.Lock()
		var lines []string
		for i, j := range latest {
			switch {
			case j == nil:
				lines = append(lines, ids[i]+"  waiting")
			case live && !orchestrate.IsTerminal(j.State):
				lines = append(lines, liveHeader(j), progressBody(j))
			default:
				lines = append(lines, progressLine(j))
			}
		}
		mu.Unlock()
		switch {
		case a.machine():
		case live:
			view.draw(lines)
		case ended || time.Since(lastPrint) >= 10*time.Second:
			fmt.Fprintln(out, strings.Join(lines, "\n"))
			lastPrint = time.Now()
		}
		if ended {
			return finals, errors.Join(errs...)
		}
	}
}

// reportFinals prints each ended job from every node on its path, with
// energy, and fails if any did not finish.
func reportFinals(a *app, out io.Writer, conns []*client.Conn, finals []*pb.Job, files bool) error {
	if len(finals) == 1 {
		return reportFinal(a, out, conns[0], finals[0], files)
	}
	var rs []report
	var failed []string
	for i, j := range finals {
		e := ends{src: j}
		if full, err := a.getBoth(context.Background(), conns[i], j.JobId, fileView(files)); err == nil {
			e = full
		}
		rs = append(rs, a.withEnergy(context.Background(), a.newReport(e, conns[i])))
		if j.State != pb.RuntimeState_RUNTIME_STATE_DONE {
			failed = append(failed, j.JobId+" "+stateName(j.State))
		}
	}
	if err := a.printReports(out, rs); err != nil {
		return err
	}
	if len(failed) > 0 {
		return errorf("%s", strings.Join(failed, ", "))
	}
	return nil
}

func fileView(all bool) pb.FileView {
	if all {
		return pb.FileView_FILE_VIEW_ALL
	}
	return pb.FileView_FILE_VIEW_ACTIVE
}
