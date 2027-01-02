package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/tuning"
)

// nodeFlags selects which node a job command talks to.
type nodeFlags struct{ node, route string }

func (n *nodeFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVarP(&n.node, "node", "n", "", "ask only this node (profile or host:port); default: every profile")
	cmd.Flags().StringVarP(&n.route, "route", "r", "", "only this route's jobs (asks its two ends)")
}

func jobCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "job",
		Aliases: []string{"j"},
		Short:   "Inspect, watch, tune, and cancel jobs; read job history",
		Long: `Jobs live on the node that sends the data (a route's source node). The
destination node also answers "job get" for the same id with its receive-side view.

Every job command asks every profile at once (--node or --route narrows it).
Name jobs by whole id, by a part of one that names a single job (203.23), or
by a glob for several ('gts-20270101T235239-*'). Without ids, --state,
--since, --route or --node pick the jobs: "grover job cancel -s active".

"j" is short for "job": grover j ls, grover j get 203.23.`,
	}
	cmd.AddCommand(jobList(a), jobGet(a), jobWatch(a), jobTune(a), jobCancel(a), historyCommand(a))
	return cmd
}

func jobList(a *app) *cobra.Command {
	var q jobQuery
	var limit int
	var quiet bool
	cmd := &cobra.Command{
		Use:     "list [id-or-pattern...]",
		Aliases: []string{"ls"},
		Args:    cobra.ArbitraryArgs,
		Short:   "List jobs on every profile, newest first, one row each",
		Long: `List jobs on every profile (or --node / both ends of --route), newest first.
Arguments narrow the list: a part of a job id (203.23, 20270101T2352) or a
glob ('gts-20270101*').`,
		Example: `  grover j ls                                  # every job on every node
  grover j ls -s active                        # running, paused or waiting
  grover j ls 20270101T235239 -s failed        # one schedule run's failures
  grover j ls --since 1h --proto udp -l 10
  grover j ls -s running -q | xargs grover job cancel`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if quiet && a.format != "" {
				return errorf("use -q or -f, not both")
			}
			all, err := q.jobs(cmd.Context(), a, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			ids := make([]string, len(all))
			byID := make(map[string]*jobEntry, len(all))
			for i, e := range all {
				ids[i], byID[e.job.JobId] = e.job.JobId, e
			}
			ids, err = matchIDs(ids, args, false)
			if err != nil {
				return err
			}
			slices.SortStableFunc(ids, func(x, y string) int { // patterns keep newest first
				return cmp.Compare(byID[y].job.StartedAtUnixNano, byID[x].job.StartedAtUnixNano)
			})
			if limit > 0 && len(ids) > limit {
				ids = ids[:limit]
			}
			list := make([]*jobEntry, len(ids))
			jobs := make([]*pb.Job, len(ids))
			for i, id := range ids {
				list[i], jobs[i] = byID[id], byID[id].job
			}
			w := cmd.OutOrStdout()
			if quiet {
				for _, id := range ids {
					fmt.Fprintln(w, id)
				}
				return nil
			}
			return a.emit(w, jobs, func() error {
				t := table(w)
				fmt.Fprintln(t, "JOB\tSTATE\tPATH\tROUTE\tPROTO\tPROGRESS\tAVG\tSOURCE ENERGY\tDEST ENERGY\tSTARTED")
				for _, r := range list {
					j := r.job
					fmt.Fprintf(t, "%s\t%s\t%s -> %s\t%s\t%s\t%s of %s\t%s\t%s\t%s\t%s\n", j.JobId, stateName(j.State), dash(r.from), dash(r.to),
						dash(j.RouteId), protoName(j.Protocol), formatBytes(j.BytesDone), formatBytes(j.BytesTotal),
						formatRate(j.AverageBps), joulesOrDash(r.srcJ), joulesOrDash(r.dstJ), formatTime(j.StartedAtUnixNano))
				}
				return t.Flush()
			})
		},
	}
	q.register(cmd, true)
	cmd.Flags().IntVarP(&limit, "limit", "l", 0, "show at most this many (newest); 0 = all")
	cmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "print job ids only, one per line (for xargs)")
	return cmd
}

const jobArgs = "[id-or-pattern...]"

func jobGet(a *app) *cobra.Command {
	var q jobQuery
	var all bool
	cmd := &cobra.Command{
		Use: "get " + jobArgs, Aliases: []string{"show"}, Short: "Show jobs from every node on their path, with energy",
		Example: "  grover job get 203.23\n  grover job get -s running",
		RunE: func(cmd *cobra.Command, args []string) error {
			var reports []report
			err := q.each(cmd.Context(), a, args, cmd.ErrOrStderr(), func(e *jobEntry) error {
				both, err := a.getBoth(cmd.Context(), e.conn, e.job.JobId, fileView(all))
				if err != nil {
					return err
				}
				reports = append(reports, a.withEnergy(cmd.Context(), a.newReport(both, e.conn)))
				return nil
			})
			if perr := a.printReports(cmd.OutOrStdout(), reports); perr != nil {
				return perr
			}
			return err
		},
	}
	q.register(cmd, true)
	cmd.Flags().BoolVar(&all, "files", false, "list every file, not only running/failed ones")
	return cmd
}

func jobWatch(a *app) *cobra.Command {
	var q jobQuery
	var interval time.Duration
	cmd := &cobra.Command{
		Use: "watch " + jobArgs, Aliases: []string{"w"}, Short: "Follow jobs until they finish",
		Example: "  grover job watch -s active     # everything in flight",
		RunE: func(cmd *cobra.Command, args []string) error {
			jobs, err := q.pick(cmd.Context(), a, args, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			conns, ids := make([]*client.Conn, len(jobs)), make([]string, len(jobs))
			for i, e := range jobs {
				conns[i], ids[i] = e.conn, e.job.JobId
			}
			finals, err := watchJobs(cmd.Context(), a, conns, ids, interval, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			return reportFinals(a, cmd.OutOrStdout(), conns, finals, false)
		},
	}
	q.register(cmd, true)
	cmd.Flags().DurationVar(&interval, "interval", time.Second, "refresh interval")
	return cmd
}

func jobTune(a *app) *cobra.Command {
	var q jobQuery
	var tf tuningFlags
	cmd := &cobra.Command{
		Use:   "tune " + jobArgs,
		Short: "Change running jobs' tuning",
		Long: `Concurrency, parallelism and piece size take effect on files already in
flight, over TCP and UDP. More parallelism adds streams at once; less stops
streams after the piece they are sending (TCP) or from their next packet,
once what they sent is acknowledged (UDP). Less concurrency pauses the newest
files the same way; they resume where they stopped when a slot frees, before
any new file starts. Other settings apply to files that start after the change.`,
		Example: "  grover job tune 203.23 -P 16\n  grover job tune -s running -c 16 -P 4     # every running job",
		RunE: func(cmd *cobra.Command, args []string) error {
			t, err := tf.tuning()
			if err != nil {
				return err
			}
			if t == (tuning.Tuning{}) {
				return errorf("nothing to change; give at least one tuning flag (see --help)")
			}
			var jobs []*pb.Job
			err = q.each(cmd.Context(), a, args, cmd.ErrOrStderr(), func(e *jobEntry) error {
				j, err := e.conn.Transfers.TuneJob(cmd.Context(), &pb.TuneJobRequest{JobId: e.job.JobId, Tuning: t.PB()})
				if err == nil {
					jobs = append(jobs, j)
				}
				return err
			})
			w := cmd.OutOrStdout()
			if perr := a.emit(w, jobs, func() error {
				for _, j := range jobs {
					fmt.Fprintln(w, progressLine(j))
				}
				return nil
			}); perr != nil {
				return perr
			}
			return err
		},
	}
	q.register(cmd, true)
	tf.register(cmd.Flags())
	return cmd
}

func jobCancel(a *app) *cobra.Command {
	var q jobQuery
	cmd := &cobra.Command{
		Use: "cancel " + jobArgs, Aliases: []string{"stop"}, Short: "Cancel running jobs",
		Example: `  grover job cancel 203.23 168.23
  grover job cancel 'gts-20270101T235239-*'
  grover job cancel -s active               # everything in flight`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var jobs []*pb.Job
			err := q.each(cmd.Context(), a, args, cmd.ErrOrStderr(), func(e *jobEntry) error {
				j, err := e.conn.Transfers.AbortJob(cmd.Context(), &pb.JobRef{JobId: e.job.JobId})
				if err == nil {
					jobs = append(jobs, j)
				}
				return err
			})
			w := cmd.OutOrStdout()
			if perr := a.emit(w, jobs, func() error {
				for _, j := range jobs {
					fmt.Fprintf(w, "%s  %s\n", j.JobId, stateName(j.State))
				}
				return nil
			}); perr != nil {
				return perr
			}
			return err
		},
	}
	q.register(cmd, true)
	return cmd
}

// ---------------------------------------------------------------- history

func historyCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "history",
		Aliases: []string{"hist"},
		Short:   "Read job logs kept on a node (manifest, final state, snapshots, energy)",
	}
	cmd.AddCommand(historyList(a), historyGet(a), historySnapshots(a), historyEnergy(a))
	return cmd
}

// historyQuery picks logged jobs like jobQuery, from the logs on each node.
type historyQuery struct {
	jobQuery
	dest bool
}

func (h *historyQuery) register(cmd *cobra.Command) {
	h.jobQuery.register(cmd, false)
	cmd.Flags().BoolVar(&h.dest, "dest", false, "read the destination-side log instead of the source-side one")
}

func (h *historyQuery) role() pb.EndpointRole {
	if h.dest {
		return pb.EndpointRole_ENDPOINT_ROLE_DESTINATION
	}
	return pb.EndpointRole_ENDPOINT_ROLE_SOURCE
}

// historyRow is one logged job: the sender's entry when there is one, and
// each end's entry, node and energy while the job ran.
type historyRow struct {
	entry            *pb.HistoryEntry
	src, dst         *pb.HistoryEntry
	from, to         string
	srcConn, dstConn *client.Conn
}

// rows lists logged jobs passing the flags, newest first. limit is per node
// (0 = all).
func (h *historyQuery) rows(ctx context.Context, a *app, warn io.Writer, limit uint32) ([]*historyRow, error) {
	keep, err := h.filter()
	if err != nil {
		return nil, err
	}
	req := &pb.ListHistoryRequest{RouteId: h.route, Limit: limit}
	if h.since > 0 {
		req.SinceUnixNano = time.Now().Add(-h.since).UnixNano()
	}
	conns, lists, err := h.askNodes(ctx, a, warn, func(ctx context.Context, c *client.Conn) (any, error) {
		list, err := c.History.ListHistory(ctx, req)
		return list.GetJobs(), err
	})
	if err != nil {
		return nil, err
	}
	byID := map[string]*historyRow{}
	for i, c := range conns {
		for _, e := range lists[i].([]*pb.HistoryEntry) {
			r := byID[e.JobId]
			if r == nil {
				r = &historyRow{}
				byID[e.JobId] = r
			}
			if e.Role == pb.EndpointRole_ENDPOINT_ROLE_SOURCE {
				r.entry, r.src, r.from, r.srcConn = e, e, c.Node.Name, c
				continue
			}
			r.dst, r.to, r.dstConn = e, c.Node.Name, c
			if r.entry == nil {
				r.entry = e
			}
		}
	}
	out := make([]*historyRow, 0, len(byID))
	for _, r := range byID {
		if keep(r.entry.State, 0, r.entry.StartedAtUnixNano) {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(x, y *historyRow) int {
		if c := cmp.Compare(y.entry.StartedAtUnixNano, x.entry.StartedAtUnixNano); c != 0 {
			return c
		}
		return strings.Compare(x.entry.JobId, y.entry.JobId)
	})
	return out, nil
}

// pickLogs returns the logged jobs the arguments and flags name, in
// argument order, and errors for arguments that name none (or several).
func (h *historyQuery) pickLogs(ctx context.Context, a *app, args []string, warn io.Writer) ([]*historyRow, error) {
	if len(args) == 0 && !h.narrowed() {
		return nil, errNoSelection
	}
	rows, err := h.rows(ctx, a, warn, 0)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*historyRow, len(rows))
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i], byID[r.entry.JobId] = r.entry.JobId, r
	}
	picked, perr := matchIDs(ids, args, true)
	if len(picked) == 0 && perr == nil {
		return nil, errorf("no logged job matches")
	}
	out := make([]*historyRow, len(picked))
	for i, id := range picked {
		out[i] = byID[id]
	}
	return out, perr
}

// eachLog runs fn with the node holding the chosen role's log for every
// picked job, in order, and carries on past failures.
func (h *historyQuery) eachLog(ctx context.Context, a *app, args []string, warn io.Writer, fn func(id string, c *client.Conn) error) error {
	rows, err := h.pickLogs(ctx, a, args, warn)
	errs := []error{err}
	for _, r := range rows {
		c := r.srcConn
		if h.dest {
			c = r.dstConn
		}
		err := errorf("no %s log", roleName(h.role()))
		if c != nil {
			err = fn(r.entry.JobId, c)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", r.entry.JobId, err))
		}
	}
	return errors.Join(errs...)
}

// loggedReport builds a job's report from both ends' logs: each end's final
// state, node, and energy while the job ran; relays' energy comes from
// their power logs, as for a live job.
func (a *app) loggedReport(ctx context.Context, r *historyRow) (report, error) {
	var (
		rep report
		wg  sync.WaitGroup
		mu  sync.Mutex
	)
	read := func(c *client.Conn, role pb.EndpointRole, dest bool) {
		defer wg.Done()
		rec, err := c.History.GetHistory(ctx, &pb.HistoryRef{JobId: r.entry.JobId, Role: role})
		if err != nil || rec.Final == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if dest {
			rep.dst = rec.Final
		} else {
			rep.src = rec.Final
		}
		if rep.logs == nil {
			rep.logs = map[string]string{}
		}
		rep.logs[roleName(role)] = rec.GetEntry().GetDir()
	}
	if r.srcConn != nil {
		wg.Add(1)
		go read(r.srcConn, pb.EndpointRole_ENDPOINT_ROLE_SOURCE, false)
	}
	if r.dstConn != nil {
		wg.Add(1)
		go read(r.dstConn, pb.EndpointRole_ENDPOINT_ROLE_DESTINATION, true)
	}
	wg.Wait()
	if rep.src == nil && rep.dst == nil {
		return rep, errorf("no final state logged (job still running, or groverd stopped mid-job)")
	}
	rep.srcName, rep.dstName = r.from, r.to
	if rep.dstName == "" && rep.src.GetDestinationControl() != "" {
		rep.dstName = a.cfg.NameOf(rep.src.GetDestinationControl())
	}
	rep = a.withEnergy(ctx, rep)
	// The ends' own job logs hold their energy for the job; prefer them.
	for _, e := range rep.energy {
		var joules float64
		switch e.GetRole() {
		case "source":
			joules = r.src.GetEnergyJoules()
		case "destination":
			joules = r.dst.GetEnergyJoules()
		}
		if joules > 0 {
			e.Joules, e.Unavailable = joules, ""
		}
	}
	return rep, nil
}

func historyList(a *app) *cobra.Command {
	var h historyQuery
	var limit uint32
	var quiet bool
	cmd := &cobra.Command{
		Use: "list [id-or-pattern...]", Aliases: []string{"ls"}, Short: "List logged jobs on every profile, newest first, one row each",
		Example: "  grover job history ls 20270101T235239 -l 0\n  grover job history ls -s failed --since 24h",
		RunE: func(cmd *cobra.Command, args []string) error {
			if quiet && a.format != "" {
				return errorf("use -q or -f, not both")
			}
			perNode := limit // enough when nothing below drops rows
			if len(args) > 0 || len(h.states) > 0 {
				perNode = 0
			}
			rows, err := h.rows(cmd.Context(), a, cmd.ErrOrStderr(), perNode)
			if err != nil {
				return err
			}
			byID := make(map[string]*historyRow, len(rows))
			ids := make([]string, len(rows))
			for i, r := range rows {
				ids[i], byID[r.entry.JobId] = r.entry.JobId, r
			}
			if ids, err = matchIDs(ids, args, false); err != nil {
				return err
			}
			slices.SortStableFunc(ids, func(x, y string) int {
				return cmp.Compare(byID[y].entry.StartedAtUnixNano, byID[x].entry.StartedAtUnixNano)
			})
			if limit > 0 && len(ids) > int(limit) {
				ids = ids[:limit]
			}
			list := make([]*historyRow, len(ids))
			var entries []*pb.HistoryEntry
			for i, id := range ids {
				r := byID[id]
				list[i] = r
				for _, e := range []*pb.HistoryEntry{r.src, r.dst} {
					if e != nil {
						entries = append(entries, e)
					}
				}
			}
			w := cmd.OutOrStdout()
			if quiet {
				for _, id := range ids {
					fmt.Fprintln(w, id)
				}
				return nil
			}
			return a.emit(w, entries, func() error { return printHistoryTable(w, list) })
		},
	}
	h.jobQuery.register(cmd, false)
	cmd.Flags().Uint32VarP(&limit, "limit", "l", 50, "show at most this many (newest); 0 = all")
	cmd.Flags().BoolVarP(&quiet, "quiet", "q", false, "print job ids only, one per line (for xargs)")
	return cmd
}

// joulesOrDash formats energy, or "-" when the node logged none.
func joulesOrDash(v float64) string {
	if v <= 0 {
		return "-"
	}
	return formatJoules(v)
}

func printHistoryTable(w io.Writer, rows []*historyRow) error {
	t := table(w)
	fmt.Fprintln(t, "JOB\tSTATE\tPATH\tROUTE\tBYTES\tDURATION\tAVG\tSOURCE ENERGY\tDEST ENERGY\tSTARTED")
	for _, r := range rows {
		e := r.entry
		fmt.Fprintf(t, "%s\t%s\t%s -> %s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", e.JobId, stateName(e.State), dash(r.from), dash(r.to), dash(e.RouteId),
			formatBytes(e.BytesDone), formatDuration(time.Duration(e.DurationSeconds*float64(time.Second))),
			formatRate(e.ThroughputBps), joulesOrDash(r.src.GetEnergyJoules()), joulesOrDash(r.dst.GetEnergyJoules()), formatTime(e.StartedAtUnixNano))
	}
	return t.Flush()
}

func historyGet(a *app) *cobra.Command {
	var q historyQuery
	cmd := &cobra.Command{
		Use: "get " + jobArgs, Aliases: []string{"show"}, Short: "Show logged jobs from both ends' logs, like job get",
		Example: "  grover job history get 77.22\n  grover job history get 'gts-20270101T235239-*.22'",
		RunE: func(cmd *cobra.Command, args []string) error {
			rows, err := q.pickLogs(cmd.Context(), a, args, cmd.ErrOrStderr())
			errs := []error{err}
			var reports []report
			for _, r := range rows {
				rep, err := a.loggedReport(cmd.Context(), r)
				if err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", r.entry.JobId, err))
					continue
				}
				reports = append(reports, rep)
			}
			if perr := a.printReports(cmd.OutOrStdout(), reports); perr != nil {
				return perr
			}
			return errors.Join(errs...)
		},
	}
	q.jobQuery.register(cmd, false)
	return cmd
}

func historySnapshots(a *app) *cobra.Command {
	var h historyQuery
	var limit uint32
	cmd := &cobra.Command{
		Use: "snapshots " + jobArgs, Short: "Print per-second snapshots (-f json for full records)",
		RunE: func(cmd *cobra.Command, args []string) error {
			var snaps []*pb.Job
			err := h.eachLog(cmd.Context(), a, args, cmd.ErrOrStderr(), func(id string, c *client.Conn) error {
				list, err := c.History.ListSnapshots(cmd.Context(), &pb.ListSnapshotsRequest{JobId: id, Role: h.role(), Limit: limit})
				if err == nil {
					snaps = append(snaps, list.GetJobs()...)
				}
				return err
			})
			if perr := a.emit(cmd.OutOrStdout(), snaps, func() error { return printSnapshots(cmd.OutOrStdout(), snaps, h.dest) }); perr != nil {
				return perr
			}
			return err
		},
	}
	h.register(cmd)
	cmd.Flags().Uint32Var(&limit, "limit", 0, "maximum snapshots per job (0 = all)")
	return cmd
}

func printSnapshots(w io.Writer, snaps []*pb.Job, dest bool) error {
	t := table(w)
	if dest {
		fmt.Fprintln(t, "JOB\tTIME\tRECEIVED\tCURRENT\tPACKETS\tDUPLICATE\tGAPS\tQUEUE\tDROPPED\tLIMITED BY")
	} else {
		fmt.Fprintln(t, "JOB\tTIME\tBYTES\tCURRENT\tRTT MS\tIN FLIGHT\tWINDOW\tPACING AT\tRESENT\tLIMITED BY")
	}
	var prev ends
	for i, j := range snaps {
		if i > 0 && snaps[i-1].GetJobId() != j.GetJobId() {
			prev = ends{}
		}
		now := ends{src: asRole(j, false), dst: asRole(j, true)}
		limit := "-"
		if prev.src != nil || prev.dst != nil {
			limit = now.subtract(prev).limitedBy()
		}
		prev = now
		if dest {
			m := j.GetReceive()
			fmt.Fprintf(t, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%s\n", j.GetJobId(), formatTime(j.SampledAtUnixNano), formatBytes(j.BytesDone),
				formatRate(j.CurrentBps), m.GetPackets(), m.GetDuplicates(), m.GetGaps(), m.GetQueuePackets(), m.GetQueueDrops()+m.GetSocketDrops(), limit)
			continue
		}
		m := j.GetSend()
		pacing := "-"
		if m.GetPacingRateBps() > 0 {
			pacing = formatRate(m.GetPacingRateBps())
		}
		fmt.Fprintf(t, "%s\t%s\t%s\t%s\t%.1f\t%s\t%s\t%s\t%d\t%s\n", j.GetJobId(), formatTime(j.SampledAtUnixNano), formatBytes(j.BytesDone),
			formatRate(j.CurrentBps), m.GetRttLastMs(), formatBytes(m.GetInflightBytes()), formatBytes(m.GetWindowBytes()),
			pacing, m.GetRetransmitsGap()+m.GetRetransmitsTimeout()+m.GetTcpRetransmits(), limit)
	}
	return t.Flush()
}

func historyEnergy(a *app) *cobra.Command {
	var h historyQuery
	var limit uint32
	cmd := &cobra.Command{
		Use: "energy " + jobArgs, Short: "Print jobs' raw energy.csv (one header, then every job's rows)",
		RunE: func(cmd *cobra.Command, args []string) error {
			var logs []*pb.EnergyCSV
			err := h.eachLog(cmd.Context(), a, args, cmd.ErrOrStderr(), func(id string, c *client.Conn) error {
				csv, err := c.History.GetEnergy(cmd.Context(), &pb.EnergyRequest{JobId: id, Role: h.role(), Limit: limit})
				switch {
				case err != nil:
					return err
				case csv.Header == "":
					return errorf("no energy log (is the node's energy monitor on?)")
				}
				logs = append(logs, csv)
				return nil
			})
			w := cmd.OutOrStdout()
			if perr := a.emit(w, logs, func() error {
				header := ""
				for _, csv := range logs { // rows name their job, so one header serves all
					if csv.Header != header {
						fmt.Fprintln(w, csv.Header)
						header = csv.Header
					}
					if len(csv.Rows) > 0 {
						fmt.Fprintln(w, strings.Join(csv.Rows, "\n"))
					}
				}
				return nil
			}); perr != nil {
				return perr
			}
			return err
		},
	}
	h.register(cmd)
	cmd.Flags().Uint32Var(&limit, "limit", 0, "maximum rows per job (0 = all)")
	return cmd
}

// asRole returns the job if it is the receiving (or sending) view, else nil.
func asRole(j *pb.Job, dest bool) *pb.Job {
	if (j.GetRole() == pb.EndpointRole_ENDPOINT_ROLE_DESTINATION) == dest {
		return j
	}
	return nil
}
