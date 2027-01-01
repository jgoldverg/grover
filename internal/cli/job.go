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
	cmd.Flags().StringVarP(&n.node, "node", "n", "", "node to ask (profile or host:port); default: find each job on every profile")
	cmd.Flags().StringVarP(&n.route, "route", "r", "", "ask both ends of this route")
}

// conns returns the nodes to ask: both ends of --route, --node, or every
// profile when neither is given (the default node if there are none).
func (n *nodeFlags) conns(ctx context.Context, a *app) ([]*client.Conn, error) {
	var names []string
	switch {
	case n.route != "" && n.node != "":
		return nil, errorf("use --node or --route, not both")
	case n.route != "":
		r, err := a.route(ctx, n.route)
		if err != nil {
			return nil, err
		}
		names = []string{r.A, r.B}
	case n.node != "":
		names = []string{n.node}
	default:
		names = a.allNodes()
	}
	if len(names) == 1 {
		c, err := a.conn(ctx, names[0])
		if err != nil {
			return nil, err
		}
		return []*client.Conn{c}, nil
	}
	// Several nodes: ask the ones that answer; a down node does not block the rest.
	var (
		mu  sync.Mutex
		out []*client.Conn
	)
	a.onNodes(ctx, names, func(_ context.Context, c *client.Conn) error {
		mu.Lock()
		out = append(out, c)
		mu.Unlock()
		return nil
	})
	if len(out) == 0 {
		return nil, errorf("no node answered (%s)", strings.Join(names, ", "))
	}
	slices.SortFunc(out, func(x, y *client.Conn) int { return strings.Compare(x.Node.Name, y.Node.Name) })
	return out, nil
}

// connFor returns the node to ask about one job: the one that sent it.
func (n *nodeFlags) connFor(ctx context.Context, a *app, jobID string) (*client.Conn, error) {
	conns, err := n.conns(ctx, a)
	if err != nil {
		return nil, err
	}
	if len(conns) == 1 {
		return conns[0], nil
	}
	var receiver *client.Conn
	for _, c := range conns {
		j, err := c.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: jobID})
		switch {
		case err != nil:
		case j.Role == pb.EndpointRole_ENDPOINT_ROLE_SOURCE:
			return c, nil
		case receiver == nil:
			receiver = c
		}
	}
	if receiver != nil {
		return receiver, nil // the sender forgot it (groverd restarted); the receiver still knows it
	}
	return nil, errorf("no node knows job %s", jobID)
}

// eachJob runs fn for every job id on the node that has it, in order, and
// carries on past failures, which it returns together.
func eachJob(ctx context.Context, a *app, n *nodeFlags, ids []string, fn func(id string, c *client.Conn) error) error {
	var errs []error
	for _, id := range ids {
		c, err := n.connFor(ctx, a, id)
		if err == nil {
			err = fn(id, c)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func jobCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "job",
		Short: "Inspect, watch, tune, and cancel jobs; read job history",
		Long: `Jobs live on the node that sends the data (a route's source node). The
destination node also answers "job get" for the same id with its receive-side view.

Commands that take job ids take any number of them, and find each job on
every profile unless --node or --route says where to look.`,
	}
	cmd.AddCommand(jobList(a), jobGet(a), jobWatch(a), jobTune(a), jobCancel(a), historyCommand(a))
	return cmd
}

func jobList(a *app) *cobra.Command {
	var n nodeFlags
	cmd := &cobra.Command{
		Use: "list", Aliases: []string{"ls"}, Short: "List jobs, one row each (every profile unless --node or --route)", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			conns, err := n.conns(cmd.Context(), a)
			if err != nil {
				return err
			}
			rows := map[string]*jobRow{}
			for _, c := range conns {
				list, err := c.Transfers.ListJobs(cmd.Context(), &pb.ListJobsRequest{RouteId: n.route})
				if err != nil {
					return err
				}
				for _, j := range list.GetJobs() {
					r := rows[j.JobId]
					if r == nil {
						r = &jobRow{}
						rows[j.JobId] = r
					}
					if j.Role == pb.EndpointRole_ENDPOINT_ROLE_SOURCE {
						r.job, r.from = j, c.Node.Name
						if j.GetDestinationControl() != "" {
							r.to = a.cfg.NameOf(j.GetDestinationControl())
						}
					} else {
						r.to = c.Node.Name
						if r.job == nil {
							r.job = j
						}
					}
				}
			}
			list := make([]*jobRow, 0, len(rows))
			for _, r := range rows {
				list = append(list, r)
			}
			slices.SortFunc(list, func(x, y *jobRow) int {
				return cmp.Compare(y.job.GetStartedAtUnixNano(), x.job.GetStartedAtUnixNano())
			})
			jobs := make([]*pb.Job, len(list))
			for i, r := range list {
				jobs[i] = r.job
			}
			w := cmd.OutOrStdout()
			return a.emit(w, jobs, func() error {
				t := table(w)
				fmt.Fprintln(t, "JOB\tSTATE\tPATH\tROUTE\tPROTO\tPROGRESS\tAVG\tSTARTED")
				for _, r := range list {
					j := r.job
					fmt.Fprintf(t, "%s\t%s\t%s -> %s\t%s\t%s\t%s of %s\t%s\t%s\n", j.JobId, stateName(j.State), dash(r.from), dash(r.to),
						dash(j.RouteId), protoName(j.Protocol), formatBytes(j.BytesDone), formatBytes(j.BytesTotal),
						formatRate(j.AverageBps), formatTime(j.StartedAtUnixNano))
				}
				return t.Flush()
			})
		},
	}
	n.register(cmd)
	return cmd
}

// jobRow is one job in a list: the sender's view when there is one (the
// receiver's can say running for a few seconds after the job ended), and the
// nodes at both ends.
type jobRow struct {
	job      *pb.Job
	from, to string
}

func jobGet(a *app) *cobra.Command {
	var n nodeFlags
	var all bool
	cmd := &cobra.Command{
		Use: "get <job-id>...", Short: "Show jobs from every node on their path, with energy", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var reports []report
			err := eachJob(cmd.Context(), a, &n, args, func(id string, c *client.Conn) error {
				e, err := a.getBoth(cmd.Context(), c, id, fileView(all))
				if err != nil {
					return err
				}
				reports = append(reports, a.withEnergy(cmd.Context(), a.newReport(e, c)))
				return nil
			})
			if perr := a.printReports(cmd.OutOrStdout(), reports); perr != nil {
				return perr
			}
			return err
		},
	}
	n.register(cmd)
	cmd.Flags().BoolVar(&all, "files", false, "list every file, not only running/failed ones")
	return cmd
}

func jobWatch(a *app) *cobra.Command {
	var n nodeFlags
	var interval time.Duration
	cmd := &cobra.Command{
		Use: "watch <job-id>...", Short: "Follow jobs until they finish", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var (
				conns []*client.Conn
				ids   []string
			)
			if err := eachJob(cmd.Context(), a, &n, args, func(id string, c *client.Conn) error {
				conns, ids = append(conns, c), append(ids, id)
				return nil
			}); err != nil {
				return err
			}
			finals, err := watchJobs(cmd.Context(), a, conns, ids, interval, cmd.OutOrStdout())
			if err != nil {
				return err
			}
			return reportFinals(a, cmd.OutOrStdout(), conns, finals, false)
		},
	}
	n.register(cmd)
	cmd.Flags().DurationVar(&interval, "interval", time.Second, "refresh interval")
	return cmd
}

func jobTune(a *app) *cobra.Command {
	var n nodeFlags
	var tf tuningFlags
	cmd := &cobra.Command{
		Use:   "tune <job-id>...",
		Short: "Change running jobs' tuning",
		Long: `Concurrency, parallelism and piece size take effect on files already in
flight, over TCP and UDP. More parallelism adds streams at once; less stops
streams after the piece they are sending (TCP) or from their next packet,
once what they sent is acknowledged (UDP). Less concurrency pauses the newest
files the same way; they resume where they stopped when a slot frees, before
any new file starts. Other settings apply to files that start after the change.`,
		Example: "  grover job tune job-20261122-1 job-20261122-2 -c 16 -P 4",
		Args:    cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			t, err := tf.tuning()
			if err != nil {
				return err
			}
			if t == (tuning.Tuning{}) {
				return errorf("nothing to change; give at least one tuning flag (see --help)")
			}
			var jobs []*pb.Job
			err = eachJob(cmd.Context(), a, &n, args, func(id string, c *client.Conn) error {
				j, err := c.Transfers.TuneJob(cmd.Context(), &pb.TuneJobRequest{JobId: id, Tuning: t.PB()})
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
	n.register(cmd)
	tf.register(cmd.Flags())
	return cmd
}

func jobCancel(a *app) *cobra.Command {
	var n nodeFlags
	cmd := &cobra.Command{
		Use: "cancel <job-id>...", Short: "Cancel running jobs", Args: cobra.MinimumNArgs(1),
		Example: `  grover job cancel job-1 job-2
  grover job list -f '{{if eq .state "RUNTIME_STATE_RUNNING"}}{{.jobId}}{{end}}' | xargs grover job cancel`,
		RunE: func(cmd *cobra.Command, args []string) error {
			var jobs []*pb.Job
			err := eachJob(cmd.Context(), a, &n, args, func(id string, c *client.Conn) error {
				j, err := c.Transfers.AbortJob(cmd.Context(), &pb.JobRef{JobId: id})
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
	n.register(cmd)
	return cmd
}

// ---------------------------------------------------------------- history

func historyCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "history",
		Short: "Read job logs kept on a node (manifest, final state, snapshots, energy)",
	}
	cmd.AddCommand(historyList(a), historyGet(a), historySnapshots(a), historyEnergy(a))
	return cmd
}

type historyFlags struct {
	nodeFlags
	dest bool
}

func (h *historyFlags) register(cmd *cobra.Command) {
	h.nodeFlags.register(cmd)
	cmd.Flags().BoolVar(&h.dest, "dest", false, "read the destination-side log instead of the source-side one")
}

// connFor returns the node holding the log for one job and role. Logs outlive
// the in-memory job, so with --route both ends are asked for the log itself.
func (h *historyFlags) connFor(ctx context.Context, a *app, jobID string) (*client.Conn, error) {
	conns, err := h.conns(ctx, a)
	if err != nil {
		return nil, err
	}
	if len(conns) == 1 {
		return conns[0], nil
	}
	for _, c := range conns {
		if _, err := c.History.GetHistory(ctx, &pb.HistoryRef{JobId: jobID, Role: h.role()}); err == nil {
			return c, nil
		}
	}
	return nil, errorf("no node has a %s log for job %s", roleName(h.role()), jobID)
}

func (h *historyFlags) role() pb.EndpointRole {
	if h.dest {
		return pb.EndpointRole_ENDPOINT_ROLE_DESTINATION
	}
	return pb.EndpointRole_ENDPOINT_ROLE_SOURCE
}

func historyList(a *app) *cobra.Command {
	var n nodeFlags
	var limit uint32
	var since time.Duration
	cmd := &cobra.Command{
		Use: "list", Aliases: []string{"ls"}, Short: "List logged jobs, newest first, one row each", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			conns, err := n.conns(cmd.Context(), a)
			if err != nil {
				return err
			}
			req := &pb.ListHistoryRequest{RouteId: n.route, Limit: limit}
			if since > 0 {
				req.SinceUnixNano = time.Now().Add(-since).UnixNano()
			}
			rows := map[string]*historyRow{}
			var all []*pb.HistoryEntry
			for _, c := range conns {
				part, err := c.History.ListHistory(cmd.Context(), req)
				if err != nil {
					return err
				}
				for _, e := range part.GetJobs() {
					all = append(all, e)
					r := rows[e.JobId]
					if r == nil {
						r = &historyRow{}
						rows[e.JobId] = r
					}
					if e.Role == pb.EndpointRole_ENDPOINT_ROLE_SOURCE {
						r.entry, r.from, r.fromJ = e, c.Node.Name, e.EnergyJoules
					} else {
						r.to, r.toJ = c.Node.Name, e.EnergyJoules
						if r.entry == nil {
							r.entry = e
						}
					}
				}
			}
			list := make([]*historyRow, 0, len(rows))
			for _, r := range rows {
				list = append(list, r)
			}
			slices.SortFunc(list, func(x, y *historyRow) int {
				return cmp.Compare(y.entry.GetStartedAtUnixNano(), x.entry.GetStartedAtUnixNano())
			})
			return a.emit(cmd.OutOrStdout(), all, func() error {
				return printHistoryTable(cmd.OutOrStdout(), list)
			})
		},
	}
	n.register(cmd)
	cmd.Flags().Uint32Var(&limit, "limit", 50, "maximum entries per node (0 = all)")
	cmd.Flags().DurationVar(&since, "since", 0, "only jobs started within this duration, e.g. 24h")
	return cmd
}

// historyRow is one logged job: the sender's log when there is one, and each
// end's node and energy while the job ran.
type historyRow struct {
	entry      *pb.HistoryEntry
	from, to   string
	fromJ, toJ float64
}

func printHistoryTable(w io.Writer, rows []*historyRow) error {
	joules := func(v float64) string {
		if v <= 0 {
			return "-"
		}
		return formatJoules(v)
	}
	t := table(w)
	fmt.Fprintln(t, "JOB\tSTATE\tPATH\tROUTE\tBYTES\tDURATION\tAVG\tSOURCE ENERGY\tDEST ENERGY\tSTARTED")
	for _, r := range rows {
		e := r.entry
		fmt.Fprintf(t, "%s\t%s\t%s -> %s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", e.JobId, stateName(e.State), dash(r.from), dash(r.to), dash(e.RouteId),
			formatBytes(e.BytesDone), formatDuration(time.Duration(e.DurationSeconds*float64(time.Second))),
			formatRate(e.ThroughputBps), joules(r.fromJ), joules(r.toJ), formatTime(e.StartedAtUnixNano))
	}
	return t.Flush()
}

func historyGet(a *app) *cobra.Command {
	var h historyFlags
	cmd := &cobra.Command{
		Use: "get <job-id>...", Short: "Show logged jobs: summary, manifest, and final state", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var recs []*pb.HistoryRecord
			err := eachJob(cmd.Context(), a, &h.nodeFlags, args, func(id string, _ *client.Conn) error {
				c, err := h.connFor(cmd.Context(), a, id)
				if err != nil {
					return err
				}
				rec, err := c.History.GetHistory(cmd.Context(), &pb.HistoryRef{JobId: id, Role: h.role()})
				if err == nil {
					recs = append(recs, rec)
				}
				return err
			})
			w := cmd.OutOrStdout()
			if perr := a.emit(w, recs, func() error {
				for i, rec := range recs {
					if i > 0 {
						fmt.Fprintln(w, "\n"+strings.Repeat("─", 40)+"\n")
					}
					printHistoryRecord(w, rec)
				}
				return nil
			}); perr != nil {
				return perr
			}
			return err
		},
	}
	h.register(cmd)
	return cmd
}

func printHistoryRecord(w io.Writer, rec *pb.HistoryRecord) {
	head := section{}
	head.add("log dir", "%s", rec.GetEntry().GetDir())
	if e := rec.GetEntry().GetEnergyJoules(); e > 0 {
		head.add("energy", "%s (this node, while the job ran)", formatJoules(e))
	}
	writeSections(w, []section{head})
	fmt.Fprintln(w)
	if rec.Final != nil {
		report{ends: ends{src: asRole(rec.Final, false), dst: asRole(rec.Final, true)}}.print(w)
		return
	}
	fmt.Fprintf(w, "no final.json yet (job running or groverd stopped mid-job); %d files planned\n", len(rec.Manifest.GetFiles()))
}

func historySnapshots(a *app) *cobra.Command {
	var h historyFlags
	var limit uint32
	cmd := &cobra.Command{
		Use: "snapshots <job-id>...", Short: "Print per-second snapshots (-f json for full records)", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var snaps []*pb.Job
			err := eachJob(cmd.Context(), a, &h.nodeFlags, args, func(id string, _ *client.Conn) error {
				c, err := h.connFor(cmd.Context(), a, id)
				if err != nil {
					return err
				}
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
	var h historyFlags
	var limit uint32
	cmd := &cobra.Command{
		Use: "energy <job-id>...", Short: "Print jobs' raw energy.csv (one header, then every job's rows)", Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var logs []*pb.EnergyCSV
			err := eachJob(cmd.Context(), a, &h.nodeFlags, args, func(id string, _ *client.Conn) error {
				c, err := h.connFor(cmd.Context(), a, id)
				if err != nil {
					return err
				}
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
