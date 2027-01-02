package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
)

// jobQuery picks jobs for every job command: by id, part of an id, or glob,
// narrowed by state, protocol, start time, route, or node. The nodes are
// asked in parallel; by default that is every profile.
type jobQuery struct {
	nodeFlags
	states []string
	proto  string
	since  time.Duration
}

// register adds the query flags. proto is false for job logs, which do not
// record the protocol.
func (q *jobQuery) register(cmd *cobra.Command, proto bool) {
	q.nodeFlags.register(cmd)
	f := cmd.Flags()
	f.StringSliceVarP(&q.states, "state", "s", nil, "only jobs in these states (comma-separated): running, paused, ready, done, failed, canceled; active = not finished; finished = done, failed or canceled")
	f.DurationVar(&q.since, "since", 0, "only jobs started within this long, e.g. 2h")
	if proto {
		f.StringVar(&q.proto, "proto", "", "only tcp or only udp jobs")
	}
}

// narrowed says a flag picks jobs, so a command may run without job ids.
func (q *jobQuery) narrowed() bool {
	return len(q.states) > 0 || q.proto != "" || q.since > 0 || q.route != "" || q.node != ""
}

var stateGroups = map[string][]pb.RuntimeState{
	"ready":    {pb.RuntimeState_RUNTIME_STATE_READY},
	"running":  {pb.RuntimeState_RUNTIME_STATE_RUNNING},
	"paused":   {pb.RuntimeState_RUNTIME_STATE_PAUSED},
	"done":     {pb.RuntimeState_RUNTIME_STATE_DONE},
	"failed":   {pb.RuntimeState_RUNTIME_STATE_FAILED},
	"canceled": {pb.RuntimeState_RUNTIME_STATE_ABORTED},
	"aborted":  {pb.RuntimeState_RUNTIME_STATE_ABORTED},
	"active":   {pb.RuntimeState_RUNTIME_STATE_READY, pb.RuntimeState_RUNTIME_STATE_RUNNING, pb.RuntimeState_RUNTIME_STATE_PAUSED},
	"finished": {pb.RuntimeState_RUNTIME_STATE_DONE, pb.RuntimeState_RUNTIME_STATE_FAILED, pb.RuntimeState_RUNTIME_STATE_ABORTED},
}

// filter returns a test for one job's state, protocol and start time.
func (q *jobQuery) filter() (func(pb.RuntimeState, pb.DataProtocol, int64) bool, error) {
	var states map[pb.RuntimeState]bool
	for _, s := range q.states {
		group, ok := stateGroups[strings.ToLower(strings.TrimSpace(s))]
		if !ok {
			return nil, errorf("--state %q: use running, paused, ready, done, failed, canceled, active or finished", s)
		}
		if states == nil {
			states = map[pb.RuntimeState]bool{}
		}
		for _, st := range group {
			states[st] = true
		}
	}
	var proto pb.DataProtocol
	switch strings.ToLower(q.proto) {
	case "":
	case "tcp":
		proto = pb.DataProtocol_DATA_PROTOCOL_TCP
	case "udp":
		proto = pb.DataProtocol_DATA_PROTOCOL_UDP
	default:
		return nil, errorf("--proto %q: use tcp or udp", q.proto)
	}
	var after int64
	if q.since > 0 {
		after = time.Now().Add(-q.since).UnixNano()
	}
	return func(s pb.RuntimeState, p pb.DataProtocol, started int64) bool {
		return (states == nil || states[s]) &&
			(proto == 0 || p == proto) &&
			(started == 0 || started >= after) // not started yet counts as now
	}, nil
}

// names returns the nodes to ask: both ends of --route, --node, or every
// profile (the default node if there are none).
func (n *nodeFlags) names(ctx context.Context, a *app) ([]string, error) {
	switch {
	case n.route != "" && n.node != "":
		return nil, errorf("use --node or --route, not both")
	case n.route != "":
		r, err := a.route(ctx, n.route)
		if err != nil {
			return nil, err
		}
		return []string{r.A, r.B}, nil
	case n.node != "":
		return []string{n.node}, nil
	}
	return a.allNodes(), nil
}

// askNodes runs fn on every node to ask, in parallel, in node name order of
// the answers. A node that is down is named on warn and skipped; it is an
// error only when none answers.
func (n *nodeFlags) askNodes(ctx context.Context, a *app, warn io.Writer, fn func(context.Context, *client.Conn) (any, error)) ([]*client.Conn, []any, error) {
	names, err := n.names(ctx, a)
	if err != nil {
		return nil, nil, err
	}
	type answer struct {
		c *client.Conn
		v any
	}
	var (
		mu      sync.Mutex
		answers []answer
	)
	failed := a.onNodes(ctx, names, func(ctx context.Context, c *client.Conn) error {
		v, err := fn(ctx, c)
		if err != nil {
			return err
		}
		mu.Lock()
		answers = append(answers, answer{c, v})
		mu.Unlock()
		return nil
	})
	if len(answers) == 0 {
		return nil, nil, errorf("no node answered: %s", strings.Join(failed, ", "))
	}
	if len(failed) > 0 {
		fmt.Fprintf(warn, "not asked (no answer): %s\n", strings.Join(failed, ", "))
	}
	slices.SortFunc(answers, func(x, y answer) int { return strings.Compare(x.c.Node.Name, y.c.Node.Name) })
	conns, vals := make([]*client.Conn, len(answers)), make([]any, len(answers))
	for i, ans := range answers {
		conns[i], vals[i] = ans.c, ans.v
	}
	return conns, vals, nil
}

// jobEntry is one job: the sender's view when there is one (the receiver's
// can say running for a few seconds after the job ended), the nodes at both
// ends, and the node to ask about it (the sender, else the receiver).
type jobEntry struct {
	job        *pb.Job
	from, to   string
	conn       *client.Conn
	srcJ, dstJ float64 // each end's whole-node energy while the job ran, from its job log; 0 = none
}

// nodeJobs is one node's answer: its jobs and, from its job logs, each
// job's energy on that node.
type nodeJobs struct {
	jobs   []*pb.Job
	joules map[string]float64 // by job id
}

// jobs lists the jobs on every node asked that pass the flags, newest first.
func (q *jobQuery) jobs(ctx context.Context, a *app, warn io.Writer) ([]*jobEntry, error) {
	keep, err := q.filter()
	if err != nil {
		return nil, err
	}
	conns, answers, err := q.askNodes(ctx, a, warn, func(ctx context.Context, c *client.Conn) (any, error) {
		list, err := c.Transfers.ListJobs(ctx, &pb.ListJobsRequest{RouteId: q.route})
		if err != nil {
			return nil, err
		}
		return nodeJobs{list.GetJobs(), jobJoules(ctx, c, list.GetJobs(), q.route)}, nil
	})
	if err != nil {
		return nil, err
	}
	byID := map[string]*jobEntry{}
	for i, c := range conns {
		ans := answers[i].(nodeJobs)
		for _, j := range ans.jobs {
			e := byID[j.JobId]
			if e == nil {
				e = &jobEntry{}
				byID[j.JobId] = e
			}
			if j.Role == pb.EndpointRole_ENDPOINT_ROLE_SOURCE {
				e.job, e.from, e.conn, e.srcJ = j, c.Node.Name, c, ans.joules[j.JobId]
				if j.GetDestinationControl() != "" && e.to == "" {
					e.to = a.cfg.NameOf(j.GetDestinationControl())
				}
				continue
			}
			e.to, e.dstJ = c.Node.Name, ans.joules[j.JobId]
			if e.job == nil {
				e.job, e.conn = j, c
			}
		}
	}
	out := make([]*jobEntry, 0, len(byID))
	for _, e := range byID {
		if keep(e.job.State, e.job.Protocol, e.job.StartedAtUnixNano) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(x, y *jobEntry) int {
		if c := cmp.Compare(y.job.StartedAtUnixNano, x.job.StartedAtUnixNano); c != 0 {
			return c
		}
		return strings.Compare(x.job.JobId, y.job.JobId)
	})
	return out, nil
}

// jobJoules reads this node's energy for its jobs from its job logs, only
// as far back as the oldest job it still holds. A node without job logs or
// an energy monitor gives none; that is not an error.
func jobJoules(ctx context.Context, c *client.Conn, jobs []*pb.Job, route string) map[string]float64 {
	if len(jobs) == 0 {
		return nil
	}
	oldest := int64(0)
	for _, j := range jobs {
		if s := j.GetStartedAtUnixNano(); s > 0 && (oldest == 0 || s < oldest) {
			oldest = s
		}
	}
	if oldest == 0 {
		return nil // nothing has started, so nothing has energy yet
	}
	since := oldest - int64(time.Minute) // a log's start is the job's, give or take clock reads
	list, err := c.History.ListHistory(ctx, &pb.ListHistoryRequest{RouteId: route, SinceUnixNano: since})
	if err != nil {
		return nil
	}
	role := map[string]pb.EndpointRole{}
	for _, j := range jobs {
		role[j.JobId] = j.Role
	}
	out := make(map[string]float64, len(list.GetJobs()))
	for _, e := range list.GetJobs() {
		if r, ok := role[e.JobId]; ok && r == e.Role {
			out[e.JobId] = e.EnergyJoules
		}
	}
	return out
}

// errNoSelection is returned by commands that act on jobs when given neither
// ids nor a flag that picks jobs.
var errNoSelection = errorf("give job ids (whole, a unique part such as 203.23, or a glob such as 'gts-20270101*'), or pick jobs with --state, --since, --route or --node")

// pick returns the jobs the arguments and flags name, in argument order (all
// jobs passing the flags when there are no arguments). Arguments that match
// nothing, or a part of an id that matches several jobs, are returned as an
// error alongside the jobs that did match.
func (q *jobQuery) pick(ctx context.Context, a *app, args []string, warn io.Writer) ([]*jobEntry, error) {
	if len(args) == 0 && !q.narrowed() {
		return nil, errNoSelection
	}
	all, err := q.jobs(ctx, a, warn)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*jobEntry, len(all))
	ids := make([]string, len(all))
	for i, e := range all {
		ids[i], byID[e.job.JobId] = e.job.JobId, e
	}
	picked, perr := matchIDs(ids, args, true)
	if len(picked) == 0 && perr == nil {
		return nil, errorf("no job matches")
	}
	out := make([]*jobEntry, len(picked))
	for i, id := range picked {
		out[i] = byID[id]
	}
	return out, perr
}

// each runs fn on every picked job in order and carries on past failures,
// which it returns together.
func (q *jobQuery) each(ctx context.Context, a *app, args []string, warn io.Writer, fn func(*jobEntry) error) error {
	jobs, err := q.pick(ctx, a, args, warn)
	errs := []error{err}
	for _, e := range jobs {
		if err := fn(e); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", e.job.JobId, err))
		}
	}
	return errors.Join(errs...)
}

// matchIDs returns the ids (newest first) the patterns name, without
// repeats, in pattern order; all of them when there are no patterns. A
// pattern is an id, a glob (* ? [...]) matching whole ids, or a part of an
// id. With unique set, a part must name exactly one job, so a short typo
// cannot cancel many; a glob says "all of these" explicitly.
func matchIDs(ids, patterns []string, unique bool) ([]string, error) {
	if len(patterns) == 0 {
		return ids, nil
	}
	var (
		out  []string
		errs []error
		seen = map[string]bool{}
	)
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, p := range patterns {
		if slices.Contains(ids, p) {
			add(p)
			continue
		}
		glob := strings.ContainsAny(p, "*?[")
		if glob {
			if _, err := path.Match(p, ""); err != nil {
				errs = append(errs, errorf("%s: bad glob: %v", p, err))
				continue
			}
		}
		var m []string
		for _, id := range ids {
			ok := strings.Contains(id, p)
			if glob {
				ok, _ = path.Match(p, id)
			}
			if ok {
				m = append(m, id)
			}
		}
		switch {
		case len(m) == 0:
			if unique {
				errs = append(errs, errorf("%s: no job matches", p))
			}
		case len(m) > 1 && unique && !glob:
			errs = append(errs, errorf("%s matches %d jobs (%s, %s, ...); give more of the id, or '*%s*' for all of them", p, len(m), m[0], m[1], p))
		default:
			for _, id := range m {
				add(id)
			}
		}
	}
	return out, errors.Join(errs...)
}
