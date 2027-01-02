package cli

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/nodeinfo"
	"github.com/jgoldverg/grover/internal/orchestrate"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/routes"
	"github.com/jgoldverg/grover/internal/transfer"
	"github.com/jgoldverg/grover/internal/tuning"
)

func scheduleCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "schedule",
		Aliases: []string{"s"},
		Short:   "Run GreenTransferScheduler CSV schedules, or queue future transfers",
	}
	cmd.AddCommand(scheduleRun(a), scheduleResults(a), scheduleAdd(a), scheduleList(a), scheduleRunPending(a))
	return cmd
}

// ---------------------------------------------------------------- CSV schedules

type scheduleRunOpts struct {
	runDir, protocol, destDir string
	dryRun, stopOnError       bool
	tune                      tuningFlags
}

func scheduleRun(a *app) *cobra.Command {
	o := &scheduleRunOpts{}
	cmd := &cobra.Command{
		Use:   "run <schedule.csv>",
		Short: "Run a GreenTransferScheduler schedule in real time",
		Long: `Starts every row of a GreenTransferScheduler schedule CSV at its start_time_utc,
whatever else is running: rows the schedule puts at the same time run at the
same time. Each row is a synthetic transfer of allocated_bytes with flow_count
streams, from source_node to destination_node over the Grover route named by
the row's route (e.g. tacc_buff, slc_uc_buff). A row that starts late (the run
began late, or preparing its session took time) has its delay recorded.

Everything about the run is kept in --run-dir: manifest.json (the schedule,
its checksum, settings) and results.jsonl (one line per finished row: planned
and actual times, the Grover job, bytes, state). Running the same command again
resumes: rows already recorded are skipped, and a row whose job is still
running is picked up. "grover schedule results <run-dir>" then adds each node's
energy per row.

Required columns: job_id, route, source_node, destination_node,
allocated_bytes, start_time_utc. Optional: forecast_id, flow_count,
expected_end_time_utc; any other column is kept.`,
		Example: `  grover schedule run plan.csv --run-dir runs/agmilp-1
  grover schedule run plan.csv --run-dir runs/agmilp-1 --dry-run`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error { return runSchedule(cmd, a, o, args[0]) },
	}
	f := cmd.Flags()
	f.StringVar(&o.runDir, "run-dir", "", "directory for this run's manifest and results (required; reuse it to resume)")
	f.StringVar(&o.protocol, "protocol", "tcp", "data protocol: tcp|udp")
	f.StringVar(&o.destDir, "destination-dir", transfer.Discard, "where the destination writes (an absolute dir, or discard:// to store nothing)")
	f.BoolVar(&o.dryRun, "dry-run", false, "check routes and nodes and print the plan, without starting jobs")
	f.BoolVar(&o.stopOnError, "stop-on-error", false, "stop at the first failed row (default: record it and go on)")
	o.tune.register(f)
	return cmd
}

type scheduleRow struct {
	Key            string // unique per row: job_id, forecast_id, and an index when both repeat
	JobID          string
	ForecastID     string
	RouteKey       string
	Source         string
	Destination    string
	AllocatedBytes uint64
	FlowCount      int
	Start          time.Time
	ExpectedEnd    time.Time
	Raw            map[string]string
}

// scheduleManifest identifies a run: which schedule and how it is run.
type scheduleManifest struct {
	RunID       string    `json:"run_id"`
	Schedule    string    `json:"schedule"`
	SHA256      string    `json:"sha256"`
	Rows        int       `json:"rows"`
	Protocol    string    `json:"protocol"`
	Destination string    `json:"destination_dir"`
	Tuning      string    `json:"tuning"`
	CLIBuild    string    `json:"cli_build"`
	CreatedAt   time.Time `json:"created_at"`
}

// scheduleResult is one finished row, as written to results.jsonl.
type scheduleResult struct {
	Key            string    `json:"row_key"`
	JobID          string    `json:"job_id"`
	ForecastID     string    `json:"forecast_id,omitempty"`
	Route          string    `json:"route"`
	Source         string    `json:"source"`
	Relays         []string  `json:"relays,omitempty"`
	Destination    string    `json:"destination"`
	Protocol       string    `json:"protocol"`
	AllocatedBytes uint64    `json:"allocated_bytes"`
	FlowCount      int       `json:"flow_count"`
	PlannedStart   time.Time `json:"planned_start"`
	PlannedEnd     time.Time `json:"planned_end,omitzero"`
	GroverJob      string    `json:"grover_job"`
	SessionID      string    `json:"session_id"`
	ActualStart    time.Time `json:"actual_start,omitzero"`
	ActualEnd      time.Time `json:"actual_end,omitzero"`
	StartDelay     float64   `json:"start_delay_s"`
	State          string    `json:"state"`
	BytesDone      uint64    `json:"bytes_done"`
	ThroughputBps  float64   `json:"throughput_bps"`
	Error          string    `json:"error,omitempty"`
}

func runSchedule(cmd *cobra.Command, a *app, o *scheduleRunOpts, csvPath string) error {
	ctx, out := cmd.Context(), cmd.OutOrStdout()
	if o.runDir == "" {
		return errorf("--run-dir is required (it holds the run's results and lets it resume)")
	}
	protocol, err := routes.ParseProtocol(o.protocol)
	if err != nil {
		return err
	}
	base, err := o.tune.tuning()
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(csvPath)
	if err != nil {
		return err
	}
	rows, err := parseScheduleRows(strings.NewReader(string(raw)), csvPath)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errorf("%s has no rows to run", csvPath)
	}
	sum := sha256.Sum256(raw)

	// Check every route and node before anything runs.
	plans, err := a.planSchedule(ctx, rows, protocol)
	if err != nil {
		return err
	}
	first, last := rows[0].Start, rows[len(rows)-1].Start
	fmt.Fprintf(out, "%d rows over %d routes, %s to %s (%s)\n", len(rows), len(plans),
		first.UTC().Format(time.RFC3339), last.UTC().Format(time.RFC3339), last.Sub(first).Round(time.Second))
	if wait := time.Until(first); wait > 0 {
		fmt.Fprintf(out, "first row starts in %s\n", wait.Round(time.Second))
	} else {
		fmt.Fprintf(out, "first row was due %s ago; rows run late are recorded with their delay\n", (-wait).Round(time.Second))
	}
	if o.dryRun {
		for _, key := range sortedKeys(plans) {
			p := plans[key]
			fmt.Fprintf(out, "  %-24s %s -> %s%s  (%d rows)\n", key, a.cfg.NameOf(p.spec.Source), a.cfg.NameOf(p.spec.Destination),
				viaNames(a, p.spec.Via), p.rows)
		}
		return nil
	}

	man, done, err := openScheduleRun(o.runDir, scheduleManifest{
		Schedule: csvPath, SHA256: hex.EncodeToString(sum[:]), Rows: len(rows), Protocol: protoName(protocol),
		Destination: o.destDir, Tuning: tuningLabel(base), CLIBuild: buildLabel(nodeinfo.Build()), CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	if len(done) > 0 {
		fmt.Fprintf(out, "resuming run %s: %d of %d rows already recorded\n", man.RunID, len(done), len(rows))
	}
	results, err := os.OpenFile(filepath.Join(o.runDir, "results.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer results.Close()

	// Each row starts at its own time, in its own goroutine: overlap is the
	// schedule's decision. Results are recorded as rows finish.
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		failed  int
		stopped bool
	)
	launch, stop := context.WithCancel(ctx)
	defer stop()
	record := func(row scheduleRow, res scheduleResult) {
		mu.Lock()
		defer mu.Unlock()
		line, _ := json.Marshal(res)
		if _, err := results.Write(append(line, '\n')); err != nil {
			fmt.Fprintf(out, "  row %s: could not record: %v\n", row.Key, err)
		}
		status := fmt.Sprintf("%s in %s (%s)", res.State, res.ActualEnd.Sub(res.ActualStart).Round(time.Millisecond), formatRate(res.ThroughputBps))
		if res.StartDelay > 1 {
			status += fmt.Sprintf(", started %.1fs late", res.StartDelay)
		}
		fmt.Fprintf(out, "%s  row %s  %s  %s  %s\n", time.Now().Format("15:04:05"), row.Key, row.RouteKey, formatBytes(row.AllocatedBytes), status)
		if res.State != stateName(pb.RuntimeState_RUNTIME_STATE_DONE) {
			failed++
			fmt.Fprintf(out, "  row %s failed: %s\n", row.Key, res.Error)
			if o.stopOnError && !stopped {
				stopped = true
				stop() // no further rows start; running ones finish
			}
		}
	}
	for _, row := range rows {
		if done[row.Key] {
			continue
		}
		if err := sleepUntil(launch, row.Start); err != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			record(row, a.runScheduleRow(ctx, plans[row.RouteKey], man.RunID, row, o.destDir, base))
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if stopped {
		return errorf("stopped after a failed row (--stop-on-error); see %s", filepath.Join(o.runDir, "results.jsonl"))
	}
	if failed > 0 {
		return errorf("%d rows failed; see %s", failed, filepath.Join(o.runDir, "results.jsonl"))
	}
	fmt.Fprintf(out, "all rows recorded in %s; next: grover schedule results %s\n", filepath.Join(o.runDir, "results.jsonl"), o.runDir)
	return nil
}

// routePlan is how one schedule route is run: its Grover route and the spec
// for the direction the schedule sends.
type routePlan struct {
	route *pb.Route
	spec  orchestrate.Spec
	src   string // source control address
	rows  int
	// start serializes taking a session and starting a job on it, so rows
	// starting together on this route do not both take one idle session; the
	// second then finds it busy and Acquire opens another.
	start sync.Mutex
}

func (a *app) planSchedule(ctx context.Context, rows []scheduleRow, protocol pb.DataProtocol) (map[string]*routePlan, error) {
	plans := map[string]*routePlan{}
	var problems []string
	for _, row := range rows {
		if p := plans[row.RouteKey]; p != nil {
			if p.spec.Source != mustAddr(a, row.Source) || p.spec.Destination != mustAddr(a, row.Destination) {
				problems = append(problems, fmt.Sprintf("route %s: rows disagree on source/destination", row.RouteKey))
			}
			p.rows++
			continue
		}
		r, err := a.route(ctx, row.RouteKey)
		if err != nil {
			problems = append(problems, fmt.Sprintf("route %s: %v", row.RouteKey, err))
			plans[row.RouteKey] = &routePlan{rows: 1}
			continue
		}
		src, err := a.pool.Addr(row.Source)
		if err != nil {
			problems = append(problems, fmt.Sprintf("source %s: %v", row.Source, err))
			continue
		}
		dst, err := a.pool.Addr(row.Destination)
		if err != nil {
			problems = append(problems, fmt.Sprintf("destination %s: %v", row.Destination, err))
			continue
		}
		spec, err := orchestrate.RouteSpec(r, src, dst, protocol)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		plans[row.RouteKey] = &routePlan{route: r, spec: spec, src: src, rows: 1}
	}
	var nodes []string
	for _, p := range plans {
		if p.route != nil {
			nodes = append(nodes, routeNodes(p.route)...)
		}
	}
	slices.Sort(nodes)
	for _, c := range a.checkNodes(ctx, slices.Compact(nodes)) {
		if c.err != nil {
			problems = append(problems, fmt.Sprintf("%s is down: %s", a.cfg.NameOf(c.name), shortError(c.err)))
		}
	}
	if len(problems) > 0 {
		slices.Sort(problems)
		return nil, errorf("schedule cannot run:\n  %s", strings.Join(slices.Compact(problems), "\n  "))
	}
	return plans, nil
}

func mustAddr(a *app, node string) string {
	addr, _ := a.pool.Addr(node)
	return addr
}

// runScheduleRow runs one row and reports how it went. Its Grover job id is
// fixed by the run and row, so a resumed run finds a job that was still
// running when the CLI stopped instead of starting it again.
func (a *app) runScheduleRow(ctx context.Context, p *routePlan, runID string, row scheduleRow, destDir string, base tuning.Tuning) scheduleResult {
	res := scheduleResult{
		Key: row.Key, JobID: row.JobID, ForecastID: row.ForecastID, Route: row.RouteKey,
		Source: row.Source, Destination: row.Destination, Protocol: protoName(p.spec.Protocol),
		AllocatedBytes: row.AllocatedBytes, FlowCount: row.FlowCount,
		PlannedStart: row.Start.UTC(), PlannedEnd: row.ExpectedEnd.UTC(),
		GroverJob: transfer.SafeName("gts-" + runID + "-" + row.Key),
	}
	for _, v := range p.spec.Via {
		res.Relays = append(res.Relays, a.cfg.NameOf(v))
	}
	fail := func(err error) scheduleResult {
		res.State, res.Error = stateName(pb.RuntimeState_RUNTIME_STATE_FAILED), err.Error()
		if res.ActualStart.IsZero() {
			res.ActualStart, res.ActualEnd = time.Now().UTC(), time.Now().UTC()
		}
		res.StartDelay = res.ActualStart.Sub(row.Start).Seconds()
		return res
	}
	src, err := a.conn(ctx, p.src)
	if err != nil {
		return fail(err)
	}
	t := base
	if row.FlowCount > 0 {
		t.Parallelism = uint32(row.FlowCount)
	}
	job, err := src.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: res.GroverJob})
	if err != nil { // not started yet (the usual case): start it
		p.start.Lock()
		sess, err := orchestrate.Acquire(ctx, a.pool, p.spec)
		if err != nil {
			p.start.Unlock()
			return fail(err)
		}
		res.SessionID = sess.SessionId
		rel := path.Join("schedule", transfer.SafeName(row.RouteKey), transfer.SafeName(row.Key)+".bin")
		job, err = src.Transfers.StartJob(ctx, &pb.StartJobRequest{
			JobId: res.GroverJob, SessionId: sess.SessionId, Destination: destDir,
			Sources: []string{transfer.SyntheticSource(row.AllocatedBytes, rel)}, Tuning: t.PB(),
		})
		p.start.Unlock()
		if err != nil {
			return fail(err)
		}
	}
	res.SessionID = job.GetSessionId()
	final, err := orchestrate.Watch(ctx, src, job.JobId, time.Second, pb.FileView_FILE_VIEW_NONE, nil)
	if err != nil {
		return fail(err)
	}
	res.State, res.Error = stateName(final.State), final.Error
	res.BytesDone, res.ThroughputBps = final.BytesDone, final.AverageBps
	res.ActualStart = time.Unix(0, final.StartedAtUnixNano).UTC()
	res.ActualEnd = time.Unix(0, final.FinishedAtUnixNano).UTC()
	res.StartDelay = res.ActualStart.Sub(row.Start).Seconds()
	if destDir != transfer.Discard { // synthetic data is only there to be received
		if dst, err := a.conn(ctx, p.spec.Destination); err == nil {
			rel := path.Join("schedule", transfer.SafeName(row.RouteKey), transfer.SafeName(row.Key)+".bin")
			_, _ = dst.Transfers.DeletePath(ctx, &pb.DeletePathRequest{Path: path.Join(destDir, rel)})
		}
	}
	return res
}

// openScheduleRun creates the run directory and manifest, or opens an
// existing run of the same schedule and returns the rows it has recorded.
func openScheduleRun(dir string, want scheduleManifest) (scheduleManifest, map[string]bool, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return want, nil, err
	}
	path := filepath.Join(dir, "manifest.json")
	var man scheduleManifest
	if b, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(b, &man); err != nil {
			return want, nil, fmt.Errorf("%s: %w", path, err)
		}
		if man.SHA256 != want.SHA256 {
			return want, nil, errorf("%s belongs to another schedule (%s); use a new --run-dir", dir, man.Schedule)
		}
		if man.Protocol != want.Protocol || man.Destination != want.Destination {
			return want, nil, errorf("%s ran with protocol %s and destination %s; resume with the same settings", dir, man.Protocol, man.Destination)
		}
	} else {
		man = want
		man.RunID = time.Now().UTC().Format("20060102T150405")
		b, _ := json.MarshalIndent(man, "", "  ")
		if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
			return want, nil, err
		}
	}
	done := map[string]bool{}
	results, err := readScheduleResults(dir)
	if err != nil {
		return man, nil, err
	}
	for _, r := range results {
		done[r.Key] = true
	}
	return man, done, nil
}

func readScheduleResults(dir string) ([]scheduleResult, error) {
	f, err := os.Open(filepath.Join(dir, "results.jsonl"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []scheduleResult
	dec := json.NewDecoder(f)
	for {
		var r scheduleResult
		if err := dec.Decode(&r); err == io.EOF {
			return out, nil
		} else if err != nil {
			return out, fmt.Errorf("%s: %w (a line cut short by a crash? remove it and resume)", filepath.Join(dir, "results.jsonl"), err)
		}
		out = append(out, r)
	}
}

func viaNames(a *app, via []string) string {
	if len(via) == 0 {
		return ""
	}
	names := make([]string, len(via))
	for i, v := range via {
		names[i] = a.cfg.NameOf(v)
	}
	return " via " + strings.Join(names, ", ")
}

func tuningLabel(t tuning.Tuning) string {
	b, _ := json.Marshal(t)
	return string(b)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func parseScheduleRows(r io.Reader, label string) ([]scheduleRow, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	records, err := cr.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", label, err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("%s has no header", label)
	}
	header := map[string]int{}
	for i, name := range records[0] {
		header[strings.ToLower(strings.TrimSpace(name))] = i
	}
	for _, col := range []string{"job_id", "route", "source_node", "destination_node", "allocated_bytes", "start_time_utc"} {
		if _, ok := header[col]; !ok {
			return nil, fmt.Errorf("%s is missing required column %q", label, col)
		}
	}
	var rows []scheduleRow
	seen := map[string]int{}
	for n, rec := range records[1:] {
		raw := map[string]string{}
		blank := true
		for name, i := range header {
			if i < len(rec) {
				raw[name] = strings.TrimSpace(rec[i])
				blank = blank && raw[name] == ""
			}
		}
		if blank {
			continue
		}
		line := n + 2
		bytes, err := parseNonNegative(raw["allocated_bytes"], "allocated_bytes", false)
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", label, line, err)
		}
		if bytes == 0 {
			continue // nothing to move in this row
		}
		flows, err := parseNonNegative(raw["flow_count"], "flow_count", true)
		if err != nil {
			return nil, fmt.Errorf("%s line %d: %w", label, line, err)
		}
		start, err := time.Parse(time.RFC3339Nano, raw["start_time_utc"])
		if err != nil {
			return nil, fmt.Errorf("%s line %d: start_time_utc %q: %w", label, line, raw["start_time_utc"], err)
		}
		var end time.Time
		if s := raw["expected_end_time_utc"]; s != "" {
			if end, err = time.Parse(time.RFC3339Nano, s); err != nil {
				return nil, fmt.Errorf("%s line %d: expected_end_time_utc %q: %w", label, line, s, err)
			}
		}
		if raw["route"] == "" || raw["source_node"] == "" || raw["destination_node"] == "" {
			return nil, fmt.Errorf("%s line %d: route, source_node and destination_node are required", label, line)
		}
		key := raw["job_id"]
		if raw["forecast_id"] != "" {
			key += "." + raw["forecast_id"]
		}
		if seen[key]++; seen[key] > 1 {
			key = fmt.Sprintf("%s.%d", key, seen[key])
		}
		rows = append(rows, scheduleRow{
			Key: key, JobID: raw["job_id"], ForecastID: raw["forecast_id"], RouteKey: raw["route"],
			Source: raw["source_node"], Destination: raw["destination_node"], AllocatedBytes: uint64(bytes),
			FlowCount: int(flows), Start: start, ExpectedEnd: end, Raw: raw,
		})
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Start.Before(rows[j].Start) })
	return rows, nil
}

// parseNonNegative parses a number that may be written as a float ("1.2e9").
// integer=true additionally rejects fractions.
func parseNonNegative(s, name string, integer bool) (float64, error) {
	if s == "" {
		if integer {
			return 0, nil
		}
		return 0, fmt.Errorf("%s is empty", name)
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("invalid %s %q", name, s)
	}
	if integer && v != float64(int64(v)) {
		return 0, fmt.Errorf("%s must be an integer, got %q", name, s)
	}
	return v, nil
}

func sleepUntil(ctx context.Context, t time.Time) error {
	d := time.Until(t)
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
