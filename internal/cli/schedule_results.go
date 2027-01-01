package cli

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/pb"
)

func scheduleResults(a *app) *cobra.Command {
	var baseline, tail time.Duration
	cmd := &cobra.Command{
		Use:   "results <run-dir>",
		Short: "Add each node's energy to a schedule run's rows (results.csv)",
		Long: `Reads a run's results.jsonl and, from the energy each node recorded, adds per
row and per node (source, relays, destination):

  total_j     energy over the job, from its actual start to its end plus --tail
  baseline_w  the node's average power over --baseline before the job started
  delta_j     total_j minus baseline_w over the same time: the energy above idle

Rows the schedule ran at the same time share their nodes' energy: each row's
figures for a node cover everything that node did during the row's window.
overlapping_rows lists the rows whose windows overlap a row's, so a validation
can split the energy (e.g. by bytes) where that matters.

Writes <run-dir>/results.csv (one row per schedule row, the schedule's own
columns kept) and <run-dir>/power/<node>.csv (every power sample over the run,
to recompute anything). Nodes without energy monitoring get empty energy
columns. Node clocks are assumed to be in sync (NTP).`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return writeScheduleResults(cmd.Context(), a, cmd.OutOrStdout(), args[0], baseline, tail)
		},
	}
	cmd.Flags().DurationVar(&baseline, "baseline", 10*time.Second, "how long before each job its baseline power is taken over")
	cmd.Flags().DurationVar(&tail, "tail", 2*time.Second, "how long after each job its energy still counts (power settling)")
	return cmd
}

// powerSeries is one node's samples: at[i] is when sample i was taken, watts[i]
// its average since sample i-1.
type powerSeries struct {
	at      []int64
	watts   []float64
	domains []string
	perDom  [][]float64
}

// energy is the joules in [from, to): each sample's watts over the part of
// its interval inside the window.
func (p *powerSeries) energy(from, to int64) float64 {
	if p == nil || len(p.at) < 2 || to <= from {
		return 0
	}
	i, _ := slices.BinarySearch(p.at, from)
	i = max(i, 1)
	total := 0.0
	for ; i < len(p.at) && p.at[i-1] < to; i++ {
		lo, hi := max(p.at[i-1], from), min(p.at[i], to)
		if hi > lo {
			total += p.watts[i] * float64(hi-lo) / 1e9
		}
	}
	return total
}

func (p *powerSeries) covers(from, to int64) bool {
	return p != nil && len(p.at) >= 2 && p.at[0] <= from && p.at[len(p.at)-1] >= to
}

func writeScheduleResults(ctx context.Context, a *app, out io.Writer, dir string, baseline, tail time.Duration) error {
	results, err := readScheduleResults(dir)
	if err != nil {
		return err
	}
	if len(results) == 0 {
		return errorf("%s has no recorded rows yet", dir)
	}
	raw := scheduleRawColumns(dir)

	// One window per node covering all its rows, read once.
	type window struct{ from, to int64 }
	windows := map[string]window{}
	for _, r := range results {
		if r.ActualStart.IsZero() || r.ActualEnd.IsZero() {
			continue
		}
		from := r.ActualStart.Add(-baseline - time.Second).UnixNano()
		to := r.ActualEnd.Add(tail + time.Second).UnixNano()
		for _, n := range append(append([]string{r.Source}, r.Relays...), r.Destination) {
			w, ok := windows[n]
			if !ok || from < w.from {
				w.from = from
			}
			if !ok || to > w.to {
				w.to = to
			}
			windows[n] = w
		}
	}
	series := map[string]*powerSeries{}
	missing := map[string]string{}
	if err := os.MkdirAll(filepath.Join(dir, "power"), 0o755); err != nil {
		return err
	}
	for _, node := range sortedKeys(windows) {
		w := windows[node]
		p, err := a.fetchPower(ctx, node, w.from, w.to)
		if err != nil {
			missing[node] = energyError(err)
			fmt.Fprintf(out, "%s: no energy (%s)\n", node, missing[node])
			continue
		}
		series[node] = p
		if err := writePowerCSV(filepath.Join(dir, "power", node+".csv"), p); err != nil {
			return err
		}
		fmt.Fprintf(out, "%s: %d power samples\n", node, len(p.at))
	}

	f, err := os.Create(filepath.Join(dir, "results.csv"))
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	head := []string{"row_key", "job_id", "forecast_id", "route", "source_node", "relay_nodes", "destination_node", "protocol",
		"allocated_bytes", "flow_count", "planned_start_utc", "planned_end_utc", "actual_start_utc", "actual_end_utc",
		"start_delay_s", "duration_s", "state", "bytes_done", "throughput_bps", "grover_job", "error"}
	for _, role := range []string{"source", "relay", "destination"} {
		head = append(head, role+"_total_j", role+"_baseline_w", role+"_delta_j")
	}
	head = append(head, "overlapping_rows", "energy_window_tail_s", "baseline_window_s")
	extra := raw.extraColumns(head)
	head = append(head, extra...)
	if err := w.Write(head); err != nil {
		return err
	}
	for _, r := range results {
		start, end := r.ActualStart.UnixNano(), r.ActualEnd.Add(tail).UnixNano()
		dur := r.ActualEnd.Sub(r.ActualStart)
		rec := []string{r.Key, r.JobID, r.ForecastID, r.Route, r.Source, strings.Join(r.Relays, ";"), r.Destination, r.Protocol,
			strconv.FormatUint(r.AllocatedBytes, 10), strconv.Itoa(r.FlowCount), stamp(r.PlannedStart), stamp(r.PlannedEnd),
			stamp(r.ActualStart), stamp(r.ActualEnd), fmt.Sprintf("%.3f", r.StartDelay), fmt.Sprintf("%.3f", dur.Seconds()),
			r.State, strconv.FormatUint(r.BytesDone, 10), fmt.Sprintf("%.0f", r.ThroughputBps), r.GroverJob, r.Error}
		nodeEnergy := func(nodes []string) []string {
			total, base, delta, ok := 0.0, 0.0, 0.0, len(nodes) > 0
			for _, n := range nodes {
				p := series[n]
				if r.ActualStart.IsZero() || !p.covers(start-baseline.Nanoseconds(), end) {
					ok = false
					break
				}
				t := p.energy(start, end)
				bw := p.energy(start-baseline.Nanoseconds(), start) / baseline.Seconds()
				total += t
				base += bw
				delta += t - bw*float64(end-start)/1e9
			}
			if !ok {
				return []string{"", "", ""}
			}
			return []string{fmt.Sprintf("%.3f", total), fmt.Sprintf("%.3f", base), fmt.Sprintf("%.3f", delta)}
		}
		rec = append(rec, nodeEnergy([]string{r.Source})...)
		rec = append(rec, nodeEnergy(r.Relays)...)
		rec = append(rec, nodeEnergy([]string{r.Destination})...)
		rec = append(rec, strings.Join(overlapping(results, r, tail), ";"), fmt.Sprintf("%.3f", tail.Seconds()), fmt.Sprintf("%.3f", baseline.Seconds()))
		rec = append(rec, raw.values(r.Key, extra)...)
		if err := w.Write(rec); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	fmt.Fprintf(out, "wrote %s (%d rows)\n", filepath.Join(dir, "results.csv"), len(results))
	return nil
}

// overlapping lists the other rows whose energy windows (start to end plus
// tail) overlap r's.
func overlapping(results []scheduleResult, r scheduleResult, tail time.Duration) []string {
	if r.ActualStart.IsZero() {
		return nil
	}
	var out []string
	for _, o := range results {
		if o.Key == r.Key || o.ActualStart.IsZero() {
			continue
		}
		if o.ActualStart.Before(r.ActualEnd.Add(tail)) && r.ActualStart.Before(o.ActualEnd.Add(tail)) {
			out = append(out, o.Key)
		}
	}
	return out
}

func stamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// fetchPower reads a node's recorded power for a window.
func (a *app) fetchPower(ctx context.Context, node string, from, to int64) (*powerSeries, error) {
	c, err := a.conn(ctx, node)
	if err != nil {
		return nil, err
	}
	stream, err := c.Nodes.GetPower(ctx, &pb.PowerRequest{SinceUnixNano: from, UntilUnixNano: to})
	if err != nil {
		return nil, err
	}
	p := &powerSeries{}
	for {
		batch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if status.Code(err) == codes.Unimplemented {
				return nil, fmt.Errorf("%s runs an older groverd without GetPower; redeploy", node)
			}
			return nil, err
		}
		for _, s := range batch.GetSamples() {
			if p.domains == nil {
				for _, d := range s.GetDomains() {
					p.domains = append(p.domains, d.GetName())
				}
				p.perDom = make([][]float64, len(p.domains))
			}
			p.at = append(p.at, s.GetTimestampUnixNano())
			p.watts = append(p.watts, s.GetTotalWatts())
			for i, d := range s.GetDomains() {
				if i < len(p.perDom) {
					p.perDom[i] = append(p.perDom[i], d.GetWatts())
				}
			}
		}
	}
	return p, nil
}

func writePowerCSV(path string, p *powerSeries) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	head := []string{"timestamp_utc", "total_w"}
	for _, d := range p.domains {
		head = append(head, d+"_w")
	}
	if err := w.Write(head); err != nil {
		return err
	}
	for i := range p.at {
		rec := []string{time.Unix(0, p.at[i]).UTC().Format(time.RFC3339Nano), fmt.Sprintf("%.3f", p.watts[i])}
		for d := range p.domains {
			rec = append(rec, fmt.Sprintf("%.3f", p.perDom[d][i]))
		}
		if err := w.Write(rec); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

// scheduleRaw keeps the schedule's own columns per row, so results.csv carries
// what the scheduler planned (carbon, throughput, ...) next to what happened.
type scheduleRaw struct {
	columns []string
	rows    map[string]map[string]string
}

func scheduleRawColumns(dir string) scheduleRaw {
	var man scheduleManifest
	if b, err := os.ReadFile(filepath.Join(dir, "manifest.json")); err == nil {
		_ = jsonUnmarshal(b, &man)
	}
	out := scheduleRaw{rows: map[string]map[string]string{}}
	f, err := os.Open(man.Schedule)
	if err != nil {
		return out
	}
	defer f.Close()
	rows, err := parseScheduleRows(f, man.Schedule)
	if err != nil {
		return out
	}
	seen := map[string]bool{}
	for _, r := range rows {
		out.rows[r.Key] = r.Raw
		for col := range r.Raw {
			if !seen[col] {
				seen[col] = true
				out.columns = append(out.columns, col)
			}
		}
	}
	slices.Sort(out.columns)
	return out
}

// extraColumns are the schedule's columns not already in head, prefixed so
// planned values are not confused with measured ones.
func (s scheduleRaw) extraColumns(head []string) []string {
	var out []string
	for _, c := range s.columns {
		if !slices.Contains(head, c) {
			out = append(out, "planned_"+c)
		}
	}
	return out
}

func (s scheduleRaw) values(key string, extra []string) []string {
	out := make([]string, len(extra))
	for i, c := range extra {
		out[i] = s.rows[key][strings.TrimPrefix(c, "planned_")]
	}
	return out
}
