package cli

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/pb"
)

func energyCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "energy",
		Aliases: []string{"e"},
		Short:   "Watch nodes' power draw (RAPL)",
	}
	cmd.AddCommand(energyWatch(a))
	return cmd
}

// energyFeed is one node's stream: its recent samples, or why it has none.
type energyFeed struct {
	name    string
	samples []*pb.EnergySample // oldest first, at most window long
	err     string
	done    bool
}

func energyWatch(a *app) *cobra.Command {
	var interval, window time.Duration
	var samples int
	cmd := &cobra.Command{
		Use:   "watch [node...]",
		Short: "Live chart of each node's power, refreshed every interval (every profile if none is named)",
		Long: `Streams each node's power from its RAPL counters and draws a live chart per
node: total watts over the window, with now/avg/min/peak and the watts of each
RAPL domain (packages, dram). Nodes without RAPL say so. Ctrl-C stops.

Without a terminal (piped), or with -f, it prints one line per sample per
node instead, to log or plot elsewhere: -f json is one JSON object per line.`,
		Example: `  grover energy watch                     # every profile
  grover energy watch tacc uc slc
  grover energy watch tacc -f json > tacc-power.jsonl
  grover energy watch tacc -f '{{.node}} {{.totalWatts}}'`,
		RunE: func(cmd *cobra.Command, args []string) error {
			names := args
			if len(names) == 0 {
				names = a.allNodes()
			}
			ctx, cancel := context.WithCancel(cmd.Context())
			defer cancel()
			keep := max(int(window/max(interval, 200*time.Millisecond)), 2)
			feeds := make([]*energyFeed, len(names))
			var mu sync.Mutex
			lines := make(chan string, 64) // streamed output without a terminal
			term := !a.machine() && isTerminal(cmd.OutOrStdout())
			var wg sync.WaitGroup
			for i, name := range names {
				feeds[i] = &energyFeed{name: a.cfg.NameOf(name)}
				if name == "" {
					feeds[i].name = a.cfg.ServerURL
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					err := a.streamEnergy(ctx, name, interval, samples, func(s *pb.EnergySample) {
						mu.Lock()
						f := feeds[i]
						f.samples = append(f.samples, s)
						if len(f.samples) > keep {
							f.samples = f.samples[len(f.samples)-keep:]
						}
						mu.Unlock()
						if !term {
							l, err := a.sampleLine(feeds[i].name, s)
							if err != nil {
								l = err.Error()
							}
							lines <- l
						}
					})
					mu.Lock()
					feeds[i].done = true
					if err != nil && ctx.Err() == nil {
						feeds[i].err = energyError(err)
						if !term {
							lines <- fmt.Sprintf("%s: %s", feeds[i].name, feeds[i].err)
						}
					}
					mu.Unlock()
				}()
			}
			all := make(chan struct{})
			go func() { wg.Wait(); close(all) }()

			w := cmd.OutOrStdout()
			if !term {
				for {
					select {
					case l := <-lines:
						fmt.Fprintln(w, l)
					case <-all:
						for {
							select {
							case l := <-lines:
								fmt.Fprintln(w, l)
							default:
								return nil
							}
						}
					}
				}
			}
			fmt.Fprint(w, "\x1b[?25l") // hide the cursor while redrawing
			defer fmt.Fprint(w, "\x1b[?25h\n")
			tick := time.NewTicker(max(interval, 200*time.Millisecond) / 2)
			defer tick.Stop()
			for {
				mu.Lock()
				frame := renderEnergy(feeds, terminalWidth(w), interval)
				mu.Unlock()
				fmt.Fprint(w, "\x1b[H\x1b[J"+frame)
				select {
				case <-ctx.Done():
					return nil
				case <-all:
					mu.Lock()
					fmt.Fprint(w, "\x1b[H\x1b[J"+renderEnergy(feeds, terminalWidth(w), interval))
					mu.Unlock()
					return nil
				case <-tick.C:
				}
			}
		},
	}
	cmd.Flags().DurationVar(&interval, "interval", time.Second, "time between samples (at least 200ms)")
	cmd.Flags().DurationVar(&window, "window", 2*time.Minute, "how much history the chart shows")
	cmd.Flags().IntVar(&samples, "samples", 0, "stop after this many samples per node (0 = until Ctrl-C)")
	return cmd
}

// streamEnergy calls fn with each sample from one node until ctx ends, the
// stream fails, or n samples arrived (n > 0).
func (a *app) streamEnergy(ctx context.Context, node string, interval time.Duration, n int, fn func(*pb.EnergySample)) error {
	dialCtx, cancel := context.WithTimeout(ctx, nodeCheckTimeout)
	c, err := a.conn(dialCtx, node)
	cancel()
	if err != nil {
		return err
	}
	stream, err := c.Nodes.WatchEnergy(ctx, &pb.WatchEnergyRequest{IntervalMs: uint32(interval.Milliseconds())})
	if err != nil {
		return err
	}
	for got := 0; n == 0 || got < n; got++ {
		s, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		fn(s)
	}
	return nil
}

// energyError is the node's own reason when it gave one (e.g. no RAPL).
func energyError(err error) string {
	if st, ok := status.FromError(err); ok && st.Message() != "" {
		return shortError(fmt.Errorf("%s", st.Message()))
	}
	return shortError(err)
}

// sampleLine is one sample as text or JSON, for logs and pipes.
// energyRecord is one sample of one node, for -f.
type energyRecord struct {
	Node        string             `json:"node"`
	Time        string             `json:"time"`
	TotalWatts  float64            `json:"totalWatts"`
	Domains     map[string]float64 `json:"domains"`
	RunningJobs uint32             `json:"runningJobs"`
}

func (a *app) sampleLine(node string, s *pb.EnergySample) (string, error) {
	if !a.machine() {
		return fmt.Sprintf("%s %s %.1f W  %s  jobs %d", time.Unix(0, s.GetTimestampUnixNano()).Format("15:04:05"), node,
			s.GetTotalWatts(), domainWatts(s), s.GetRunningJobs()), nil
	}
	rec := energyRecord{Node: node, Time: time.Unix(0, s.GetTimestampUnixNano()).UTC().Format(time.RFC3339Nano),
		TotalWatts: round2(s.GetTotalWatts()), Domains: map[string]float64{}, RunningJobs: s.GetRunningJobs()}
	for _, d := range s.GetDomains() {
		rec.Domains[d.GetName()] = round2(d.GetWatts())
	}
	return a.line(rec)
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

func domainWatts(s *pb.EnergySample) string {
	parts := make([]string, 0, len(s.GetDomains()))
	for _, d := range s.GetDomains() {
		parts = append(parts, fmt.Sprintf("%s %.1f", d.GetName(), d.GetWatts()))
	}
	return strings.Join(parts, "  ")
}

// chartRows is the height of each node's chart; every row holds 8 levels.
const chartRows = 4

// renderEnergy draws every node: a header line with now/avg/min/peak and
// the domains, and a chart of total watts over the window, scaled between
// the window's min and max (the axis labels say which).
func renderEnergy(feeds []*energyFeed, width int, interval time.Duration) string {
	var b strings.Builder
	fmt.Fprintf(&b, "grover energy watch — every %s, Ctrl-C to stop\n\n", interval)
	const label = 8 // "  160 W ┤"
	cols := max(width-label-2, 10)
	for _, f := range feeds {
		switch {
		case f.err != "":
			fmt.Fprintf(&b, "%s  %s\n\n", f.name, f.err)
			continue
		case len(f.samples) == 0:
			fmt.Fprintf(&b, "%s  waiting for the first sample…\n\n", f.name)
			continue
		}
		vals := make([]float64, len(f.samples))
		lo, hi, sum := math.Inf(1), math.Inf(-1), 0.0
		for i, s := range f.samples {
			vals[i] = s.GetTotalWatts()
			lo, hi, sum = math.Min(lo, vals[i]), math.Max(hi, vals[i]), sum+vals[i]
		}
		last := f.samples[len(f.samples)-1]
		fmt.Fprintf(&b, "%s  %.1f W now   avg %.1f  min %.1f  peak %.1f   %s   jobs %d\n", f.name, last.GetTotalWatts(),
			sum/float64(len(vals)), lo, hi, domainWatts(last), last.GetRunningJobs())
		for r, row := range chartLines(vals[max(0, len(vals)-cols):], lo, hi) {
			format := "%6.0f W"
			if hi-lo < 10 { // a narrow range: whole watts would label both ends the same
				format = "%6.1f W"
			}
			axis := "        "
			switch r {
			case 0:
				axis = fmt.Sprintf(format, hi)
			case chartRows - 1:
				axis = fmt.Sprintf(format, lo)
			}
			fmt.Fprintf(&b, "%s ┤%s\n", axis, row)
		}
		b.WriteString("\n")
	}
	return b.String()
}

// chartLines draws vals as chartRows lines of block characters, scaled so lo
// is the bottom and hi the top. Each column is one sample.
func chartLines(vals []float64, lo, hi float64) []string {
	const blocks = " ▁▂▃▄▅▆▇█"
	levels := []rune(blocks)
	span := hi - lo
	rows := make([][]rune, chartRows)
	for r := range rows {
		rows[r] = make([]rune, len(vals))
	}
	for c, v := range vals {
		level := chartRows * 8 // a flat line fills the chart
		if span > 0 {
			level = int(math.Round((v - lo) / span * float64(chartRows*8)))
		}
		level = max(level, 1) // the minimum still shows as a sliver
		for r := range chartRows {
			fill := min(max(level-(chartRows-1-r)*8, 0), 8)
			rows[r][c] = levels[fill]
		}
	}
	out := make([]string, chartRows)
	for r := range rows {
		out[r] = string(rows[r])
	}
	return out
}

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}
