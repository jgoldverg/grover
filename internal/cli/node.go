package cli

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/jgoldverg/grover/internal/pb"
)

// nodeCheckTimeout bounds one node's check: an ssh dial through a bastion
// takes a few seconds; a dead node must not hold up the others.
const nodeCheckTimeout = 8 * time.Second

func nodeCommand(a *app) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "node",
		Short: "Check and describe groverd nodes",
	}
	cmd.AddCommand(nodeStatus(a), nodeInfo(a))
	return cmd
}

// nodeCheck is one node's answer to GetStatus, or why it gave none.
type nodeCheck struct {
	name   string
	status *pb.NodeStatus
	rtt    time.Duration
	err    error
}

// checkNodes asks every node for its status at once.
func (a *app) checkNodes(ctx context.Context, names []string) []nodeCheck {
	out := make([]nodeCheck, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, nodeCheckTimeout)
			defer cancel()
			out[i] = nodeCheck{name: name}
			c, err := a.conn(ctx, name)
			if err != nil {
				out[i].err = err
				return
			}
			start := time.Now()
			out[i].status, out[i].err = c.Nodes.GetStatus(ctx, &pb.Empty{})
			out[i].rtt = time.Since(start)
		}()
	}
	wg.Wait()
	return out
}

// allNodes is every profile, or the default node when there are none.
func (a *app) allNodes() []string {
	if names := a.cfg.ProfileNames(); len(names) > 0 {
		return names
	}
	return []string{""}
}

func nodeStatus(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "status [node...]",
		Short: "Check which nodes are up (every profile if none is named)",
		RunE: func(cmd *cobra.Command, args []string) error {
			names := args
			if len(names) == 0 {
				names = a.allNodes()
			}
			checks := a.checkNodes(cmd.Context(), names)
			if a.jsonOut {
				type entry struct {
					Name     string `json:"name"`
					Up       bool   `json:"up"`
					RTTMs    int64  `json:"rtt_ms,omitempty"`
					Error    string `json:"error,omitempty"`
					Hostname string `json:"hostname,omitempty"`
					Build    string `json:"build,omitempty"`
					Started  int64  `json:"started_at_unix_nano,omitempty"`
					Jobs     uint32 `json:"running_jobs"`
					Sessions uint32 `json:"sessions"`
				}
				var out []entry
				for _, c := range checks {
					e := entry{Name: c.name, Up: c.err == nil}
					if c.err != nil {
						e.Error = c.err.Error()
					} else {
						e.RTTMs, e.Hostname, e.Build = c.rtt.Milliseconds(), c.status.GetHostname(), buildLabel(c.status.GetBuild())
						e.Started, e.Jobs, e.Sessions = c.status.GetStartedAtUnixNano(), c.status.GetRunningJobs(), c.status.GetSessions()
					}
					out = append(out, e)
				}
				return printJSON(cmd.OutOrStdout(), out)
			}
			w := cmd.OutOrStdout()
			t := table(w)
			fmt.Fprintln(t, "NAME\tSTATUS\tRTT\tHOST\tBUILD\tUPTIME\tJOBS\tSESSIONS")
			for _, c := range checks {
				name := c.name
				if name == "" {
					name = a.cfg.ServerURL
				}
				if c.err != nil {
					fmt.Fprintf(t, "%s\tdown\t-\t-\t-\t-\t-\t-\t%s\n", name, shortError(c.err))
					continue
				}
				st := c.status
				fmt.Fprintf(t, "%s\tup\t%s\t%s\t%s\t%s\t%d\t%d\n", name, rttLabel(c.rtt), dash(st.GetHostname()),
					buildLabel(st.GetBuild()), formatDuration(time.Since(time.Unix(0, st.GetStartedAtUnixNano())).Round(time.Second)),
					st.GetRunningJobs(), st.GetSessions())
			}
			t.Flush()
			warnMixedBuilds(w, checks)
			return nil
		},
	}
}

func rttLabel(d time.Duration) string {
	if d < time.Millisecond {
		return "<1ms"
	}
	return d.Round(time.Millisecond).String()
}

// buildLabel is the short commit, with "+modified" for uncommitted changes.
func buildLabel(b *pb.BuildInfo) string {
	rev := b.GetRevision()
	if rev == "" {
		return "unknown"
	}
	rev = rev[:min(len(rev), 7)]
	if b.GetModified() {
		rev += "+modified"
	}
	return rev
}

// warnMixedBuilds: every node is meant to run the same build, since wire
// formats change without compatibility shims.
func warnMixedBuilds(w io.Writer, checks []nodeCheck) {
	builds := map[string][]string{}
	for _, c := range checks {
		if c.err == nil {
			l := buildLabel(c.status.GetBuild())
			builds[l] = append(builds[l], c.name)
		}
	}
	if len(builds) < 2 {
		return
	}
	var parts []string
	for l, names := range builds {
		parts = append(parts, fmt.Sprintf("%s on %s", l, strings.Join(names, ", ")))
	}
	sort.Strings(parts)
	fmt.Fprintf(w, "\nwarning: nodes run different builds (%s); deploy one build everywhere\n", strings.Join(parts, "; "))
}

// shortError is the most telling line of a dial or RPC error, e.g. ssh's
// own reason instead of the wrapper around it.
func shortError(err error) string {
	lines := strings.Split(strings.TrimSpace(err.Error()), "\n")
	msg := lines[0]
	if _, after, ok := strings.Cut(msg, "unreachable: "); ok {
		msg = after // the node's name and address are already on the row
	}
	// ssh -W connected to the host, but nothing listens on the control port.
	if strings.Contains(err.Error(), "open failed: connect failed") {
		return "ssh works, but groverd is not running there (nothing listens on its control port)"
	}
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "ssh:") {
			msg = strings.TrimSpace(l)
		}
	}
	if len(msg) > 90 {
		msg = msg[:87] + "..."
	}
	return msg
}

func nodeInfo(a *app) *cobra.Command {
	return &cobra.Command{
		Use:   "info [node]",
		Short: "Describe a node: host, CPU, memory, disks, interfaces, buffers, and defaults",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := ""
			if len(args) == 1 {
				name = args[0]
			}
			c, err := a.conn(cmd.Context(), name)
			if err != nil {
				return err
			}
			d, err := c.Nodes.Describe(cmd.Context(), &pb.Empty{})
			if err != nil {
				return err
			}
			if a.jsonOut {
				return printProto(cmd.OutOrStdout(), d)
			}
			printDescription(cmd.OutOrStdout(), a.cfg.NameOf(c.Node.Addr), d)
			return nil
		},
	}
}

func printDescription(w io.Writer, name string, d *pb.NodeDescription) {
	st := d.GetStatus()
	t := table(w)
	row := func(label, format string, args ...any) {
		fmt.Fprintf(t, "%s\t"+format+"\n", append([]any{label}, args...)...)
	}
	b := st.GetBuild()
	row("node", "%s (%s)   build %s, %s %s/%s   up %s", name, dash(st.GetHostname()), buildLabel(b), b.GetGoVersion(),
		b.GetOs(), b.GetArch(), formatDuration(time.Since(time.Unix(0, st.GetStartedAtUnixNano())).Round(time.Second)))
	virt := d.GetVirtualization()
	if virt == "" {
		virt = "bare metal (or not detected)"
	}
	row("host", "%s, kernel %s, %s", dash(d.GetOs()), dash(d.GetKernel()), virt)
	row("cpu", "%s, %d cores / %d threads", dash(d.GetCpuModel()), d.GetCpuCores(), d.GetCpuThreads())
	row("memory", "%s total, %s available", formatBytes(d.GetMemoryTotalBytes()), formatBytes(d.GetMemoryAvailableBytes()))
	for i, f := range d.GetFolders() {
		label := ""
		if i == 0 {
			label = "folders"
		}
		disk := fmt.Sprintf("disk %s, %s free", formatBytes(f.GetDiskTotalBytes()), formatBytes(f.GetDiskFreeBytes()))
		if f.GetError() != "" {
			disk += " (" + f.GetError() + ")"
		}
		row(label, "%-9s %s   %s", f.GetRole(), dash(f.GetPath()), disk)
	}
	for i, ifc := range d.GetInterfaces() {
		label := ""
		if i == 0 {
			label = "interfaces"
		}
		speed := ""
		if ifc.GetSpeedMbps() > 0 {
			speed = fmt.Sprintf("  %d Mb/s", ifc.GetSpeedMbps())
		}
		row(label, "%-10s mtu %-6d %s%s", ifc.GetName(), ifc.GetMtu(), strings.Join(ifc.GetAddresses(), " "), speed)
	}
	dp := d.GetDataPlane()
	ports := "OS-chosen"
	if dp.GetPortMin() != 0 {
		ports = fmt.Sprintf("%d-%d", dp.GetPortMin(), dp.GetPortMax())
	}
	stunServers := "off"
	if len(dp.GetStunServers()) > 0 {
		stunServers = strings.Join(dp.GetStunServers(), ", ")
	}
	row("data plane", "ports %s, bind %s, advertise %s", ports, dash(dp.GetBindHost()), dash(dp.GetAdvertiseHost()))
	row("", "stun %s", stunServers)
	bufs := d.GetBuffers()
	row("buffers", "udp read  wants %s, kernel grants %s", formatBytes(bufs.GetUdpReadWantedBytes()), formatBytes(bufs.GetUdpReadGrantedBytes()))
	row("", "udp write wants %s, kernel grants %s", formatBytes(bufs.GetUdpWriteWantedBytes()), formatBytes(bufs.GetUdpWriteGrantedBytes()))
	keys := make([]string, 0, len(bufs.GetKernel()))
	for k := range bufs.GetKernel() {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		row("", "%s = %s", k, bufs.GetKernel()[k])
	}
	e := d.GetEnergy()
	if e.GetMonitoring() {
		row("energy", "RAPL monitoring on: %s", strings.Join(e.GetDomains(), ", "))
	} else {
		row("energy", "RAPL monitoring off")
	}
	tu := d.GetTuningDefaults()
	mtu := "auto"
	if tu.GetUdpMtu() != 0 {
		mtu = fmt.Sprint(tu.GetUdpMtu())
	}
	row("defaults", "concurrency %d, parallelism %d, udp mtu %s, flow %s, window %d", tu.GetConcurrency(), tu.GetParallelism(),
		mtu, tu.GetUdpFlowControl(), tu.GetUdpWindowPackets())
	t.Flush()
}
