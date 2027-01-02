package cli

import (
	"context"
	"errors"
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
		Use:     "node",
		Aliases: []string{"n"},
		Short:   "Check and describe groverd nodes",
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
			type entry struct {
				Name     string `json:"name"`
				Up       bool   `json:"up"`
				RTTMs    int64  `json:"rttMs"`
				Error    string `json:"error"`
				Hostname string `json:"hostname"`
				Build    string `json:"build"`
				Started  int64  `json:"startedAtUnixNano"`
				Jobs     uint32 `json:"runningJobs"`
				Sessions uint32 `json:"sessions"`
			}
			var entries []entry
			for _, c := range checks {
				e := entry{Name: c.name, Up: c.err == nil}
				if c.err != nil {
					e.Error = shortError(c.err)
				} else {
					e.RTTMs, e.Hostname, e.Build = c.rtt.Milliseconds(), c.status.GetHostname(), buildLabel(c.status.GetBuild())
					e.Started, e.Jobs, e.Sessions = c.status.GetStartedAtUnixNano(), c.status.GetRunningJobs(), c.status.GetSessions()
				}
				entries = append(entries, e)
			}
			if a.machine() {
				return a.emit(cmd.OutOrStdout(), entries, nil)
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
		Use:   "info [node...]",
		Short: "Describe nodes: host, CPU, memory, disks, interfaces, buffers, and defaults",
		RunE: func(cmd *cobra.Command, args []string) error {
			names := args
			if len(names) == 0 {
				names = []string{""}
			}
			type described struct {
				name string
				d    *pb.NodeDescription
			}
			var all []described
			var errs []error
			for _, name := range names {
				c, err := a.conn(cmd.Context(), name)
				if err == nil {
					var d *pb.NodeDescription
					if d, err = c.Nodes.Describe(cmd.Context(), &pb.Empty{}); err == nil {
						all = append(all, described{a.cfg.NameOf(c.Node.Addr), d})
					}
				}
				if err != nil {
					errs = append(errs, fmt.Errorf("%s: %s", name, shortError(err)))
				}
			}
			list := make([]*pb.NodeDescription, len(all))
			for i, x := range all {
				list[i] = x.d
			}
			w := cmd.OutOrStdout()
			if err := a.emit(w, list, func() error {
				for i, x := range all {
					if i > 0 {
						fmt.Fprintln(w, "\n"+strings.Repeat("─", 40)+"\n")
					}
					printDescription(w, x.name, x.d)
				}
				return nil
			}); err != nil {
				return err
			}
			return errors.Join(errs...)
		},
	}
}

func printDescription(w io.Writer, name string, d *pb.NodeDescription) {
	st := d.GetStatus()
	b := st.GetBuild()
	node := section{}
	node.add("node", "%s", name)
	node.add("hostname", "%s", dash(st.GetHostname()))
	node.add("build", "%s (%s, %s/%s)", buildLabel(b), b.GetGoVersion(), b.GetOs(), b.GetArch())
	node.add("up", "%s", formatDuration(time.Since(time.Unix(0, st.GetStartedAtUnixNano())).Round(time.Second)))

	host := section{title: "host"}
	virt := d.GetVirtualization()
	if virt == "" {
		virt = "bare metal (or not detected)"
	}
	host.add("os", "%s, kernel %s", dash(d.GetOs()), dash(d.GetKernel()))
	host.add("machine", "%s", virt)
	host.add("cpu", "%s, %d cores / %d threads", dash(d.GetCpuModel()), d.GetCpuCores(), d.GetCpuThreads())
	host.add("memory", "%s total, %s available", formatBytes(d.GetMemoryTotalBytes()), formatBytes(d.GetMemoryAvailableBytes()))

	folders := section{title: "folders"}
	for _, f := range d.GetFolders() {
		disk := fmt.Sprintf("%s   disk %s, %s free", dash(f.GetPath()), formatBytes(f.GetDiskTotalBytes()), formatBytes(f.GetDiskFreeBytes()))
		if f.GetError() != "" {
			disk += " (" + f.GetError() + ")"
		}
		folders.add(f.GetRole(), "%s", disk)
	}

	ifaces := section{title: "interfaces"}
	for _, ifc := range d.GetInterfaces() {
		speed := ""
		if ifc.GetSpeedMbps() > 0 {
			speed = fmt.Sprintf("   %d Mb/s", ifc.GetSpeedMbps())
		}
		ifaces.add(ifc.GetName(), "mtu %-6d %s%s", ifc.GetMtu(), strings.Join(ifc.GetAddresses(), " "), speed)
	}

	data := section{title: "data plane"}
	dp := d.GetDataPlane()
	ports := "OS-chosen"
	if dp.GetPortMin() != 0 {
		ports = fmt.Sprintf("%d-%d", dp.GetPortMin(), dp.GetPortMax())
	}
	stunServers := "off"
	if len(dp.GetStunServers()) > 0 {
		stunServers = strings.Join(dp.GetStunServers(), ", ")
	}
	data.add("ports", "%s", ports)
	data.add("bind", "%s", dash(dp.GetBindHost()))
	data.add("advertise", "%s", dash(dp.GetAdvertiseHost()))
	data.add("stun", "%s", stunServers)

	buffers := section{title: "buffers"}
	bufs := d.GetBuffers()
	// Linux reports twice the buffer it grants (half is its own bookkeeping),
	// so the usable size is half of what it reports.
	usable := func(granted uint64) string {
		if b.GetOs() == "linux" {
			return fmt.Sprintf("%s usable (Linux reports %s)", formatBytes(granted/2), formatBytes(granted))
		}
		return formatBytes(granted)
	}
	buffers.add("udp read", "wants %s, kernel grants %s", formatBytes(bufs.GetUdpReadWantedBytes()), usable(bufs.GetUdpReadGrantedBytes()))
	buffers.add("udp write", "wants %s, kernel grants %s", formatBytes(bufs.GetUdpWriteWantedBytes()), usable(bufs.GetUdpWriteGrantedBytes()))
	keys := make([]string, 0, len(bufs.GetKernel()))
	for k := range bufs.GetKernel() {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		buffers.add(k, "%s", bufs.GetKernel()[k])
	}

	energy := section{title: "energy"}
	if e := d.GetEnergy(); e.GetMonitoring() {
		energy.add("rapl", "on: %s", strings.Join(e.GetDomains(), ", "))
	} else {
		energy.add("rapl", "off")
	}

	defaults := section{title: "tuning defaults"}
	tu := d.GetTuningDefaults()
	mtu := "auto"
	if tu.GetUdpMtu() != 0 {
		mtu = fmt.Sprint(tu.GetUdpMtu())
	}
	defaults.add("concurrency", "%d", tu.GetConcurrency())
	defaults.add("parallelism", "%d", tu.GetParallelism())
	defaults.add("udp mtu", "%s", mtu)
	defaults.add("udp flow", "%s", tu.GetUdpFlowControl())
	defaults.add("udp window", "%d packets", tu.GetUdpWindowPackets())
	writeSections(w, []section{node, host, folders, ifaces, data, buffers, energy, defaults})
}
