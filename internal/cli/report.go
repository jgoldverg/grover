package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
)

// report is a job seen from every node on its path, printed top down:
// the job, its progress, its tuning, then each node in path order (source,
// relays, destination) with its metrics and energy, then the verdict and
// the files.
type report struct {
	ends
	srcName, dstName string
	energy           []*pb.NodeJobEnergy // nil: not asked for
	logs             map[string]string   // job log dir by role, for jobs read from logs
}

func (r report) proto() *pb.JobReport {
	return &pb.JobReport{Source: r.src, Destination: r.dst, Energy: r.energy}
}

// newReport names the ends of e; source is the node the job was read from.
func (a *app) newReport(e ends, source *client.Conn) report {
	r := report{ends: e}
	if source != nil {
		r.srcName = source.Node.Name
	}
	if j := e.src; j != nil && j.GetDestinationControl() != "" {
		r.dstName = a.cfg.NameOf(j.GetDestinationControl())
	}
	return r
}

// withEnergy adds each node's whole-node energy over the job's time, from
// the nodes' energy logs: source, the route's relays, destination.
func (a *app) withEnergy(ctx context.Context, r report) report {
	j := r.job()
	if j == nil || j.GetStartedAtUnixNano() == 0 {
		return r
	}
	from, to := j.GetStartedAtUnixNano(), j.GetFinishedAtUnixNano()
	if to == 0 {
		to = time.Now().UnixNano()
	}
	type node struct{ name, role string }
	nodes := []node{{r.srcName, "source"}}
	for _, relay := range a.relaysOf(ctx, j.GetRouteId(), r.srcName, r.dstName) {
		nodes = append(nodes, node{relay, "relay"})
	}
	if r.dstName != "" {
		nodes = append(nodes, node{r.dstName, "destination"})
	}
	r.energy = make([]*pb.NodeJobEnergy, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := &pb.NodeJobEnergy{Node: n.name, Role: n.role}
			r.energy[i] = e
			if n.name == "" {
				e.Unavailable = "node unknown"
				return
			}
			joules, err := a.jobEnergy(ctx, n.name, from, to)
			switch {
			case status.Code(err) == codes.FailedPrecondition:
				e.Unavailable = "no energy monitor on this node"
			case err != nil:
				e.Unavailable = shortError(err)
			default:
				e.Joules = joules
			}
		}()
	}
	wg.Wait()
	return r
}

// jobEnergy is a node's energy in [from, to) from its power log. The last
// samples are written up to a sample period after the job ends, so it asks
// again briefly if the log does not reach to yet.
func (a *app) jobEnergy(ctx context.Context, node string, from, to int64) (float64, error) {
	// The samples on either side of the job cover its edges; a job shorter
	// than the sample period falls between two of them.
	margin := int64(2 * time.Second)
	for attempt := 0; ; attempt++ {
		p, err := a.fetchPower(ctx, node, from-margin, to+margin)
		if err != nil {
			return 0, err
		}
		if p.covers(from, to) || attempt == 4 {
			if len(p.at) < 2 {
				return 0, errors.New("no energy samples for the job's time")
			}
			return p.energy(from, to), nil
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// relaysOf lists a route's relays from src toward dst, best effort.
func (a *app) relaysOf(ctx context.Context, routeID, src, dst string) []string {
	if routeID == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	rt, err := a.route(ctx, routeID)
	if err != nil || len(rt.Via) == 0 {
		return nil
	}
	names := make([]string, len(rt.Via)) // ordered from A toward B
	for i, n := range rt.Via {
		names[i] = a.cfg.NameOf(n)
	}
	if a.cfg.NameOf(rt.B) == src || a.cfg.NameOf(rt.A) == dst {
		slices.Reverse(names)
	}
	return names
}

func (r report) job() *pb.Job {
	if r.src != nil {
		return r.src
	}
	return r.dst
}

// section is a titled block of name/value lines.
type section struct {
	title string
	rows  [][2]string
}

func (s *section) add(name, format string, args ...any) {
	s.rows = append(s.rows, [2]string{name, fmt.Sprintf(format, args...)})
}

func writeSections(w io.Writer, sections []section) {
	first := true
	for _, s := range sections {
		if len(s.rows) == 0 {
			continue
		}
		if !first {
			fmt.Fprintln(w)
		}
		first = false
		indent := ""
		if s.title != "" {
			fmt.Fprintln(w, s.title)
			indent = "  "
		}
		t := table(w)
		for _, row := range s.rows {
			fmt.Fprintf(t, "%s%s\t%s\n", indent, row[0], row[1])
		}
		t.Flush()
	}
}

func (r report) print(w io.Writer) {
	j := r.job()
	if j == nil {
		return
	}
	// One line says which job, how it ended, and where it went.
	path := []string{dash(r.srcName)}
	for _, e := range r.energy {
		if e.GetRole() == "relay" {
			path = append(path, e.GetNode())
		}
	}
	path = append(path, dash(r.dstName))
	title := fmt.Sprintf("%s  %s  %s  %s", j.GetJobId(), stateName(j.GetState()), protoName(j.GetProtocol()), strings.Join(path, " -> "))
	if j.GetRouteId() != "" {
		title += "  (route " + j.GetRouteId() + ")"
	}
	fmt.Fprintln(w, title)
	if j.GetError() != "" {
		fmt.Fprintln(w, "error: "+j.GetError())
	}
	fmt.Fprintln(w)

	progress := section{title: "progress"}
	progress.add("bytes", "%s of %s (%s) to %s", formatBytes(j.GetBytesDone()), formatBytes(j.GetBytesTotal()),
		percent(j.GetBytesDone(), j.GetBytesTotal()), j.GetDestination())
	files := fmt.Sprintf("%d of %d done", j.GetFilesDone(), j.GetFilesTotal())
	if n := j.GetFilesFailed(); n > 0 {
		files += fmt.Sprintf(", %d failed", n)
	}
	if n := j.GetFilesActive(); n > 0 && j.GetFinishedAtUnixNano() == 0 {
		files += fmt.Sprintf(", %d active", n)
		if p := j.GetFilesPaused(); p > 0 {
			files += fmt.Sprintf(" (%d paused)", p)
		}
	}
	progress.add("files", "%s", files)
	if j.GetFinishedAtUnixNano() == 0 {
		progress.add("throughput", "%s now, %s average", formatRate(j.GetCurrentBps()), formatRate(j.GetAverageBps()))
	} else {
		progress.add("throughput", "%s", formatRate(j.GetAverageBps()))
	}
	progress.add("elapsed", "%s", formatDuration(jobElapsed(j)))
	if tu := j.GetTuning(); tu != nil {
		progress.add("tuning", "%s", tuningSummary(j))
	}

	sections := []section{progress}
	energy := map[string]*pb.NodeJobEnergy{}
	for _, e := range r.energy {
		energy[e.GetRole()+"/"+e.GetNode()] = e
	}
	// Energy first: it is what the node cost; the times explain it.
	addEnergy := func(s *section, role, name string) {
		if e := energy[role+"/"+name]; e != nil {
			if e.GetUnavailable() != "" {
				s.add("energy", "n/a (%s)", e.GetUnavailable())
			} else {
				s.add("energy", "%s", formatJoules(e.GetJoules()))
			}
		}
	}
	src := section{title: dash(r.srcName) + " (source)"}
	addEnergy(&src, "source", r.srcName)
	sendRows(&src, r.src)
	if d := r.logs["source"]; d != "" {
		src.add("log", "%s", d)
	}
	sections = append(sections, src)
	for _, e := range r.energy {
		if e.GetRole() == "relay" {
			s := section{title: e.GetNode() + " (relay)"}
			addEnergy(&s, "relay", e.GetNode())
			sections = append(sections, s)
		}
	}
	if r.dst != nil || r.dstName != "" {
		dst := section{title: dash(r.dstName) + " (destination)"}
		addEnergy(&dst, "destination", r.dstName)
		receiveRows(&dst, r.dst)
		if d := r.logs["destination"]; d != "" {
			dst.add("log", "%s", d)
		}
		sections = append(sections, dst)
	}
	if v := r.limitedBy(); v != "" && (r.src.GetSend() != nil || r.dst.GetReceive() != nil) {
		verdict := section{}
		verdict.add("limited by", "%s", v)
		sections = append(sections, verdict)
	}
	writeSections(w, sections)
	printFiles(w, j.GetFiles())
}

// tuningSummary is the tuning on one line: the two knobs always, the rest
// only where they are not automatic.
func tuningSummary(j *pb.Job) string {
	tu := j.GetTuning()
	parts := []string{fmt.Sprintf("concurrency %d", tu.GetConcurrency()), fmt.Sprintf("parallelism %d", tu.GetParallelism())}
	if tu.GetPieceSizeBytes() > 0 {
		parts = append(parts, "piece "+formatBytes(tu.GetPieceSizeBytes()))
	}
	if j.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP {
		if tu.GetUdpMtu() != 0 {
			parts = append(parts, fmt.Sprintf("mtu %d", tu.GetUdpMtu()))
		}
		parts = append(parts, fmt.Sprintf("window %d", tu.GetUdpWindowPackets()), "flow "+tu.GetUdpFlowControl())
	}
	return strings.Join(parts, ", ")
}

func sendRows(s *section, j *pb.Job) {
	m := j.GetSend()
	if m == nil || sendTotal(m) == 0 {
		return
	}
	udp := j.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP
	parts := []string{"source " + seconds(m.GetSourceSeconds()), "send " + seconds(m.GetSendSeconds())}
	if udp {
		parts = append(parts, "window "+seconds(m.GetWindowSeconds()))
		if m.GetPacingSeconds() > 0 {
			parts = append(parts, "pacing "+seconds(m.GetPacingSeconds()))
		}
	}
	parts = append(parts, "confirm "+seconds(m.GetConfirmSeconds()))
	s.add("time", "%s", strings.Join(parts, ", "))
	if m.GetWindowBytes() > 0 || m.GetInflightBytes() > 0 {
		flight := fmt.Sprintf("%s of a %s window", formatBytes(m.GetInflightBytes()), formatBytes(m.GetWindowBytes()))
		if m.GetPacingRateBps() > 0 {
			flight += ", pacing at " + formatRate(m.GetPacingRateBps())
		}
		s.add("in flight", "%s", flight)
	}
	if m.GetRttLastMs() > 0 {
		rtt := fmt.Sprintf("min %.1f ms, last %.1f ms", m.GetRttMinMs(), m.GetRttLastMs())
		if m.GetRttMaxMs() > 0 {
			rtt += fmt.Sprintf(", max %.1f ms", m.GetRttMaxMs())
		}
		s.add("rtt", "%s", rtt)
	}
	if udp {
		resent := m.GetRetransmitsGap() + m.GetRetransmitsTimeout()
		s.add("packets", "%d sent, %d resent (%d%%): %d after a gap, %d after a timeout", m.GetPacketsSent(), resent,
			int(share(float64(resent), float64(m.GetPacketsSent()))*100+0.5), m.GetRetransmitsGap(), m.GetRetransmitsTimeout())
		s.add("acks", "%d received (%s)", m.GetAcksReceived(), formatBytes(m.GetAckBytes()))
	}
	if m.GetTcpConnections() > 0 {
		s.add("tcp", "%d connections, %d retransmits, delivering %s", m.GetTcpConnections(), m.GetTcpRetransmits(), formatRate(m.GetTcpDeliveryRateBps()))
		s.add("tcp busy", "%s, of which waiting on receiver %s, on send buffer %s", seconds(m.GetTcpBusySeconds()),
			seconds(m.GetTcpRwndLimitedSeconds()), seconds(m.GetTcpSndbufLimitedSeconds()))
	}
}

func receiveRows(s *section, j *pb.Job) {
	m := j.GetReceive()
	if m == nil {
		return
	}
	s.add("time", "wait %s, process %s, write %s, sync %s", seconds(m.GetWaitSeconds()), seconds(m.GetProcessSeconds()),
		seconds(m.GetWriteSeconds()), seconds(m.GetSyncSeconds()))
	s.add("received", "%s", formatBytes(j.GetBytesDone()))
	if j.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP {
		s.add("packets", "%d received, %d duplicate, %d out of order, %d gaps open", m.GetPackets(), m.GetDuplicates(), m.GetOutOfOrder(), m.GetGaps())
		s.add("dropped", "%d in groverd's queue, %d in the kernel; queue %d/%d", m.GetQueueDrops(), m.GetSocketDrops(), m.GetQueuePackets(), m.GetQueueCapacity())
		s.add("acks", "%d sent (%s), one per %.1f packets", m.GetAcksSent(), formatBytes(m.GetAckBytes()), share(float64(m.GetPackets()), float64(m.GetAcksSent())))
	}
}

func formatJoules(j float64) string {
	switch {
	case j >= 1e6:
		return fmt.Sprintf("%.2f MJ", j/1e6)
	case j >= 1e3:
		return fmt.Sprintf("%.1f kJ", j/1e3)
	}
	return fmt.Sprintf("%.1f J", j)
}

// liveHeader is the first line of a running job's live view: which job, and
// the tuning it is running with now (it changes with job tune).
func liveHeader(j *pb.Job) string {
	tu := j.GetTuning()
	return fmt.Sprintf("%s  %s  %s  concurrency %d, parallelism %d: %d streams sending  %s",
		j.GetJobId(), stateName(j.GetState()), protoName(j.GetProtocol()),
		tu.GetConcurrency(), tu.GetParallelism(), j.GetStreamsActive(), formatDuration(jobElapsed(j)))
}
