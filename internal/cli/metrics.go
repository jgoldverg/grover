package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
)

// ends is one job as seen by both nodes. dst is nil when the receiving node is
// unknown or unreachable; metrics are then one-sided.
type ends struct{ src, dst *pb.Job }

// peerTimeout bounds asking the other node, so a node the CLI cannot reach
// does not hold up what the first one already answered.
const peerTimeout = 2 * time.Second

// bothEnds pairs a job with the other node's view of it, best effort.
func (a *app) bothEnds(ctx context.Context, j *pb.Job) ends {
	if j.GetRole() != pb.EndpointRole_ENDPOINT_ROLE_SOURCE {
		return ends{dst: j}
	}
	e := ends{src: j}
	if j.GetDestinationControl() == "" {
		return e
	}
	ctx, cancel := context.WithTimeout(ctx, peerTimeout)
	defer cancel()
	c, err := a.conn(ctx, j.GetDestinationControl())
	if err != nil {
		return e
	}
	if d, err := c.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: j.GetJobId()}); err == nil && d.GetRole() == pb.EndpointRole_ENDPOINT_ROLE_DESTINATION {
		e.dst = d
	}
	return e
}

func seconds(v float64) string {
	if v < 10 {
		return fmt.Sprintf("%.2fs", v)
	}
	return fmt.Sprintf("%.0fs", v)
}

func share(part, total float64) float64 {
	if total <= 0 {
		return 0
	}
	return part / total
}

// subtract returns what happened between two views of a job, so a live verdict
// reflects now rather than the average so far.
func (e ends) subtract(prev ends) ends {
	out := ends{}
	if e.src != nil {
		s, p := e.src.GetSend(), prev.src.GetSend()
		out.src = &pb.Job{Protocol: e.src.GetProtocol(), Send: &pb.SendMetrics{
			SourceSeconds: s.GetSourceSeconds() - p.GetSourceSeconds(), SendSeconds: s.GetSendSeconds() - p.GetSendSeconds(),
			WindowSeconds: s.GetWindowSeconds() - p.GetWindowSeconds(), ConfirmSeconds: s.GetConfirmSeconds() - p.GetConfirmSeconds(),
			PacingSeconds: s.GetPacingSeconds() - p.GetPacingSeconds(), PacingRateBps: s.GetPacingRateBps(),
			TcpBusySeconds:          s.GetTcpBusySeconds() - p.GetTcpBusySeconds(),
			TcpRwndLimitedSeconds:   s.GetTcpRwndLimitedSeconds() - p.GetTcpRwndLimitedSeconds(),
			TcpSndbufLimitedSeconds: s.GetTcpSndbufLimitedSeconds() - p.GetTcpSndbufLimitedSeconds(),
			TcpRetransmits:          s.GetTcpRetransmits() - p.GetTcpRetransmits(),
		}}
	}
	if e.dst != nil {
		r, p := e.dst.GetReceive(), prev.dst.GetReceive()
		out.dst = &pb.Job{Protocol: e.dst.GetProtocol(), Receive: &pb.ReceiveMetrics{
			WaitSeconds: r.GetWaitSeconds() - p.GetWaitSeconds(), ProcessSeconds: r.GetProcessSeconds() - p.GetProcessSeconds(),
			WriteSeconds: r.GetWriteSeconds() - p.GetWriteSeconds(), SyncSeconds: r.GetSyncSeconds() - p.GetSyncSeconds(),
			QueueDrops: r.GetQueueDrops() - p.GetQueueDrops(), SocketDrops: r.GetSocketDrops() - p.GetSocketDrops(),
		}}
	}
	return out
}

// limitedBy names what is holding a transfer back. The receiver is judged
// first: a slow receiver also makes the sender wait, but not the reverse.
func (e ends) limitedBy() string {
	r, s := e.dst.GetReceive(), e.src.GetSend()
	pct := func(v float64) int { return int(v*100 + 0.5) }
	if total := r.GetWaitSeconds() + r.GetProcessSeconds() + r.GetWriteSeconds() + r.GetSyncSeconds(); total > 0 {
		disk, cpu := share(r.GetWriteSeconds()+r.GetSyncSeconds(), total), share(r.GetProcessSeconds(), total)
		switch {
		case disk >= 0.5:
			return fmt.Sprintf("receiver disk (%d%% of its time writing, %d%% syncing)", pct(share(r.GetWriteSeconds(), total)), pct(share(r.GetSyncSeconds(), total)))
		case cpu >= 0.6:
			return fmt.Sprintf("receiver CPU (%d%% of its time processing packets)", pct(cpu))
		case disk+cpu >= 0.75:
			return fmt.Sprintf("receiver busy (%d%% of its time: %d%% processing packets, %d%% writing)",
				pct(disk+cpu), pct(cpu), pct(disk))
		}
	}
	if total := sendTotal(s); total > 0 {
		switch {
		case share(s.GetSourceSeconds(), total) >= 0.5:
			return fmt.Sprintf("source (%d%% of the sender's time reading it)", pct(share(s.GetSourceSeconds(), total)))
		case share(s.GetConfirmSeconds(), total) >= 0.5:
			return fmt.Sprintf("receiver finishing (%d%% of the sender's time waiting for confirmation)", pct(share(s.GetConfirmSeconds(), total)))
		case e.src.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP && share(s.GetWindowSeconds(), total) >= 0.5:
			return fmt.Sprintf("UDP window (%d%% of the sender's time waiting for ACKs)", pct(share(s.GetWindowSeconds(), total)))
		case share(s.GetPacingSeconds(), total) >= 0.5:
			return fmt.Sprintf("pacing: the path delivers no faster (%d%% of the sender's time keeping to the rate BBR measured)",
				pct(share(s.GetPacingSeconds(), total)))
		case share(s.GetSendSeconds(), total) >= 0.5:
			busy := s.GetTcpBusySeconds()
			switch {
			case busy > 0 && share(s.GetTcpRwndLimitedSeconds(), busy) >= 0.5:
				return fmt.Sprintf("receiver not reading fast enough (%d%% of TCP's busy time)", pct(share(s.GetTcpRwndLimitedSeconds(), busy)))
			case busy > 0 && share(s.GetTcpSndbufLimitedSeconds(), busy) >= 0.5:
				return fmt.Sprintf("send buffer (%d%% of TCP's busy time)", pct(share(s.GetTcpSndbufLimitedSeconds(), busy)))
			case e.src.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP:
				return "sender CPU (writing to the socket)"
			case s.GetTcpRetransmits() > 0:
				return "network (TCP congestion control, with loss)"
			}
			return "network (TCP congestion control)"
		}
	}
	if e.src == nil && e.dst == nil {
		return ""
	}
	return "no single cause"
}

// metricLines describes both ends, for job get and the final summary.
func (e ends) metricLines() []string {
	var out []string
	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	if m := e.src.GetSend(); m != nil && sendTotal(m) > 0 {
		udp := e.src.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP
		line := fmt.Sprintf("sender\ttime: source %s, send %s", seconds(m.GetSourceSeconds()), seconds(m.GetSendSeconds()))
		if udp {
			line += ", window " + seconds(m.GetWindowSeconds())
			if m.GetPacingSeconds() > 0 {
				line += ", pacing " + seconds(m.GetPacingSeconds())
			}
		}
		out = append(out, line+", confirm "+seconds(m.GetConfirmSeconds()))
		if m.GetWindowBytes() > 0 || m.GetInflightBytes() > 0 {
			flight := fmt.Sprintf("\twindow %s, in flight %s", formatBytes(m.GetWindowBytes()), formatBytes(m.GetInflightBytes()))
			if m.GetPacingRateBps() > 0 {
				flight += ", pacing at " + formatRate(m.GetPacingRateBps())
			}
			out = append(out, flight)
		}
		if m.GetRttLastMs() > 0 {
			rtt := fmt.Sprintf("\trtt min %.1f ms, last %.1f ms", m.GetRttMinMs(), m.GetRttLastMs())
			if m.GetRttMaxMs() > 0 {
				rtt += fmt.Sprintf(", max %.1f ms", m.GetRttMaxMs())
			}
			out = append(out, rtt)
		}
		if udp {
			resent := m.GetRetransmitsGap() + m.GetRetransmitsTimeout()
			add("\tpackets %d sent, %d resent (%d%%): %d after a gap, %d after a timeout", m.GetPacketsSent(), resent,
				int(share(float64(resent), float64(m.GetPacketsSent()))*100+0.5), m.GetRetransmitsGap(), m.GetRetransmitsTimeout())
			add("\tACKs received %d (%s)", m.GetAcksReceived(), formatBytes(m.GetAckBytes()))
		}
		if m.GetTcpConnections() > 0 {
			add("\ttcp: %d connections, %d retransmits, delivering %s", m.GetTcpConnections(), m.GetTcpRetransmits(), formatRate(m.GetTcpDeliveryRateBps()))
			add("\ttcp busy %s, of which waiting on receiver %s, on send buffer %s", seconds(m.GetTcpBusySeconds()),
				seconds(m.GetTcpRwndLimitedSeconds()), seconds(m.GetTcpSndbufLimitedSeconds()))
		}
	}
	if m := e.dst.GetReceive(); m != nil {
		add("receiver\ttime: wait %s, process %s, write %s, sync %s", seconds(m.GetWaitSeconds()), seconds(m.GetProcessSeconds()),
			seconds(m.GetWriteSeconds()), seconds(m.GetSyncSeconds()))
		add("\treceived %s", formatBytes(e.dst.GetBytesDone()))
		if e.dst.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP {
			add("\tpackets %d received, %d duplicate, %d out of order, %d gaps open", m.GetPackets(), m.GetDuplicates(), m.GetOutOfOrder(), m.GetGaps())
			add("\tdropped %d in groverd's queue, %d in the kernel; queue %d/%d", m.GetQueueDrops(), m.GetSocketDrops(), m.GetQueuePackets(), m.GetQueueCapacity())
			add("\tACKs sent %d (%s), one per %.1f packets", m.GetAcksSent(), formatBytes(m.GetAckBytes()), share(float64(m.GetPackets()), float64(m.GetAcksSent())))
		}
	}
	if len(out) > 0 {
		if v := e.limitedBy(); v != "" {
			add("limited by\t%s", v)
		}
	}
	return out
}

// liveLines is the in-place view of a running transfer.
func (e ends) liveLines(recent ends) []string {
	lines := []string{progressLine(e.src)}
	m := e.src.GetSend()
	var detail []string
	if e.dst != nil {
		detail = append(detail, "received "+formatBytes(e.dst.GetBytesDone()))
	}
	if m.GetInflightBytes() > 0 {
		detail = append(detail, fmt.Sprintf("in flight %s of %s", formatBytes(m.GetInflightBytes()), formatBytes(m.GetWindowBytes())))
	}
	if m.GetPacingRateBps() > 0 {
		detail = append(detail, "pacing at "+formatRate(m.GetPacingRateBps()))
	}
	if m.GetRttLastMs() > 0 {
		detail = append(detail, fmt.Sprintf("rtt %.0f (min %.0f) ms", m.GetRttLastMs(), m.GetRttMinMs()))
	}
	if n := m.GetRetransmitsGap() + m.GetRetransmitsTimeout() + m.GetTcpRetransmits(); n > 0 {
		detail = append(detail, fmt.Sprintf("resent %d", n))
	}
	if r := e.dst.GetReceive(); r.GetQueueCapacity() > 0 {
		detail = append(detail, fmt.Sprintf("receive queue %d/%d, dropped %d", r.GetQueuePackets(), r.GetQueueCapacity(), r.GetQueueDrops()+r.GetSocketDrops()))
	}
	if len(detail) > 0 {
		lines = append(lines, "  "+strings.Join(detail, ", "))
	}
	if recent.src != nil {
		lines = append(lines, "  limited by: "+recent.limitedBy())
	}
	return lines
}

// screen redraws a block of lines in place.
type screen struct {
	w     io.Writer
	width int
	drawn int
}

func newScreen(w io.Writer) *screen {
	s := &screen{w: w, width: 80}
	if f, ok := w.(*os.File); ok {
		if ws, err := unix.IoctlGetWinsize(int(f.Fd()), unix.TIOCGWINSZ); err == nil && ws.Col > 0 {
			s.width = int(ws.Col)
		}
	}
	return s
}

func (s *screen) draw(lines []string) {
	if s.drawn > 0 {
		fmt.Fprintf(s.w, "\033[%dA", s.drawn)
	}
	fmt.Fprint(s.w, "\r\033[J")
	for _, line := range lines {
		if r := []rune(line); len(r) >= s.width { // a wrapped line would break redrawing
			line = string(r[:s.width-1])
		}
		fmt.Fprintln(s.w, line)
	}
	s.drawn = len(lines)
}

// getBoth fetches a job and the other end's view of it.
func (a *app) getBoth(ctx context.Context, c *client.Conn, id string, view pb.FileView) (ends, error) {
	j, err := c.Transfers.GetJob(ctx, &pb.GetJobRequest{JobId: id, Files: view})
	if err != nil {
		return ends{}, err
	}
	return a.bothEnds(ctx, j), nil
}

// sendTotal is the sender's accounted time, in stream-seconds.
func sendTotal(s *pb.SendMetrics) float64 {
	return s.GetSourceSeconds() + s.GetSendSeconds() + s.GetWindowSeconds() + s.GetPacingSeconds() + s.GetConfirmSeconds()
}
