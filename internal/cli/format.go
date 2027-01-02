package cli

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jgoldverg/grover/internal/pb"
)

func errorf(format string, args ...any) error { return fmt.Errorf(format, args...) }

// table returns a tabwriter; call Flush when done.
func table(w io.Writer) *tabwriter.Writer { return tabwriter.NewWriter(w, 0, 0, 2, ' ', 0) }

func stateName(s pb.RuntimeState) string {
	if s == pb.RuntimeState_RUNTIME_STATE_ABORTED {
		return "canceled" // the CLI's word for it: grover job cancel
	}
	return strings.ToLower(strings.TrimPrefix(s.String(), "RUNTIME_STATE_"))
}

func roleName(r pb.EndpointRole) string {
	return strings.ToLower(strings.TrimPrefix(r.String(), "ENDPOINT_ROLE_"))
}

func protoName(p pb.DataProtocol) string {
	switch p {
	case pb.DataProtocol_DATA_PROTOCOL_TCP:
		return "tcp"
	case pb.DataProtocol_DATA_PROTOCOL_UDP:
		return "udp"
	}
	return "local"
}

func endpointLabel(ep *pb.DataEndpoint) string {
	if ep.GetPort() == 0 {
		return "-"
	}
	return fmt.Sprintf("%s:%d", ep.GetHost(), ep.GetPort())
}

func dash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func formatBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// formatRate prints bits per second, the unit networks are measured in.
func formatRate(bytesPerSec float64) string {
	bits := bytesPerSec * 8
	switch {
	case bits >= 1e9:
		return fmt.Sprintf("%.2f Gb/s", bits/1e9)
	case bits >= 1e6:
		return fmt.Sprintf("%.1f Mb/s", bits/1e6)
	case bits >= 1e3:
		return fmt.Sprintf("%.1f kb/s", bits/1e3)
	}
	return fmt.Sprintf("%.0f b/s", bits)
}

func formatDuration(d time.Duration) string {
	if d < time.Second {
		return d.Round(time.Millisecond).String()
	}
	return d.Round(time.Second).String()
}

func formatTime(unixNano int64) string {
	if unixNano == 0 {
		return "-"
	}
	return time.Unix(0, unixNano).Local().Format("2006-01-02 15:04:05")
}

func percent(done, total uint64) string {
	if total == 0 {
		return "100%"
	}
	return fmt.Sprintf("%.1f%%", float64(done)*100/float64(total))
}

func jobElapsed(j *pb.Job) time.Duration {
	end := j.GetFinishedAtUnixNano()
	if end == 0 {
		end = j.GetSampledAtUnixNano()
	}
	if end == 0 || j.GetStartedAtUnixNano() == 0 {
		return 0
	}
	return time.Duration(end - j.GetStartedAtUnixNano())
}

// parseSize parses 1048576, 1MiB, 8MB, 512K, 1.5G (binary units).
func parseSize(raw string) (uint64, error) {
	s := strings.ToUpper(strings.TrimSpace(raw))
	if s == "" || s == "0" {
		return 0, nil
	}
	s = strings.TrimSuffix(strings.TrimSuffix(s, "B"), "I")
	mult := float64(1)
	if n := len(s); n > 0 {
		switch s[n-1] {
		case 'K':
			mult, s = 1<<10, s[:n-1]
		case 'M':
			mult, s = 1<<20, s[:n-1]
		case 'G':
			mult, s = 1<<30, s[:n-1]
		case 'T':
			mult, s = 1<<40, s[:n-1]
		}
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("invalid size %q (examples: 1048576, 512KiB, 8MiB, 1G)", raw)
	}
	return uint64(v * mult), nil
}

func printFiles(w io.Writer, files []*pb.FileState) {
	if len(files) == 0 {
		return
	}
	fmt.Fprintln(w)
	t := table(w)
	fmt.Fprintln(t, "FILE\tSTATE\tPROGRESS\tSTREAMS\tERROR")
	for _, f := range files {
		active := 0
		for _, s := range f.GetStreams() {
			if s.GetState() == pb.RuntimeState_RUNTIME_STATE_RUNNING {
				active++
			}
		}
		fmt.Fprintf(t, "%s\t%s\t%s of %s\t%d/%d\t%s\n", f.GetRelativePath(), stateName(f.GetState()),
			formatBytes(f.GetBytesDone()), formatBytes(f.GetSize()), active, len(f.GetStreams()), dash(f.GetError()))
	}
	t.Flush()
}

// progressLine is one line about a job: which, how far, at what tuning.
func progressLine(j *pb.Job) string {
	if j.GetFinishedAtUnixNano() != 0 {
		return fmt.Sprintf("%s  %s  %s  files %d/%d  %s  %s", j.GetJobId(), stateName(j.GetState()), formatBytes(j.GetBytesDone()),
			j.GetFilesDone(), j.GetFilesTotal(), formatRate(j.GetAverageBps()), formatDuration(jobElapsed(j)))
	}
	return fmt.Sprintf("%s  %s  %s  %s/%s  files %d/%d  %s  c %d  P %d  streams %d  %s",
		j.GetJobId(), stateName(j.GetState()), percent(j.GetBytesDone(), j.GetBytesTotal()),
		formatBytes(j.GetBytesDone()), formatBytes(j.GetBytesTotal()),
		j.GetFilesDone(), j.GetFilesTotal(), formatRate(j.GetCurrentBps()),
		j.GetTuning().GetConcurrency(), j.GetTuning().GetParallelism(), j.GetStreamsActive(),
		formatDuration(jobElapsed(j)))
}

// progressBody is a running job's progress under liveHeader.
func progressBody(j *pb.Job) string {
	paused := ""
	if n := j.GetFilesPaused(); n > 0 {
		paused = fmt.Sprintf(", %d paused", n)
	}
	return fmt.Sprintf("  %s  %s of %s  files %d/%d (%d active%s)  %s",
		percent(j.GetBytesDone(), j.GetBytesTotal()), formatBytes(j.GetBytesDone()), formatBytes(j.GetBytesTotal()),
		j.GetFilesDone(), j.GetFilesTotal(), j.GetFilesActive(), paused, formatRate(j.GetCurrentBps()))
}

// isTTY reports whether w is an interactive terminal.
func isTTY(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}
