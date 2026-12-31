package history

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// NodeEnergyFile is groverd's continuous energy log in the job log directory:
// one row per sample, appended across restarts.
const NodeEnergyFile = "energy.csv"

// NodeEnergyRow is one sample of the node energy log: cumulative RAPL
// counters (microjoules, one per domain, in the log's column order).
type NodeEnergyRow struct {
	UnixNano   int64
	ActiveJobs int
	Counters   []uint64
}

// NodeEnergy calls fn for each row of the node energy log with since <= time
// < until, plus the last row before since (so a caller can take differences
// from the start). It finds since by binary search, so reading a window of a
// days-long log does not scan it from the top.
func (r *Reader) NodeEnergy(since, until int64, fn func(NodeEnergyRow) error) error {
	f, err := os.Open(filepath.Join(r.dir, NodeEnergyFile))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("no node energy log (is groverd running with --energy-monitor and a job log dir?): %w", ErrNotFound)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	br := bufio.NewReader(f)
	header, err := br.ReadString('\n')
	if err != nil {
		return fmt.Errorf("node energy log has no header: %w", err)
	}
	columns := strings.Split(strings.TrimSpace(header), ",")
	// timestamp_ns, tick, active_job_count, job_id, route_id, <domains...>, sum_all, total
	domains := len(columns) - 7
	if domains < 1 || columns[0] != "timestamp_ns" {
		return fmt.Errorf("node energy log header is not recognized: %q", strings.TrimSpace(header))
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	start, err := seekBefore(f, int64(len(header)), info.Size(), since)
	if err != nil {
		return err
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return err
	}
	br.Reset(f)
	if start > int64(len(header)) {
		if _, err := br.ReadString('\n'); err != nil { // the line seekBefore landed inside
			return nil
		}
	}
	var before *NodeEnergyRow
	for {
		line, err := br.ReadString('\n')
		if err != nil && line == "" {
			break
		}
		row, ok := parseNodeEnergyRow(line, domains)
		if !ok {
			continue // a partial last line while groverd writes
		}
		if row.UnixNano < since {
			before = &row
			continue
		}
		if row.UnixNano >= until {
			break
		}
		if before != nil {
			if err := fn(*before); err != nil {
				return err
			}
			before = nil
		}
		if err := fn(row); err != nil {
			return err
		}
	}
	return nil
}

// seekBefore returns a file offset at or before the first row with time >=
// since, by binary search on line starts.
func seekBefore(f *os.File, lo, hi, since int64) (int64, error) {
	buf := make([]byte, 256)
	for hi-lo > 64<<10 {
		mid := lo + (hi-lo)/2
		n, err := f.ReadAt(buf, mid)
		if n == 0 && err != nil {
			return lo, nil
		}
		nl := strings.IndexByte(string(buf[:n]), '\n')
		if nl < 0 || nl+1 >= n {
			hi = mid
			continue
		}
		rest := string(buf[nl+1 : n])
		ts, err := strconv.ParseInt(strings.SplitN(rest, ",", 2)[0], 10, 64)
		if err != nil {
			hi = mid
			continue
		}
		if ts < since {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func parseNodeEnergyRow(line string, domains int) (NodeEnergyRow, bool) {
	fields := strings.Split(strings.TrimSpace(line), ",")
	if len(fields) != domains+7 {
		return NodeEnergyRow{}, false
	}
	ts, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return NodeEnergyRow{}, false
	}
	jobs, _ := strconv.Atoi(fields[2])
	row := NodeEnergyRow{UnixNano: ts, ActiveJobs: jobs, Counters: make([]uint64, domains)}
	for i := range domains {
		v, err := strconv.ParseUint(fields[5+i], 10, 64)
		if err != nil {
			return NodeEnergyRow{}, false
		}
		row.Counters[i] = v
	}
	return row, true
}
