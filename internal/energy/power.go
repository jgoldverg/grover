package energy

import (
	"path/filepath"
	"time"
)

// Ranges is each domain's max_energy_range_uj: where its counter wraps back
// to zero (about an hour or two at full load on a server CPU). 0 = unknown.
func (m *RAPLMonitor) Ranges() []uint64 {
	if m == nil {
		return nil
	}
	out := make([]uint64, len(m.domains))
	for i, d := range m.domains {
		if v, err := readUintFile(filepath.Join(filepath.Dir(d.Path), "max_energy_range_uj")); err == nil {
			out[i] = v
		}
	}
	return out
}

// TotalIndexes are the domains whose sum is the node's total, without
// counting a subdomain (cores) again inside its package.
func (m *RAPLMonitor) TotalIndexes() []int {
	if m == nil {
		return nil
	}
	return append([]int(nil), m.totalIndexes...)
}

// Watts is the average power of each domain between two readings taken
// elapsed apart, and their total over TotalIndexes. A counter that went
// backwards wrapped at its range; with the range unknown that interval
// reads 0 rather than a huge negative or positive spike.
func (m *RAPLMonitor) Watts(prev, cur, ranges []uint64, elapsed time.Duration) (domains []float64, total float64) {
	if m == nil || elapsed <= 0 || len(prev) != len(cur) {
		return nil, 0
	}
	domains = make([]float64, len(cur))
	for i := range cur {
		var delta uint64
		switch {
		case cur[i] >= prev[i]:
			delta = cur[i] - prev[i]
		case i < len(ranges) && ranges[i] > prev[i]:
			delta = ranges[i] - prev[i] + cur[i]
		}
		domains[i] = float64(delta) / 1e6 / elapsed.Seconds()
	}
	for _, i := range m.totalIndexes {
		if i >= 0 && i < len(domains) {
			total += domains[i]
		}
	}
	return domains, total
}
