package history

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNodeEnergyWindow(t *testing.T) {
	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("timestamp_ns,tick,active_job_count,job_id,route_id,energy_uj_pkg,energy_uj_dram,energy_uj_sum_all,energy_uj_total\n")
	for i := range 50000 { // big enough that the binary search is used
		fmt.Fprintf(&b, "%d,%d,%d,,,%d,%d,%d,%d\n", int64(i)*100, i, i%2, i*10, i*3, i*13, i*13)
	}
	b.WriteString("4999999") // a partial line being written
	if err := os.WriteFile(filepath.Join(dir, NodeEnergyFile), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	var rows []NodeEnergyRow
	err := NewReader(dir).NodeEnergy(2_000_000, 2_000_500, func(r NodeEnergyRow) error {
		rows = append(rows, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The row before the window (t=1,999,900), then t=2,000,000 .. 2,000,400.
	if len(rows) != 6 || rows[0].UnixNano != 1_999_900 || rows[5].UnixNano != 2_000_400 {
		t.Fatalf("rows %v", rows)
	}
	if rows[1].Counters[0] != 200000 || rows[1].Counters[1] != 60000 || len(rows[1].Counters) != 2 {
		t.Fatalf("row %+v", rows[1])
	}
	if err := NewReader(t.TempDir()).NodeEnergy(0, 1, func(NodeEnergyRow) error { return nil }); err == nil {
		t.Fatal("a missing log should be an error")
	}
}
