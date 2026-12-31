package energy

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fakeRAPL writes a powercap tree with one package (and its cores) and dram.
func fakeRAPL(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	write := func(dir, name, energy string) {
		_ = os.MkdirAll(dir, 0o755)
		for f, v := range map[string]string{"name": name, "energy_uj": energy, "max_energy_range_uj": "1000000000"} {
			if err := os.WriteFile(filepath.Join(dir, f), []byte(v+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	pkg := filepath.Join(root, "intel-rapl:0")
	write(pkg, "package-0", "5000000")
	write(filepath.Join(pkg, "intel-rapl:0:0"), "core", "3000000")
	write(filepath.Join(pkg, "intel-rapl:0:1"), "dram", "1000000")
	return root
}

func TestWatts(t *testing.T) {
	m, err := NewRAPLMonitor(fakeRAPL(t))
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]int{}
	for i, d := range m.Domains() {
		names[d.Name] = i
	}
	pkg, cores, dram := names["pkg"], names["cores"], names["dram"]
	prev := make([]uint64, 3)
	cur := make([]uint64, 3)
	prev[pkg], prev[cores], prev[dram] = 5_000_000, 3_000_000, 1_000_000
	// Over 2 s: package +200 J (100 W), cores +100 J, dram +40 J (20 W).
	cur[pkg], cur[cores], cur[dram] = 205_000_000, 103_000_000, 41_000_000
	w, total := m.Watts(prev, cur, m.Ranges(), 2*time.Second)
	if math.Abs(w[pkg]-100) > 1e-9 || math.Abs(w[dram]-20) > 1e-9 {
		t.Fatalf("watts = %v", w)
	}
	if math.Abs(total-120) > 1e-9 { // package + dram; cores are inside the package
		t.Fatalf("total = %v, want 120 (cores must not be added again)", total)
	}

	// The package counter wraps at its range (1000 J): 999 J -> 9 J is +10 J.
	prev[pkg], cur[pkg] = 999_000_000, 9_000_000
	w, _ = m.Watts(prev, cur, m.Ranges(), time.Second)
	if math.Abs(w[pkg]-10) > 1e-9 {
		t.Fatalf("wrapped counter: %v W, want 10", w[pkg])
	}
	// With the range unknown, a backwards counter reads 0, not a spike.
	w, _ = m.Watts(prev, cur, nil, time.Second)
	if w[pkg] != 0 {
		t.Fatalf("unknown range: %v W, want 0", w[pkg])
	}
}

// The real /sys/class/powercap: every zone, subzones included, is a link at
// the top level into one tree (/sys/devices/virtual/powercap/intel-rapl/...).
func TestSysfsLayoutCountsEachDomainOnce(t *testing.T) {
	base := t.TempDir()
	tree := filepath.Join(base, "devices", "intel-rapl")
	write := func(dir, name, energy string) {
		_ = os.MkdirAll(dir, 0o755)
		for f, v := range map[string]string{"name": name, "energy_uj": energy, "max_energy_range_uj": "1000000000"} {
			if err := os.WriteFile(filepath.Join(dir, f), []byte(v+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, z := range []struct{ rel, name string }{
		{"intel-rapl:0", "package-0"}, {"intel-rapl:0/intel-rapl:0:0", "dram"},
		{"intel-rapl:1", "package-1"}, {"intel-rapl:1/intel-rapl:1:0", "dram"},
	} {
		write(filepath.Join(tree, z.rel), z.name, "1000")
	}
	class := filepath.Join(base, "class")
	_ = os.MkdirAll(class, 0o755)
	for link, target := range map[string]string{
		"intel-rapl:0": "intel-rapl:0", "intel-rapl:0:0": "intel-rapl:0/intel-rapl:0:0",
		"intel-rapl:1": "intel-rapl:1", "intel-rapl:1:0": "intel-rapl:1/intel-rapl:1:0",
	} {
		if err := os.Symlink(filepath.Join(tree, target), filepath.Join(class, link)); err != nil {
			t.Fatal(err)
		}
	}
	m, err := NewRAPLMonitor(class)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, d := range m.Domains() {
		names = append(names, d.Name)
	}
	if len(names) != 4 {
		t.Fatalf("domains %v, want 2 packages and 2 dram, each once", names)
	}
	prev := []uint64{0, 0, 0, 0}
	cur := []uint64{10_000_000, 10_000_000, 10_000_000, 10_000_000} // 10 J each in 1 s
	if _, total := m.Watts(prev, cur, nil, time.Second); math.Abs(total-40) > 1e-9 {
		t.Fatalf("total %v W, want 40 (each domain once)", total)
	}
}
