package cli

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/config"
	"github.com/jgoldverg/grover/internal/energy"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/server"
)

func TestParseLocation(t *testing.T) {
	cases := map[string]location{
		"/data/x":                   {Path: "/data/x"},
		"uc:/data/x":                {Node: "uc", Path: "/data/x"},
		"10.0.0.1:22444:/data/x/":   {Node: "10.0.0.1:22444", Path: "/data/x"},
		"[::1]:22444:/data":         {Node: "[::1]:22444", Path: "/data"},
		"synthetic://100/a.bin":     {Path: "synthetic://100/a.bin"},
		"uc:synthetic://100/a.bin":  {Node: "uc", Path: "synthetic://100/a.bin"},
		"host:1:synthetic://5/name": {Node: "host:1", Path: "synthetic://5/name"},
		"discard://":                {Path: "discard://"},
		"tacc:discard://":           {Node: "tacc", Path: "discard://"},
		"[::1]:22444:discard://":    {Node: "[::1]:22444", Path: "discard://"},
	}
	for in, want := range cases {
		got, err := parseLocation(in)
		if err != nil || got != want {
			t.Errorf("parseLocation(%q) = %+v, %v; want %+v", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "relative/path", "uc:relative", "[::1:22:/x"} {
		if _, err := parseLocation(bad); err == nil {
			t.Errorf("parseLocation(%q) should fail", bad)
		}
	}
	if _, _, err := parseLocations([]string{"uc:discard://", "tacc:/x"}); err == nil {
		t.Error("discard:// is not a source")
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]uint64{"": 0, "1048576": 1 << 20, "1MiB": 1 << 20, "8MB": 8 << 20, "512k": 512 << 10, "1.5G": 3 << 29} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := parseSize("lots"); err == nil {
		t.Fatal("expected error")
	}
}

func TestParseScheduleRows(t *testing.T) {
	csv := "job_id,forecast_id,route,source_node,destination_node,allocated_bytes,flow_count,start_time_utc,expected_end_time_utc,carbon\n" +
		"7,2,tacc_buff,tacc,buff,1.5e3,4,2027-01-01T00:10:00+00:00,2027-01-01T00:10:04+00:00,10\n" +
		",,,,,,,,,\n" +
		"7,1,tacc_buff,tacc,buff,100,,2027-01-01T00:05:00+00:00,,11\n" +
		"8,1,slc_uc_buff,slc,buff,0,,2027-01-01T00:00:00+00:00,,12\n" + // nothing to move: skipped
		"9,1,tacc_buff,tacc,buff,5,,2027-01-01T00:05:00+00:00,,13\n" +
		"9,1,tacc_buff,tacc,buff,6,,2027-01-01T00:06:00+00:00,,14\n"
	rows, err := parseScheduleRows(strings.NewReader(csv), "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("rows: %+v", rows)
	}
	// Sorted by start time; a job split across slots keeps one key per row.
	if rows[0].Key != "7.1" || rows[1].Key != "9.1" || rows[2].Key != "9.1.2" || rows[3].Key != "7.2" {
		t.Fatalf("keys %s %s %s %s", rows[0].Key, rows[1].Key, rows[2].Key, rows[3].Key)
	}
	if rows[3].AllocatedBytes != 1500 || rows[3].FlowCount != 4 || rows[3].Raw["carbon"] != "10" || rows[3].ExpectedEnd.IsZero() {
		t.Fatalf("row %+v", rows[3])
	}
	for _, bad := range []string{
		"job_id,route,allocated_bytes\nx,y,1\n", // no start/source/destination
		"job_id,route,source_node,destination_node,allocated_bytes,start_time_utc\nx,r,a,b,1,yesterday\n",
		"job_id,route,source_node,destination_node,allocated_bytes,start_time_utc,flow_count\nx,r,a,b,1,2027-01-01T00:00:00Z,1.5\n",
	} {
		if _, err := parseScheduleRows(strings.NewReader(bad), "t"); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestPowerSeriesEnergy(t *testing.T) {
	// Samples every second; sample i is the average since sample i-1.
	p := &powerSeries{at: []int64{0, 1e9, 2e9, 3e9, 4e9}, watts: []float64{0, 10, 20, 30, 40}}
	if got := p.energy(1e9, 3e9); got != 50 { // 20 W for 1 s + 30 W for 1 s
		t.Fatalf("energy = %v, want 50", got)
	}
	if got := p.energy(15e8, 25e8); got != 25 { // half of 20 W + half of 30 W
		t.Fatalf("partial energy = %v, want 25", got)
	}
	if !p.covers(0, 4e9) || p.covers(0, 5e9) {
		t.Fatal("covers")
	}
}

// --- end to end through the real command tree ---

type cliEnv struct {
	t       *testing.T
	cfgPath string
	nodes   []string
}

func startNodes(t *testing.T, n int) *cliEnv {
	t.Helper()
	return startNodesWith(t, n, nil)
}

// startNodesWith starts n nodes; monitor (may be nil) is their RAPL monitor.
func startNodesWith(t *testing.T, n int, monitor *energy.RAPLMonitor) *cliEnv {
	t.Helper()
	env := &cliEnv{t: t, cfgPath: filepath.Join(t.TempDir(), "cli.toml")}
	for i := 0; i < n; i++ {
		cfg := config.DefaultServer()
		cfg.InsecureControl = true
		cfg.DataBindHost, cfg.DataAdvertiseHost = "127.0.0.1", "127.0.0.1"
		cfg.JobLogDir = t.TempDir()
		cfg.RouteStoreFile = filepath.Join(t.TempDir(), "routes.json")
		if monitor != nil {
			cfg.EnergySampleMs = 50 // tests look at windows of a few hundred ms
		}
		srv, err := server.New(cfg, monitor)
		if err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { _ = srv.Serve(ctx, ln); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
		env.nodes = append(env.nodes, ln.Addr().String())
	}
	return env
}

func (e *cliEnv) run(args ...string) (string, error) {
	cmd := NewRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(append([]string{"--config", e.cfgPath, "--log-level", "error"}, args...))
	err := cmd.ExecuteContext(context.Background())
	return out.String(), err
}

func (e *cliEnv) must(args ...string) string {
	e.t.Helper()
	out, err := e.run(args...)
	if err != nil {
		e.t.Fatalf("grover %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

func TestCLIEndToEnd(t *testing.T) {
	env := startNodes(t, 3)
	src, dst, relay := env.nodes[0], env.nodes[1], env.nodes[2]
	env.must("profile", "set", "src", "--server", src, "--insecure-control")
	env.must("profile", "set", "dst", "--server", dst, "--insecure-control")
	env.must("profile", "set", "relay", "--server", relay, "--insecure-control")
	if out := env.must("profile", "list"); !strings.Contains(out, "*  src") {
		t.Fatalf("first profile should become the default:\n%s", out)
	}

	srcDir, dstDir := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "a.bin"), bytes.Repeat([]byte("x"), 100_000), 0o644); err != nil {
		t.Fatal(err)
	}

	// Direct transfer between two nodes (temporary session).
	out := env.must("transfer", "src:"+srcDir+"/a.bin", "dst:"+dstDir+"/direct/")
	if !strings.Contains(out, "  done  ") || !strings.Contains(out, "src -> dst") {
		t.Fatalf("direct transfer output:\n%s", out)
	}
	if b, err := os.ReadFile(filepath.Join(dstDir, "direct", "a.bin")); err != nil || len(b) != 100_000 {
		t.Fatalf("direct transfer result: %v", err)
	}

	// One route through a relay serves both directions and both protocols, and
	// opens itself on first use.
	env.must("route", "put", "via-relay", "--between", "src,dst", "--via", "relay")
	out = env.must("route", "list")
	if !strings.Contains(out, "src <-> relay <-> dst") || strings.Contains(out, relay) {
		t.Fatalf("route list should show node names, not addresses:\n%s", out)
	}
	if out := env.must("route", "status"); !strings.Contains(out, "nothing open") {
		t.Fatalf("status of an unused route:\n%s", out)
	}
	env.must("transfer", "--route", "via-relay", "-P", "2", "src:"+srcDir, "dst:"+dstDir+"/fwd")
	env.must("transfer", "--route", "via-relay", "--protocol", "udp", "dst:"+dstDir+"/fwd", "src:"+dstDir+"/back")
	for _, f := range []string{"fwd/a.bin", "back/a.bin"} {
		if b, err := os.ReadFile(filepath.Join(dstDir, f)); err != nil || len(b) != 100_000 {
			t.Fatalf("%s: %v", f, err)
		}
	}
	count := func() int { return strings.Count(env.must("route", "status"), "ready") }
	if n := count(); n != 2 {
		t.Fatalf("want one open session per direction used, got %d", n)
	}
	env.must("transfer", "--route", "via-relay", "src:synthetic://5000/gen/zeros.bin", "dst:"+dstDir+"/fwd")
	if n := count(); n != 2 {
		t.Fatalf("a repeat transfer should reuse its session, got %d", n)
	}
	env.must("route", "prepare", "via-relay", "--protocol", "tcp,udp")
	if n := count(); n != 4 {
		t.Fatalf("prepare should fill in the missing sessions, got %d", n)
	}
	overview := env.must("route", "status")
	if !strings.Contains(overview, "via relay") || strings.Contains(overview, "127.0.0.1") {
		t.Fatalf("route status should name the relays, not addresses (those are in route status <route>):\n%s", overview)
	}
	status := env.must("route", "status", "via-relay")
	if !strings.Contains(status, "relay forwards 127.0.0.1:") || !strings.Contains(status, "dst -> src") {
		t.Fatalf("route status:\n%s", status)
	}

	// Mistakes are errors that say what is wrong.
	for want, args := range map[string][]string{
		"part of the route":         {"transfer", "--route", "via-relay", "--via", "relay", "src:/x", "dst:/y"},
		"src <-> relay <-> dst":     {"transfer", "--route", "via-relay", "src:/x", "relay:/y"},
		"is not an end":             {"route", "prepare", "via-relay", "--from", "relay"},
		"exactly two nodes":         {"route", "put", "bad", "--between", "src"},
		"must be different nodes":   {"route", "put", "bad", "--between", "src,src"},
		"dialer must be one of the": {"route", "put", "bad", "--between", "src,dst", "--dialer", "relay"},
	} {
		if out, err := env.run(args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: want error containing %q, got %v\n%s", args, want, err, out)
		}
	}

	// Jobs and history cover both ends of a route.
	jobs := env.must("job", "list", "--route", "via-relay")
	if !strings.Contains(jobs, "src -> dst") || !strings.Contains(jobs, "dst -> src") || strings.Count(jobs, "\n") < 4 {
		t.Fatalf("job list should include jobs sent from both ends, one row each:\n%s", jobs)
	}
	env.must("transfer", "--route", "via-relay", "--job-id", "from-dst", "dst:synthetic://10/z", "src:"+dstDir+"/z")
	if out := env.must("job", "get", "from-dst", "--route", "via-relay"); !strings.Contains(out, "source") {
		t.Fatalf("job get by route should find the sender:\n%s", out)
	}
	env.must("job", "history", "get", "from-dst", "--route", "via-relay")
	if out := env.must("job", "history", "list", "--route", "via-relay"); !strings.Contains(out, "from-dst") {
		t.Fatalf("history list:\n%s", out)
	}

	env.must("route", "close", "via-relay")
	if out := env.must("route", "status"); !strings.Contains(out, "nothing open") {
		t.Fatalf("after close:\n%s", out)
	}

	// A node that must dial out can both receive and send over one route.
	env.must("route", "put", "nat", "--between", "src,dst", "--dialer", "dst")
	env.must("transfer", "--route", "nat", "src:synthetic://1000/in.bin", "dst:"+dstDir+"/nat")
	env.must("transfer", "--route", "nat", "dst:synthetic://1000/out.bin", "src:"+dstDir+"/nat")
	env.must("transfer", "--route", "nat", "--protocol", "udp", "dst:synthetic://1000/udp.bin", "src:"+dstDir+"/nat")
	// UDP toward the node that dials is sent by the source; the hop into it is
	// opened by NAT traversal when it cannot be reached (here it can).
	env.must("transfer", "--route", "nat", "--protocol", "udp", "src:synthetic://1000/udp-in.bin", "dst:"+dstDir+"/nat")

	// Queued transfers and CSV schedules run over routes too.
	queue := filepath.Join(t.TempDir(), "queue.json")
	env.must("schedule", "add", "via-relay", "src:synthetic://1000/q.bin", "dst:"+dstDir+"/queued", "--in", "1ns", "--queue", queue)
	env.must("schedule", "run-pending", "--queue", queue)
	if _, err := os.Stat(filepath.Join(dstDir, "queued", "q.bin")); err != nil {
		t.Fatal(err)
	}
}

// A GreenTransferScheduler schedule runs in real time over named routes,
// resumes without repeating rows, and gets each node's energy per row.
func TestScheduleRunAndResults(t *testing.T) {
	root := t.TempDir()
	pkg := filepath.Join(root, "intel-rapl:0")
	_ = os.MkdirAll(pkg, 0o755)
	for f, v := range map[string]string{"name": "package-0", "energy_uj": "1000", "max_energy_range_uj": "262143328850"} {
		if err := os.WriteFile(filepath.Join(pkg, f), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	monitor, err := energy.NewRAPLMonitor(root)
	if err != nil {
		t.Fatal(err)
	}
	env := startNodesWith(t, 3, monitor)
	env.must("profile", "set", "src", "--server", env.nodes[0], "--insecure-control")
	env.must("profile", "set", "relay", "--server", env.nodes[1], "--insecure-control")
	env.must("profile", "set", "dst", "--server", env.nodes[2], "--insecure-control")
	env.must("route", "put", "src_dst", "--between", "src,dst", "--dialer", "dst")
	env.must("route", "put", "src_relay_dst", "--between", "src,dst", "--via", "relay", "--dialer", "dst")

	at := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(time.RFC3339Nano) }
	csv := filepath.Join(t.TempDir(), "plan.csv")
	body := "job_id,forecast_id,route,source_node,destination_node,allocated_bytes,flow_count,start_time_utc,carbon_emissions\n" +
		"1,0,src_dst,src,dst,300000000,2," + at(1500*time.Millisecond) + ",0.5\n" +
		"3,0,src_dst,src,dst,300000000,2," + at(1500*time.Millisecond) + ",0.6\n" + // same route, same time: runs alongside
		"2,0,src_relay_dst,src,dst,300000,1," + at(2500*time.Millisecond) + ",0.7\n"
	if err := os.WriteFile(csv, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	run := filepath.Join(t.TempDir(), "run")
	if out := env.must("schedule", "run", csv, "--run-dir", run, "--dry-run"); !strings.Contains(out, "src_relay_dst") || !strings.Contains(out, "via relay") {
		t.Fatalf("dry run:\n%s", out)
	}
	if _, err := os.Stat(run); !os.IsNotExist(err) {
		t.Fatal("a dry run must not create the run directory")
	}
	out := env.must("schedule", "run", csv, "--run-dir", run)
	if strings.Count(out, " done in ") != 3 {
		t.Fatalf("run:\n%s", out)
	}
	// Running it again resumes: nothing left to do, nothing repeated.
	if out := env.must("schedule", "run", csv, "--run-dir", run); !strings.Contains(out, "3 of 3 rows already recorded") || strings.Contains(out, " done in ") {
		t.Fatalf("resume:\n%s", out)
	}
	results, err := readScheduleResults(run)
	if err != nil || len(results) != 3 {
		t.Fatalf("results.jsonl: %v %v", results, err)
	}
	byKey := map[string]scheduleResult{}
	for _, r := range results {
		byKey[r.Key] = r
	}
	one, three := byKey["1.0"], byKey["3.0"]
	if one.SessionID == three.SessionID {
		t.Fatal("rows at the same time on one route should each get their own session")
	}
	if !one.ActualStart.Before(three.ActualEnd) || !three.ActualStart.Before(one.ActualEnd) {
		t.Fatalf("rows 1 and 3 should have run at the same time: %v-%v and %v-%v", one.ActualStart, one.ActualEnd, three.ActualStart, three.ActualEnd)
	}
	if byKey["2.0"].Relays[0] != "relay" {
		t.Fatalf("relay row %+v", byKey["2.0"])
	}

	out = env.must("schedule", "results", run, "--baseline", "200ms", "--tail", "100ms")
	if !strings.Contains(out, "power samples") {
		t.Fatalf("results:\n%s", out)
	}
	table, err := os.ReadFile(filepath.Join(run, "results.csv"))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(table)), "\n")
	if len(lines) != 4 {
		t.Fatalf("results.csv:\n%s", table)
	}
	if !strings.Contains(lines[0], "overlapping_rows") || !strings.Contains(string(table), "3.0") {
		t.Fatalf("overlap not reported:\n%s", table)
	}
	for _, col := range []string{"source_total_j", "relay_delta_j", "destination_baseline_w", "planned_carbon_emissions"} {
		if !strings.Contains(lines[0], col) {
			t.Fatalf("results.csv header lacks %s:\n%s", col, lines[0])
		}
	}
	relayRow := ""
	for _, l := range lines[1:] {
		if strings.HasPrefix(l, "2.0,") {
			relayRow = l
		}
	}
	if !strings.Contains(relayRow, "relay") || !strings.Contains(relayRow, "0.7") {
		t.Fatalf("relay row:\n%s", table)
	}
	if _, err := os.Stat(filepath.Join(run, "power", "relay.csv")); err != nil {
		t.Fatal("the relay's power samples should be saved too")
	}
}

func TestProfileSSHSettings(t *testing.T) {
	env := startNodes(t, 0)
	env.must("profile", "set", "n1", "--server", "10.0.0.5:22444", "--insecure-control",
		"--ssh-user", "ubuntu", "--ssh-key", "~/.ssh/node", "--ssh-jump", "me@bastion.example", "--ssh-jump-key", "~/.ssh/b")
	out := env.must("profile", "list", "--no-check")
	if !strings.Contains(out, "SSH USER") || !strings.Contains(strings.Join(strings.Fields(out), " "), "ubuntu me@bastion.example") {
		t.Fatalf("profile list does not show ssh:\n%s", out)
	}
	cfg, err := config.LoadClient(env.cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	node, err := cfg.Resolve("n1")
	if err != nil {
		t.Fatal(err)
	}
	if home, _ := os.UserHomeDir(); node.SSH.Key != filepath.Join(home, ".ssh/node") || node.SSH.Jump != "me@bastion.example" {
		t.Fatalf("resolved ssh settings: %+v", node.SSH)
	}
	// Changing only the server keeps ssh; --no-ssh clears it.
	env.must("profile", "set", "n1", "--server", "10.0.0.6:22444")
	if cfg, _ = config.LoadClient(env.cfgPath); cfg.Profiles["n1"].User != "ubuntu" {
		t.Fatal("ssh settings lost on an unrelated update")
	}
	env.must("profile", "set", "n1", "--no-ssh")
	if cfg, _ = config.LoadClient(env.cfgPath); cfg.Profiles["n1"].SSH != (config.SSH{}) {
		t.Fatal("--no-ssh kept ssh settings")
	}
	if _, err := env.run("profile", "set", "n2", "--server", "h:1", "--ssh-key", "k"); err == nil {
		t.Fatal("ssh key without --ssh-user was accepted")
	}
}

func TestNodeCommands(t *testing.T) {
	env := startNodes(t, 2)
	env.must("profile", "set", "a", "--server", env.nodes[0], "--insecure-control")
	env.must("profile", "set", "b", "--server", env.nodes[1], "--insecure-control")
	env.must("profile", "set", "dead", "--server", "127.0.0.1:1", "--insecure-control")

	out := env.must("profile", "list")
	for _, want := range []string{"STATUS", "a     up", "dead  down"} {
		if !strings.Contains(strings.Join(strings.Fields(out), "  "), strings.Join(strings.Fields(want), "  ")) {
			t.Fatalf("profile list should show %q:\n%s", want, out)
		}
	}
	if out := env.must("profile", "list", "--no-check"); strings.Contains(out, " up ") || strings.Contains(out, "down") {
		t.Fatalf("--no-check should not ask the nodes:\n%s", out)
	}

	out = env.must("node", "status")
	if strings.Count(out, " up ") != 2 || !strings.Contains(out, "down") {
		t.Fatalf("node status:\n%s", out)
	}
	out = env.must("-f", "json", "node", "status", "a")
	if !strings.Contains(out, `"up": true`) || !strings.Contains(out, `"hostname"`) {
		t.Fatalf("node status -f json:\n%s", out)
	}
	if out := env.must("node", "status", "a", "b", "-f", "{{.name}} {{.up}}"); out != "a true\nb true\n" {
		t.Fatalf("node status -f template: %q", out)
	}

	out = env.must("node", "info", "a")
	for _, want := range []string{"host", "cpu", "memory", "folders", "job logs", "interfaces", "buffers", "udp read", "defaults"} {
		if !strings.Contains(out, want) {
			t.Fatalf("node info should show %q:\n%s", want, out)
		}
	}

	// A route is saved on every node it names, so all of them must be up.
	if out, err := env.run("route", "put", "half", "--between", "a,dead"); err == nil || !strings.Contains(err.Error(), "dead") {
		t.Fatalf("route put to a dead node: %v\n%s", err, out)
	}
	// An end that dies later: route status still reports, naming it.
	c, err := client.NewPool(config.Client{ServerURL: env.nodes[0], InsecureControl: true}).Get(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Routes.PutRoute(context.Background(), &pb.Route{Name: "half", A: env.nodes[0], B: "127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	out = env.must("route", "status", "half")
	if !strings.Contains(out, "dead down") {
		t.Fatalf("route status with a dead end:\n%s", out)
	}
	env.must("route", "put", "ab", "--between", "a,b")
	if out := env.must("route", "status", "ab"); !strings.Contains(out, "all nodes up") {
		t.Fatalf("route status with both ends up:\n%s", out)
	}
}

func TestRoutesLiveOnTheirNodes(t *testing.T) {
	env := startNodes(t, 3)
	env.must("profile", "set", "a", "--server", env.nodes[0], "--insecure-control")
	env.must("profile", "set", "b", "--server", env.nodes[1], "--insecure-control")
	env.must("profile", "set", "c", "--server", env.nodes[2], "--insecure-control")
	env.must("profile", "use", "c") // the default node is not on the route
	env.must("route", "put", "ab", "--between", "a,b")

	held := func(addr string) bool {
		t.Helper()
		c, err := client.NewPool(config.Client{ServerURL: addr, InsecureControl: true}).Get(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		list, err := c.Routes.ListRoutes(context.Background(), &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		return len(list.GetRoutes()) == 1 && list.GetRoutes()[0].Name == "ab"
	}
	if !held(env.nodes[0]) || !held(env.nodes[1]) || held(env.nodes[2]) {
		t.Fatal("route ab should be on a and b, and not on c")
	}
	if out := env.must("route", "list"); !strings.Contains(out, "a <-> b") {
		t.Fatalf("route list from a default node off the route:\n%s", out)
	}
	if out := env.must("route", "status", "ab"); !strings.Contains(out, "all nodes up") {
		t.Fatalf("lookup by name:\n%s", out)
	}
	if out := env.must("route", "list"); !strings.Contains(out, "nothing open") {
		t.Fatalf("route list before prepare:\n%s", out)
	}
	env.must("route", "prepare", "ab", "--protocol", "udp")
	if out := env.must("route", "list"); !strings.Contains(out, "udp direct both ways") {
		t.Fatalf("route list should show the open sessions:\n%s", out)
	}
	env.must("route", "prepare", "ab", "--protocol", "tcp", "--from", "a")
	if out := env.must("route", "list"); !strings.Contains(out, "tcp direct a -> b only; udp direct both ways") {
		t.Fatalf("route list with one direction open:\n%s", out)
	}
	env.must("route", "close", "ab")
	if out := env.must("route", "delete", "ab"); !strings.Contains(out, "from 2 node(s)") {
		t.Fatalf("route delete:\n%s", out)
	}
	if held(env.nodes[0]) || held(env.nodes[1]) {
		t.Fatal("route ab should be gone from both ends")
	}
}

func TestChartLines(t *testing.T) {
	rows := chartLines([]float64{100, 150, 200}, 100, 200)
	if len(rows) != chartRows {
		t.Fatalf("%d rows", len(rows))
	}
	col := func(c int) string {
		var b strings.Builder
		for _, r := range rows {
			b.WriteRune([]rune(r)[c])
		}
		return b.String()
	}
	if col(0) != "   ▁" || col(1) != "  ██" || col(2) != "████" {
		t.Fatalf("columns %q %q %q", col(0), col(1), col(2))
	}
	if flat := chartLines([]float64{5, 5}, 5, 5); flat[0] != "██" {
		t.Fatalf("a flat line should fill the chart: %q", flat)
	}
}

func TestEnergyWatch(t *testing.T) {
	root := t.TempDir()
	pkg := filepath.Join(root, "intel-rapl:0")
	if err := os.MkdirAll(pkg, 0o755); err != nil {
		t.Fatal(err)
	}
	for f, v := range map[string]string{"name": "package-0", "energy_uj": "1000", "max_energy_range_uj": "262143328850"} {
		if err := os.WriteFile(filepath.Join(pkg, f), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	monitor, err := energy.NewRAPLMonitor(root)
	if err != nil {
		t.Fatal(err)
	}
	withRAPL := startNodesWith(t, 1, monitor)
	without := startNodes(t, 1)
	env := withRAPL
	env.must("profile", "set", "metal", "--server", withRAPL.nodes[0], "--insecure-control")
	env.must("profile", "set", "mac", "--server", without.nodes[0], "--insecure-control")

	out := env.must("-f", "json", "energy", "watch", "metal", "mac", "--interval", "200ms", "--samples", "2")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	samples := 0
	for _, l := range lines {
		if strings.HasPrefix(l, "{") {
			samples++
			if !strings.Contains(l, `"node":"metal"`) || !strings.Contains(l, `"totalWatts"`) || !strings.Contains(l, `"pkg"`) {
				t.Fatalf("sample line: %s", l)
			}
		}
	}
	if samples != 2 {
		t.Fatalf("want 2 samples from metal:\n%s", out)
	}
	if !strings.Contains(out, "mac: energy monitoring is off") {
		t.Fatalf("a node without RAPL should say so:\n%s", out)
	}
}

// The transfer summary reads top down: the job, its progress and tuning,
// then each node on the path in order with its energy for the job.
func TestTransferSummary(t *testing.T) {
	root := t.TempDir()
	pkg := filepath.Join(root, "intel-rapl:0")
	_ = os.MkdirAll(pkg, 0o755)
	for f, v := range map[string]string{"name": "package-0", "energy_uj": "1000", "max_energy_range_uj": "262143328850"} {
		if err := os.WriteFile(filepath.Join(pkg, f), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	monitor, err := energy.NewRAPLMonitor(root)
	if err != nil {
		t.Fatal(err)
	}
	env := startNodesWith(t, 3, monitor)
	env.must("profile", "set", "src", "--server", env.nodes[0], "--insecure-control")
	env.must("profile", "set", "relay", "--server", env.nodes[1], "--insecure-control")
	env.must("profile", "set", "dst", "--server", env.nodes[2], "--insecure-control")
	env.must("route", "put", "r", "--between", "src,dst", "--via", "relay")
	time.Sleep(300 * time.Millisecond) // some energy log before the job
	out := env.must("transfer", "--route", "r", "--job-id", "sum-1", "-c", "2", "-P", "3", "src:synthetic://50000000/x.bin", "dst:discard://")
	t.Log("\n" + out)
	order := []string{"sum-1  done  tcp  src -> relay -> dst  (route r)", "progress", "tuning", "concurrency 2, parallelism 3",
		"src (source)", "energy", "relay (relay)", "energy", "dst (destination)", "energy"}
	at := 0
	for _, want := range order {
		i := strings.Index(out[at:], want)
		if i < 0 {
			t.Fatalf("summary is missing %q after byte %d:\n%s", want, at, out)
		}
		at += i + len(want)
	}
	if strings.Contains(out, "n/a") {
		t.Fatalf("every node has an energy monitor:\n%s", out)
	}
	js := env.must("-f", "json", "job", "get", "sum-1")
	if !strings.HasPrefix(js, "[") || !strings.Contains(js, `"energy"`) || !strings.Contains(js, `"relay"`) || !strings.Contains(js, `"destination"`) {
		t.Fatalf("job get -f json:\n%s", js)
	}
	// Several ids at once, found on whichever node has them, for scripts.
	env.must("transfer", "--route", "r", "--job-id", "sum-2", "src:synthetic://1000/y.bin", "dst:discard://")
	if out := env.must("job", "get", "sum-1", "sum-2", "-f", "{{.source.jobId}} {{.source.state}}"); out != "sum-1 RUNTIME_STATE_DONE\nsum-2 RUNTIME_STATE_DONE\n" {
		t.Fatalf("job get -f template: %q", out)
	}
	if out, err := env.run("job", "cancel", "sum-1", "nope"); err == nil || !strings.Contains(err.Error(), "nope") || !strings.Contains(out, "sum-1") {
		t.Fatalf("cancel reports each id, and fails for the unknown one: %v\n%s", err, out)
	}

	// Querying: every profile by default, parts of ids, globs, filters, ids only.
	if out := env.must("j", "ls", "-q"); out != "sum-2\nsum-1\n" {
		t.Fatalf("j ls -q lists every job once, newest first: %q", out)
	}
	if out := env.must("j", "ls", "sum-1"); !strings.Contains(out, "SOURCE ENERGY") || !strings.Contains(out, "DEST ENERGY") {
		t.Fatalf("job list shows each end's energy:\n%s", out)
	}
	if out := env.must("job", "ls", "-q", "-s", "active"); out != "" {
		t.Fatalf("no job is active: %q", out)
	}
	if out := env.must("j", "ls", "-q", "-s", "done", "--proto", "tcp", "-l", "1"); out != "sum-2\n" {
		t.Fatalf("j ls -s done -l 1: %q", out)
	}
	if out := env.must("job", "show", "m-2", "-f", "{{.source.jobId}}"); out != "sum-2\n" {
		t.Fatalf("a unique part of an id names the job: %q", out)
	}
	if out := env.must("job", "get", "sum-*", "-f", "{{.source.jobId}}"); out != "sum-2\nsum-1\n" {
		t.Fatalf("a glob names every match: %q", out)
	}
	if _, err := env.run("job", "cancel", "sum"); err == nil || !strings.Contains(err.Error(), "matches 2 jobs") {
		t.Fatalf("an ambiguous part must not cancel several jobs: %v", err)
	}
	if _, err := env.run("job", "cancel"); err == nil || !strings.Contains(err.Error(), "--state") {
		t.Fatalf("cancel with nothing picked: %v", err)
	}
	if out := env.must("job", "history", "ls", "-q", "sum-1"); out != "sum-1\n" {
		t.Fatalf("history ls by part of an id: %q", out)
	}
	if out := env.must("job", "hist", "get", "-s", "done", "-f", "{{.source.jobId}}"); out != "sum-2\nsum-1\n" {
		t.Fatalf("history get by state: %q", out) // the destination logs its final state after its idle wait
	}
}

func TestMatchIDs(t *testing.T) {
	ids := []string{"gts-2-203.23", "gts-2-168.23", "gts-1-203.23", "other"}
	for _, c := range []struct {
		patterns []string
		unique   bool
		want     []string
		err      string
	}{
		{nil, true, ids, ""},
		{[]string{"other"}, true, []string{"other"}, ""},
		{[]string{"168"}, true, []string{"gts-2-168.23"}, ""},
		{[]string{"203.23"}, true, nil, "matches 2 jobs"},
		{[]string{"203.23"}, false, []string{"gts-2-203.23", "gts-1-203.23"}, ""},
		{[]string{"gts-2-*"}, true, []string{"gts-2-203.23", "gts-2-168.23"}, ""},
		{[]string{"168", "gts-2-*"}, true, []string{"gts-2-168.23", "gts-2-203.23"}, ""},
		{[]string{"nope", "other"}, true, []string{"other"}, "nope: no job matches"},
		{[]string{"nope"}, false, nil, ""},
		{[]string{"[x"}, true, nil, "bad glob"},
	} {
		got, err := matchIDs(ids, c.patterns, c.unique)
		if !slices.Equal(got, c.want) || (c.err == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.err)) {
			t.Errorf("matchIDs(%q, unique=%v) = %q, %v; want %q, %q", c.patterns, c.unique, got, err, c.want, c.err)
		}
	}
}
