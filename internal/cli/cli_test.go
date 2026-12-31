package cli

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	csv := "route,allocated_bytes,job_id,forecast_id,slot_duration_seconds,flow_count,carbon\n" +
		"tacc,1.5e3,a,1,60,4,10\n" +
		",,,,,,\n" +
		"tacc,100,b,3,60,,11\n" +
		"uc,1,c,1,60,,12\n"
	rows, err := parseScheduleRows(strings.NewReader(csv), "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].AllocatedBytes != 1500 || rows[0].FlowCount != 4 || rows[0].Raw["carbon"] != "10" {
		t.Fatalf("rows: %+v", rows)
	}
	sel, matched := selectScheduleRows(rows, "tacc", 0, 0)
	slots := scheduleSlots(sel)
	if matched != 2 || len(slots) != 2 || slots[1].offset.Minutes() != 2 {
		t.Fatalf("slots: %+v", slots)
	}
	if _, err := parseScheduleRows(strings.NewReader("route,job_id\nx,y\n"), "t"); err == nil {
		t.Fatal("missing allocated_bytes should fail")
	}
	if _, err := parseScheduleRows(strings.NewReader("route,job_id,allocated_bytes,flow_count\nx,y,1,1.5\n"), "t"); err == nil {
		t.Fatal("fractional flow_count should fail")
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
	if !strings.Contains(out, "state") || !strings.Contains(out, "done") {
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
	if !strings.Contains(overview, "via 127.0.0.1:") || !strings.Contains(overview, " -> 127.0.0.1:") {
		t.Fatalf("route status should show each session's data path:\n%s", overview)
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
	if strings.Count(jobs, "source") < 3 {
		t.Fatalf("job list should include jobs sent from both ends:\n%s", jobs)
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
	csv := filepath.Join(t.TempDir(), "s.csv")
	if err := os.WriteFile(csv, []byte("job_id,route,allocated_bytes\n1,k,1000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	env.must("schedule", "run", csv, "--route-key", "k", "--route", "via-relay", "--destination", "src:"+dstDir+"/sched", "--keep-data")
	if _, err := os.Stat(filepath.Join(dstDir, "sched", "schedule", "k", "job-1.bin")); err != nil {
		t.Fatal(err)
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
	out = env.must("--json", "node", "status", "a")
	if !strings.Contains(out, `"up": true`) || !strings.Contains(out, `"hostname"`) {
		t.Fatalf("node status --json:\n%s", out)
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

	out := env.must("--json", "energy", "watch", "metal", "mac", "--interval", "200ms", "--samples", "2")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	samples := 0
	for _, l := range lines {
		if strings.HasPrefix(l, "{") {
			samples++
			if !strings.Contains(l, `"node":"metal"`) || !strings.Contains(l, `"total_watts"`) || !strings.Contains(l, `"pkg"`) {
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
