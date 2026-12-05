package client

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/config"
	"github.com/jgoldverg/grover/internal/pb"
)

// The test binary doubles as a fake ssh: with GROVER_FAKE_SSH set it connects
// to the -W target itself and pipes stdin/stdout, as `ssh -W` does on the far end.
func TestMain(m *testing.M) {
	switch os.Getenv("GROVER_FAKE_SSH") {
	case "":
		os.Exit(m.Run())
	case "deny":
		fmt.Fprintln(os.Stderr, "ubuntu@node: Permission denied (publickey).")
		os.Exit(255)
	default:
		args := os.Args[1:]
		var target string
		for i, a := range args {
			if a == "-W" {
				target = args[i+1]
			}
		}
		if err := os.WriteFile(os.Getenv("GROVER_FAKE_SSH"), []byte(strings.Join(args, "\n")), 0o600); err != nil {
			os.Exit(2)
		}
		conn, err := net.Dial("tcp", target)
		if err != nil {
			fmt.Fprintf(os.Stderr, "channel 0: open failed: connect failed: %v\n", err)
			os.Exit(1)
		}
		go func() { _, _ = io.Copy(conn, os.Stdin); _ = conn.Close() }()
		_, _ = io.Copy(os.Stdout, conn)
		os.Exit(0)
	}
}

func fakeSSH(t *testing.T, mode string) {
	t.Helper()
	old := sshCommand
	sshCommand = os.Args[0]
	t.Setenv("GROVER_FAKE_SSH", mode)
	t.Cleanup(func() { sshCommand = old })
}

func TestDialOverSSHReachesLoopbackControlPort(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterNodeControlServer(srv, pb.UnimplementedNodeControlServer{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	_, port, _ := net.SplitHostPort(lis.Addr().String())

	argsFile := t.TempDir() + "/args"
	fakeSSH(t, argsFile)
	node := config.Node{Name: "grover-a", Addr: "[2001:db8::1]:" + port, Insecure: true,
		SSH: config.SSH{User: "ubuntu", Key: "/k/node", Jump: "me@bastion.example", JumpKey: "/k/bastion"}}
	c, err := Dial(context.Background(), node)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Unimplemented proves the call crossed the ssh pipe and reached the server.
	_, err = c.Nodes.GetInfo(context.Background(), &pb.Empty{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("GetInfo over ssh: %v", err)
	}
	args, _ := os.ReadFile(argsFile)
	got := string(args)
	for _, want := range []string{"-W\n127.0.0.1:" + port + "\nubuntu@2001:db8::1", "-i\n/k/node", "BatchMode=yes"} {
		if !strings.Contains(got, want) {
			t.Errorf("ssh args missing %q:\n%s", want, got)
		}
	}
}

func TestDialOverSSHReportsSSHError(t *testing.T) {
	fakeSSH(t, "deny")
	_, err := Dial(context.Background(), config.Node{Name: "grover-b", Addr: "10.0.0.2:22444", Insecure: true,
		SSH: config.SSH{User: "ubuntu"}})
	if err == nil || !strings.Contains(err.Error(), "Permission denied (publickey)") {
		t.Fatalf("want ssh's reason in the error, got %v", err)
	}
}

func TestSSHArgsJump(t *testing.T) {
	args, err := sshArgs(config.SSH{User: "ubuntu", Jump: "me@bastion.example", JumpKey: "/k/my key",
		JumpAddr: "192.0.2.7"}, "10.0.0.2:22444")
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, " ")
	want := "ProxyCommand=ssh -o BatchMode=yes -o ConnectTimeout=10 -i '/k/my key' -o IdentitiesOnly=yes " +
		"-o HostName=192.0.2.7 -o HostKeyAlias=bastion.example -W '[%h]:%p' me@bastion.example"
	if !strings.Contains(joined, want) {
		t.Fatalf("got %s\nwant it to contain %s", joined, want)
	}
	if !strings.HasSuffix(joined, "-W 127.0.0.1:22444 ubuntu@10.0.0.2") {
		t.Fatalf("got %s", joined)
	}
}

// ssh runs ProxyCommand through the user's shell after filling in %h and %p,
// so check what a real shell makes of it with an IPv6 host.
func TestProxyCommandSurvivesTheShell(t *testing.T) {
	args, err := sshArgs(config.SSH{User: "ubuntu", Jump: "me@bastion.example", JumpKey: "/k/my key*"},
		"[2001:db8::1]:22444")
	if err != nil {
		t.Fatal(err)
	}
	var proxy string
	for _, a := range args {
		if strings.HasPrefix(a, "ProxyCommand=") {
			proxy = strings.TrimPrefix(a, "ProxyCommand=")
		}
	}
	proxy = strings.NewReplacer("%h", "2001:db8::1", "%p", "22").Replace(proxy)
	echo := `printf '%s\n'` + strings.TrimPrefix(proxy, sshCommand)
	for _, shell := range []string{"sh", "zsh", "bash"} {
		if _, err := exec.LookPath(shell); err != nil {
			continue
		}
		out, err := exec.Command(shell, "-c", echo).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", shell, err, out)
		}
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		if !slices.Contains(lines, "[2001:db8::1]:22") || !slices.Contains(lines, "/k/my key*") {
			t.Fatalf("%s split the command wrongly:\n%s", shell, out)
		}
	}
}
