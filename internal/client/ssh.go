package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/jgoldverg/grover/internal/config"
)

// sshCommand is the ssh binary; tests replace it.
var sshCommand = "ssh"

// sshArgs builds `ssh ... -W 127.0.0.1:<port> user@host`, which carries one
// connection to groverd's loopback control port on the host in addr. A bastion
// goes in ProxyCommand rather than -J so it can have its own key.
func sshArgs(s config.SSH, addr string) ([]string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("server_url %q: %w", addr, err)
	}
	common := []string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=10"}
	args := append([]string{}, common...)
	args = append(args, "-o", "ServerAliveInterval=30", "-o", "StrictHostKeyChecking=accept-new")
	if s.Key != "" {
		args = append(args, "-i", s.Key, "-o", "IdentitiesOnly=yes")
	}
	if s.Jump != "" {
		jump := append([]string{sshCommand}, common...)
		if s.JumpKey != "" {
			jump = append(jump, "-i", s.JumpKey, "-o", "IdentitiesOnly=yes")
		}
		if s.JumpAddr != "" {
			jumpHost := s.Jump[strings.LastIndex(s.Jump, "@")+1:]
			jump = append(jump, "-o", "HostName="+s.JumpAddr, "-o", "HostKeyAlias="+jumpHost)
		}
		// Brackets keep an IPv6 %h apart from the port.
		jump = append(jump, "-W", "[%h]:%p", s.Jump)
		quoted := make([]string, len(jump))
		for i, a := range jump {
			quoted[i] = shellQuote(a)
		}
		args = append(args, "-o", "ProxyCommand="+strings.Join(quoted, " "))
	}
	return append(args, "-W", net.JoinHostPort("127.0.0.1", port), s.User+"@"+host), nil
}

// ProxyCommand runs through a shell.
func shellQuote(s string) string {
	if s != "" && strings.Trim(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789@%_-+=:,./") == "" {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// sshDialer starts one ssh process per gRPC connection. It keeps the last
// process's error output so a failed dial can say why ("Permission denied").
type sshDialer struct {
	args []string
	mu   sync.Mutex
	last *bytes.Buffer
}

func (d *sshDialer) dial(ctx context.Context, _ string) (net.Conn, error) {
	cmd := exec.Command(sshCommand, d.args...)
	stderr := &bytes.Buffer{}
	cmd.Stderr = &lockedWriter{w: stderr, mu: &d.mu}
	d.mu.Lock()
	d.last = stderr
	d.mu.Unlock()
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start ssh: %w", err)
	}
	return &cmdConn{cmd: cmd, in: stdin, out: stdout}, nil
}

// reason is ssh's error output from the latest attempt, if any.
func (d *sshDialer) reason() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.last == nil {
		return ""
	}
	return strings.TrimSpace(d.last.String())
}

type lockedWriter struct {
	w  io.Writer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// cmdConn is a net.Conn over an ssh process's stdin and stdout. gRPC sets no
// deadlines on its connections, so the deadline methods do nothing.
type cmdConn struct {
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  io.ReadCloser
	once sync.Once
}

func (c *cmdConn) Read(p []byte) (int, error)  { return c.out.Read(p) }
func (c *cmdConn) Write(p []byte) (int, error) { return c.in.Write(p) }

func (c *cmdConn) Close() error {
	c.once.Do(func() {
		_ = c.in.Close()
		done := make(chan struct{})
		go func() { _ = c.cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			_ = c.cmd.Process.Kill()
			<-done
		}
	})
	return nil
}

func (c *cmdConn) LocalAddr() net.Addr              { return sshAddr{} }
func (c *cmdConn) RemoteAddr() net.Addr             { return sshAddr{} }
func (c *cmdConn) SetDeadline(time.Time) error      { return nil }
func (c *cmdConn) SetReadDeadline(time.Time) error  { return nil }
func (c *cmdConn) SetWriteDeadline(time.Time) error { return nil }

type sshAddr struct{}

func (sshAddr) Network() string { return "ssh" }
func (sshAddr) String() string  { return "ssh" }
