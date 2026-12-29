package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/jgoldverg/grover/internal/pb"
)

func TestLimitedBy(t *testing.T) {
	const tcp, udp = pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP
	send := func(p pb.DataProtocol, m *pb.SendMetrics) *pb.Job { return &pb.Job{Protocol: p, Send: m} }
	recv := func(m *pb.ReceiveMetrics) *pb.Job { return &pb.Job{Receive: m} }
	idle := recv(&pb.ReceiveMetrics{WaitSeconds: 9, ProcessSeconds: 1})
	for name, tc := range map[string]struct {
		e    ends
		want string
	}{
		// A slow receiver makes the sender's window fill; blame the receiver.
		"udp receiver cpu": {ends{send(udp, &pb.SendMetrics{WindowSeconds: 10}), recv(&pb.ReceiveMetrics{WaitSeconds: 1, ProcessSeconds: 9})}, "receiver CPU (90%"},
		"receiver disk":    {ends{send(tcp, &pb.SendMetrics{SendSeconds: 1, ConfirmSeconds: 9}), recv(&pb.ReceiveMetrics{WaitSeconds: 1, WriteSeconds: 2, SyncSeconds: 7})}, "receiver disk"},
		"udp window":       {ends{send(udp, &pb.SendMetrics{WindowSeconds: 9, SendSeconds: 1}), idle}, "UDP window"},
		"source":           {ends{send(tcp, &pb.SendMetrics{SourceSeconds: 9, SendSeconds: 1}), idle}, "source"},
		// BBR keeping to the rate it measured, with an idle receiver.
		"udp pacing": {ends{send(udp, &pb.SendMetrics{PacingSeconds: 8, SendSeconds: 2}), idle}, "pacing"},
		// Neither processing nor writing alone, but busy 80% of the time;
		// the sender only paces at what the receiver takes.
		"receiver busy": {ends{send(udp, &pb.SendMetrics{PacingSeconds: 8, SendSeconds: 2}),
			recv(&pb.ReceiveMetrics{WaitSeconds: 2, ProcessSeconds: 4, WriteSeconds: 4})}, "receiver busy (80%"},
		"tcp rwnd":    {ends{send(tcp, &pb.SendMetrics{SendSeconds: 9, TcpBusySeconds: 8, TcpRwndLimitedSeconds: 6}), nil}, "receiver not reading"},
		"tcp network": {ends{send(tcp, &pb.SendMetrics{SendSeconds: 9, TcpBusySeconds: 8}), idle}, "network"},
		"balanced":    {ends{send(tcp, &pb.SendMetrics{SendSeconds: 4, SourceSeconds: 3, ConfirmSeconds: 3}), idle}, "no single cause"},
	} {
		if got := tc.e.limitedBy(); !strings.Contains(got, tc.want) {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}

// The live verdict must describe the last interval, not the whole transfer.
func TestVerdictFollowsRecentBehaviour(t *testing.T) {
	prev := ends{src: &pb.Job{Send: &pb.SendMetrics{SendSeconds: 100}}, dst: &pb.Job{Receive: &pb.ReceiveMetrics{WaitSeconds: 100}}}
	now := ends{src: &pb.Job{Send: &pb.SendMetrics{SendSeconds: 100, ConfirmSeconds: 1}}, dst: &pb.Job{Receive: &pb.ReceiveMetrics{WaitSeconds: 100, SyncSeconds: 1}}}
	if got := now.subtract(prev).limitedBy(); !strings.Contains(got, "receiver disk") {
		t.Fatalf("got %q", got)
	}
}

func TestScreenRedrawsAndNeverWraps(t *testing.T) {
	var b bytes.Buffer
	s := &screen{w: &b, width: 10}
	s.draw([]string{"one", strings.Repeat("x", 50)})
	s.draw([]string{"two"})
	out := b.String()
	if !strings.Contains(out, "\033[2A") || strings.Contains(out, strings.Repeat("x", 10)) {
		t.Fatalf("%q", out)
	}
}
