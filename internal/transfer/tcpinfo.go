package transfer

import (
	"net"
	"sync"

	"github.com/jgoldverg/grover/internal/pb"
)

// tcpSample is the kernel's view of one or more TCP connections. Seconds and
// counts are cumulative; the rest describe the moment of the sample.
type tcpSample struct {
	cwndBytes, inflightBytes, retransmits uint64
	rttMs, minRTTMs                       float64
	busy, rwndLimited, sndbufLimited      float64
	deliveryBps                           float64
}

// tcpTracker samples the connections a job has used. Connections may be older
// than the job (session pools), so cumulative values are relative to when the
// job first used them.
type tcpTracker struct {
	mu   sync.Mutex
	base map[net.Conn]tcpSample
	gone tcpSample // cumulative values of connections that were discarded
	last *pb.SendMetrics
}

func (t *tcpTracker) use(c net.Conn) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, known := t.base[c]; known {
		return
	}
	if s, ok := readTCPInfo(c); ok {
		if t.base == nil {
			t.base = map[net.Conn]tcpSample{}
		}
		t.base[c] = s
	}
}

func (t *tcpTracker) discard(c net.Conn) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if base, known := t.base[c]; known {
		if s, ok := readTCPInfo(c); ok {
			t.gone.add(s, base)
		}
		delete(t.base, c)
	}
}

func (s *tcpSample) add(now, base tcpSample) {
	s.retransmits += now.retransmits - base.retransmits
	s.busy += now.busy - base.busy
	s.rwndLimited += now.rwndLimited - base.rwndLimited
	s.sndbufLimited += now.sndbufLimited - base.sndbufLimited
}

// sample refreshes the kernel statistics.
func (t *tcpTracker) sample() {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := t.gone
	conns := 0
	for c, base := range t.base {
		s, ok := readTCPInfo(c)
		if !ok {
			continue
		}
		conns++
		total.add(s, base)
		total.cwndBytes += s.cwndBytes
		total.inflightBytes += s.inflightBytes
		total.deliveryBps += s.deliveryBps
		total.rttMs += s.rttMs
		if total.minRTTMs == 0 || s.minRTTMs < total.minRTTMs {
			total.minRTTMs = s.minRTTMs
		}
	}
	if conns == 0 {
		return
	}
	t.last = &pb.SendMetrics{
		TcpConnections: uint32(conns), TcpRetransmits: total.retransmits, TcpBusySeconds: total.busy,
		TcpRwndLimitedSeconds: total.rwndLimited, TcpSndbufLimitedSeconds: total.sndbufLimited,
		TcpDeliveryRateBps: total.deliveryBps, WindowBytes: total.cwndBytes, InflightBytes: total.inflightBytes,
		RttMinMs: total.minRTTMs, RttLastMs: total.rttMs / float64(conns),
	}
}

func (t *tcpTracker) fill(m *pb.SendMetrics) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.last == nil {
		return
	}
	m.TcpConnections, m.TcpRetransmits, m.TcpBusySeconds = t.last.TcpConnections, t.last.TcpRetransmits, t.last.TcpBusySeconds
	m.TcpRwndLimitedSeconds, m.TcpSndbufLimitedSeconds = t.last.TcpRwndLimitedSeconds, t.last.TcpSndbufLimitedSeconds
	m.TcpDeliveryRateBps, m.WindowBytes, m.InflightBytes = t.last.TcpDeliveryRateBps, t.last.WindowBytes, t.last.InflightBytes
	m.RttMinMs, m.RttLastMs = t.last.RttMinMs, t.last.RttLastMs
}
