package transfer

import (
	"net"

	"golang.org/x/sys/unix"
)

func readTCPInfo(c net.Conn) (tcpSample, bool) {
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		return tcpSample{}, false
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return tcpSample{}, false
	}
	var info *unix.TCPInfo
	if cerr := raw.Control(func(fd uintptr) {
		info, err = unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
	}); cerr != nil || err != nil {
		return tcpSample{}, false
	}
	const usec = 1e6
	return tcpSample{
		cwndBytes:     uint64(info.Snd_cwnd) * uint64(info.Snd_mss),
		inflightBytes: uint64(info.Unacked) * uint64(info.Snd_mss),
		retransmits:   uint64(info.Total_retrans),
		rttMs:         float64(info.Rtt) / 1000,
		minRTTMs:      float64(info.Min_rtt) / 1000,
		busy:          float64(info.Busy_time) / usec,
		rwndLimited:   float64(info.Rwnd_limited) / usec,
		sndbufLimited: float64(info.Sndbuf_limited) / usec,
		deliveryBps:   float64(info.Delivery_rate),
	}, true
}
