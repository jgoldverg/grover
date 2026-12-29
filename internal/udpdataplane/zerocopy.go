package udpdataplane

import (
	"errors"
	"log/slog"
	"os"
	"strings"
)

// ZeroCopy says whether a stream sends without the kernel copying its
// buffers (MSG_ZEROCOPY).
type ZeroCopy int

const (
	// ZeroCopyAuto is on where the Transport supports it and GSO makes sends
	// large enough to gain (the kernel's own guidance: above about 10 KB).
	ZeroCopyAuto ZeroCopy = iota
	ZeroCopyOn            // forced on; an error where unsupported
	ZeroCopyOff
)

// ParseZeroCopy reads a tuning value: "on", "off", or anything else (auto).
func ParseZeroCopy(s string) ZeroCopy {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "on":
		return ZeroCopyOn
	case "off":
		return ZeroCopyOff
	default:
		return ZeroCopyAuto
	}
}

// zeroCopier is a Transport whose batch sends can skip the copy into the
// kernel: the kernel pins the buffers instead and later posts completion
// notices on the socket's error queue. The sender keeps a packet's buffer
// until the packet is acknowledged, long after the kernel is done with it,
// so it needs the notices only to clear them and to learn whether the kernel
// copied anyway (loopback, or a device without scatter-gather).
type zeroCopier interface {
	EnableZeroCopy() error
	DisableZeroCopy()
	// DrainZeroCopy reads the pending completion notices, reporting whether
	// any said the kernel copied the data after all.
	DrainZeroCopy() (copied bool, err error)
}

// zeroCopyFor turns zero-copy on for a stream as the setting, the Transport,
// and GSO allow; it returns nil when the stream should not use it.
func zeroCopyFor(cfg SendConfig, gso int) (zeroCopier, error) {
	z, supported := cfg.Transport.(zeroCopier)
	switch {
	case cfg.ZeroCopy == ZeroCopyOff:
		return nil, nil
	case cfg.ZeroCopy == ZeroCopyOn && !supported:
		return nil, errors.New("udp zero-copy is not supported here (it needs Linux)")
	case !supported, cfg.ZeroCopy == ZeroCopyAuto && gso <= 1:
		return nil, nil
	}
	if err := z.EnableZeroCopy(); err != nil {
		if cfg.ZeroCopy == ZeroCopyOn {
			return nil, err
		}
		slog.Debug("udp zero-copy unavailable", "stream", cfg.StreamID, "error", err)
		return nil, nil
	}
	return z, nil
}

// zeroCopySegments is how many packets of mtu bytes one zero-copy send can
// carry. Zero-copy attaches the sender's own memory pages to the packet the
// kernel builds, which holds at most frags of them (a send needing more fails
// with EMSGSIZE), and a buffer that does not start on a page boundary spans
// one page more than its size needs.
func zeroCopySegments(mtu, page, frags int) int {
	return max(1, frags/((mtu+page-1)/page+1))
}

// fitZeroCopy reconciles GSO and zero-copy: with zero-copy on, a send carries
// only as many packets as fit the system's page limit (see packetPageLimit).
// If GSO was explicitly asked to carry more and zero-copy is only automatic,
// zero-copy steps aside instead.
func fitZeroCopy(cfg SendConfig, gso int, zc zeroCopier) (int, zeroCopier) {
	if zc == nil {
		return gso, zc
	}
	limit := zeroCopySegments(cfg.MTU, os.Getpagesize(), packetPageLimit())
	if zc == nil || gso <= limit {
		return gso, zc
	}
	if cfg.ZeroCopy == ZeroCopyAuto && cfg.GSOSegments > limit {
		zc.DisableZeroCopy()
		return gso, nil
	}
	return limit, zc
}

// drainZeroCopy clears completion notices. In auto mode, a kernel that copies
// anyway makes zero-copy pure overhead, so the stream turns it off.
func (s *sender) drainZeroCopy() {
	if s.zc == nil {
		return
	}
	copied, err := s.zc.DrainZeroCopy()
	if err != nil {
		slog.Debug("udp zero-copy notices", "stream", s.cfg.StreamID, "error", err)
		return
	}
	if copied && s.cfg.ZeroCopy == ZeroCopyAuto {
		slog.Info("udp zero-copy turned off: the kernel copies anyway on this path", "stream", s.cfg.StreamID)
		s.zc.DisableZeroCopy()
		s.zc = nil
	}
}
