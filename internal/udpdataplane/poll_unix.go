//go:build linux || darwin

package udpdataplane

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

// PollPacket reads a datagram that is already waiting, without blocking: one
// recvfrom with MSG_DONTWAIT. A deadline of "now" cannot do this, because Go
// fails a read whose deadline has passed without attempting it. It returns
// os.ErrDeadlineExceeded when nothing is waiting.
func (t *UDPConnTransport) PollPacket(buf []byte) (int, error) {
	if t.deadline { // an expired deadline would fail the raw read too
		if err := t.SetReadDeadline(time.Time{}); err != nil {
			return 0, err
		}
	}
	if t.raw == nil {
		raw, err := t.SyscallConn()
		if err != nil {
			return 0, err
		}
		t.raw = raw
	}
	var n int
	var rerr error
	if err := t.raw.Read(func(fd uintptr) bool {
		n, _, rerr = unix.Recvfrom(int(fd), buf, unix.MSG_DONTWAIT)
		return true // one attempt; never wait for readiness
	}); err != nil {
		return 0, err
	}
	if errors.Is(rerr, unix.EAGAIN) || errors.Is(rerr, unix.EWOULDBLOCK) {
		return 0, os.ErrDeadlineExceeded
	}
	return n, rerr
}
