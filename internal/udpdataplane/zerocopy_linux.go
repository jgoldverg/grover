package udpdataplane

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// packetPageLimit is how many separate memory pages the kernel attaches to one
// packet: the sysctl net.core.max_skb_frags, which defaults to the kernel's
// built-in MAX_SKB_FRAGS and can only be set lower. 17, the usual build
// value, if it cannot be read.
var packetPageLimit = sync.OnceValue(func() int {
	b, err := os.ReadFile("/proc/sys/net/core/max_skb_frags")
	if err != nil {
		return 17
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || n < 1 {
		return 17
	}
	return n
})

// EnableZeroCopy sets SO_ZEROCOPY on the socket; batch sends then pass
// MSG_ZEROCOPY.
func (t *UDPConnTransport) EnableZeroCopy() error {
	raw, err := t.rawConn()
	if err != nil {
		return err
	}
	var serr error
	if err := raw.Control(func(fd uintptr) {
		serr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ZEROCOPY, 1)
	}); err != nil {
		return err
	}
	if serr != nil {
		return serr
	}
	t.sendFlags = unix.MSG_ZEROCOPY
	return nil
}

func (t *UDPConnTransport) DisableZeroCopy() { t.sendFlags = 0 }

// DrainZeroCopy reads every completion notice waiting on the error queue,
// without blocking.
func (t *UDPConnTransport) DrainZeroCopy() (copied bool, err error) {
	raw, err := t.rawConn()
	if err != nil {
		return false, err
	}
	if t.deadline { // an expired deadline would fail the raw read
		if err := t.SetReadDeadline(time.Time{}); err != nil {
			return false, err
		}
	}
	oob := t.zcOOB[:]
	for {
		var oobn int
		var rerr error
		if err := raw.Read(func(fd uintptr) bool {
			_, oobn, _, _, rerr = unix.Recvmsg(int(fd), nil, oob, unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
			return true
		}); err != nil {
			return copied, err
		}
		if errors.Is(rerr, unix.EAGAIN) || errors.Is(rerr, unix.EWOULDBLOCK) {
			return copied, nil
		}
		if rerr != nil {
			return copied, rerr
		}
		msgs, err := unix.ParseSocketControlMessage(oob[:oobn])
		if err != nil {
			return copied, err
		}
		for _, m := range msgs {
			isErr := (m.Header.Level == unix.SOL_IP && m.Header.Type == unix.IP_RECVERR) ||
				(m.Header.Level == unix.SOL_IPV6 && m.Header.Type == unix.IPV6_RECVERR)
			if !isErr || len(m.Data) < int(unsafe.Sizeof(unix.SockExtendedErr{})) {
				continue
			}
			ee := (*unix.SockExtendedErr)(unsafe.Pointer(&m.Data[0]))
			if ee.Origin == unix.SO_EE_ORIGIN_ZEROCOPY && ee.Code&unix.SO_EE_CODE_ZEROCOPY_COPIED != 0 {
				copied = true
			}
		}
	}
}

// drainOnNoBuffers: unread notices count against socket memory, and when it
// runs out zero-copy sends fail with ENOBUFS; reading them frees it before
// the caller retries.
func (t *UDPConnTransport) drainOnNoBuffers(err error) {
	if t.sendFlags != 0 && errors.Is(err, unix.ENOBUFS) {
		_, _ = t.DrainZeroCopy()
	}
}
