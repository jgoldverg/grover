//go:build linux || darwin

package nodeinfo

import (
	"net"

	"golang.org/x/sys/unix"
)

func socketBuffers(conn *net.UDPConn) (read, write uint64, err error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var r, w int
	var rerr, werr error
	if err := raw.Control(func(fd uintptr) {
		r, rerr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
		w, werr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil {
		return 0, 0, err
	}
	if rerr != nil {
		return 0, 0, rerr
	}
	if werr != nil {
		return 0, 0, werr
	}
	return uint64(r), uint64(w), nil
}
