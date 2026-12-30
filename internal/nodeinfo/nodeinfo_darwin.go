package nodeinfo

import (
	"strconv"

	"golang.org/x/sys/unix"
)

var kernelSettings = []string{
	"kern.ipc.maxsockbuf", "net.inet.udp.recvspace", "net.inet.udp.maxdgram",
	"net.inet.tcp.sendspace", "net.inet.tcp.recvspace",
}

// KernelBuffers reads each setting with sysctl.
func KernelBuffers() map[string]string {
	out := map[string]string{}
	for _, name := range kernelSettings {
		if v, err := unix.SysctlUint64(name); err == nil {
			out[name] = strconv.FormatUint(v, 10)
		} else if v, err := unix.SysctlUint32(name); err == nil {
			out[name] = strconv.FormatUint(uint64(v), 10)
		}
	}
	return out
}

// LinkSpeed is not available without private APIs on macOS.
func LinkSpeed(string) uint64 { return 0 }
