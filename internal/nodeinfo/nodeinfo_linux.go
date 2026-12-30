package nodeinfo

import (
	"os"
	"strconv"
	"strings"
)

// kernelSettings are the network sysctls that cap or shape Grover's sockets.
var kernelSettings = []string{
	"net.core.rmem_max", "net.core.wmem_max",
	"net.ipv4.tcp_rmem", "net.ipv4.tcp_wmem",
	"net.ipv4.tcp_congestion_control", "net.core.default_qdisc",
}

// KernelBuffers reads each setting from /proc/sys (one small file each).
func KernelBuffers() map[string]string {
	out := map[string]string{}
	for _, name := range kernelSettings {
		b, err := os.ReadFile("/proc/sys/" + strings.ReplaceAll(name, ".", "/"))
		if err == nil {
			out[name] = strings.Join(strings.Fields(string(b)), " ")
		}
	}
	return out
}

// LinkSpeed is the interface's link speed in Mb/s from sysfs; 0 when the
// kernel does not know (Wi-Fi, virtual and down links report -1 or nothing).
func LinkSpeed(iface string) uint64 {
	b, err := os.ReadFile("/sys/class/net/" + iface + "/speed")
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return uint64(n)
}
