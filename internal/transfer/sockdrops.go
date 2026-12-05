package transfer

import (
	"os"
	"strconv"
	"strings"
)

// socketDrops returns datagrams the kernel dropped on a local UDP port because
// groverd did not read them in time. Zero where /proc is unavailable.
func socketDrops(port int) uint64 {
	var total uint64
	for _, path := range []string{"/proc/net/udp", "/proc/net/udp6"} {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		total += parseSocketDrops(string(data), port)
	}
	return total
}

func parseSocketDrops(table string, port int) uint64 {
	var total uint64
	for _, line := range strings.Split(table, "\n") {
		f := strings.Fields(line)
		if len(f) < 13 {
			continue
		}
		_, hexPort, ok := strings.Cut(f[1], ":")
		if !ok {
			continue
		}
		if p, err := strconv.ParseUint(hexPort, 16, 16); err != nil || int(p) != port {
			continue
		}
		if n, err := strconv.ParseUint(f[len(f)-1], 10, 64); err == nil {
			total += n
		}
	}
	return total
}
