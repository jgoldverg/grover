//go:build !linux && !darwin

package nodeinfo

import (
	"errors"
	"net"
)

func KernelBuffers() map[string]string { return nil }

func LinkSpeed(string) uint64 { return 0 }

func socketBuffers(*net.UDPConn) (uint64, uint64, error) {
	return 0, 0, errors.New("socket buffer sizes are only read on Linux and macOS")
}
