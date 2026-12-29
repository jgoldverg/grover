//go:build !linux

package dataport

import (
	"errors"
	"net"
)

// reusePortSpreads is false: elsewhere SO_REUSEPORT does not spread one
// port's flows across sockets.
const reusePortSpreads = false

func listenReusePort(string, int) ([]*net.UDPConn, error) {
	return nil, errors.New("SO_REUSEPORT spreading is Linux only")
}
