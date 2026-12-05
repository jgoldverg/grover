//go:build !linux

package transfer

import "net"

func readTCPInfo(net.Conn) (tcpSample, bool) { return tcpSample{}, false }
