package transfer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/wire"
)

const probeTimeout = 5 * time.Second

// Probe checks that a Grover data endpoint answers at ep from this node,
// through any relays in between. It presents the probe token, so the endpoint
// replies but no data session is created.
func Probe(ctx context.Context, protocol pb.DataProtocol, ep *pb.DataEndpoint) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	addr := endpointAddr(ep)
	var err error
	if protocol == pb.DataProtocol_DATA_PROTOCOL_UDP {
		err = probeUDP(ctx, addr)
	} else {
		err = probeTCP(ctx, addr)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", addr, err)
	}
	return nil
}

func probeTCP(ctx context.Context, addr string) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	if d, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(d)
	}
	if err := wire.WriteHello(conn, wire.ProbeToken()); err != nil {
		return err
	}
	if err := wire.ReadHelloStatus(conn); !errors.Is(err, wire.ErrBadToken) {
		return fmt.Errorf("not a grover data endpoint: %v", err)
	}
	return nil
}

func probeUDP(ctx context.Context, addr string) error {
	raddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	conn, err := net.DialUDP("udp", nil, raddr)
	if err != nil {
		return err
	}
	defer conn.Close()
	key := randomSessionKey()
	packet, err := wire.UDPStartPacket{SessionKey: key, Token: wire.ProbeToken(), StreamIDs: []uint32{1}}.Encode()
	if err != nil {
		return err
	}
	// The endpoint answers a bad token with ERROR, which proves it is there.
	if _, err := udpControl(ctx, conn, packet, key, wire.UDPReady, probeTimeout); !errors.Is(err, wire.ErrRemote) {
		return fmt.Errorf("no answer from a grover data endpoint: %v", err)
	}
	return nil
}
