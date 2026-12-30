package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"slices"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
)

// reachable returns ep with the address dialer should use to reach listener.
// A multi-homed node has a different right answer for each peer, so the address
// is picked per hop: the listener's addresses on subnets both nodes are on,
// narrowest first, then its configured advertise host (ep's host) if it has
// one. A node behind NAT can then advertise its public address and still be
// reached over a LAN or a stitched network it shares with a peer. Sharing a
// subnet is not proof of connectivity, so the dialer tests each address.
func reachable(ctx context.Context, dialer, listener *client.Conn, protocol pb.DataProtocol, ep *pb.DataEndpoint) (*pb.DataEndpoint, error) {
	from, err := dialer.Nodes.GetInfo(ctx, &pb.Empty{})
	if err != nil {
		return nil, fmt.Errorf("addresses of %s: %w", dialer.Node.Name, err)
	}
	to, err := listener.Nodes.GetInfo(ctx, &pb.Empty{})
	if err != nil {
		return nil, fmt.Errorf("addresses of %s: %w", listener.Node.Name, err)
	}
	hosts := sharedHosts(from.GetDataPrefixes(), to.GetDataPrefixes())
	if advertised := ep.GetHost(); advertised != "" && !slices.Contains(hosts, advertised) {
		hosts = append(hosts, advertised)
	}
	if len(hosts) == 0 {
		return nil, fmt.Errorf("%s and %s share no network (%v vs %v); set --data-advertise-host on %s to an address %s can dial",
			dialer.Node.Name, listener.Node.Name, from.GetDataPrefixes(), to.GetDataPrefixes(), listener.Node.Name, dialer.Node.Name)
	}
	var errs []error
	for _, host := range hosts {
		target := proto.Clone(ep).(*pb.DataEndpoint)
		target.Host = host
		if _, err := dialer.Nodes.Probe(ctx, &pb.ProbeRequest{Protocol: protocol, Target: target}); err != nil {
			errs = append(errs, err)
			continue
		}
		slog.Info("hop address selected", "from", dialer.Node.Name, "to", listener.Node.Name, "host", host, "port", target.Port)
		return target, nil
	}
	return nil, fmt.Errorf("%s cannot reach the data port on %s: %w", dialer.Node.Name, listener.Node.Name, errors.Join(errs...))
}

// sharedHosts returns the listener addresses on a subnet the dialer is also
// on, narrowest subnet first (a /30 link before a site-wide /23).
func sharedHosts(dialer, listener []string) []string {
	type candidate struct {
		host string
		size int // host bits
	}
	local := map[netip.Prefix]bool{}
	for _, s := range dialer {
		if p, err := netip.ParsePrefix(s); err == nil {
			local[p.Masked()] = true
		}
	}
	var found []candidate
	for _, s := range listener {
		p, err := netip.ParsePrefix(s)
		if err == nil && local[p.Masked()] {
			found = append(found, candidate{p.Addr().String(), p.Addr().BitLen() - p.Bits()})
		}
	}
	sort.SliceStable(found, func(i, j int) bool { return found[i].size < found[j].size })
	hosts := make([]string, len(found))
	for i, c := range found {
		hosts[i] = c.host
	}
	return hosts
}
