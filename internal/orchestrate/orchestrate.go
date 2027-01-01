// Package orchestrate is the control-plane logic that spans several nodes:
// materializing a route into a session (endpoints + relay forwards), tearing
// it down, and running/watching jobs. The CLI and the integration tests both
// use it; nothing here touches file bytes.
package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jgoldverg/grover/internal/client"
	"github.com/jgoldverg/grover/internal/pb"
)

// Spec describes a path to materialize. Node fields are profile names or
// host:port control addresses.
type Spec struct {
	RouteID     string
	SessionID   string
	Source      string
	Destination string
	Via         []string // ordered source -> destination
	Protocol    pb.DataProtocol
	ConnectFrom pb.ConnectionOrigin
	// ConnectFrom RELAY: the relay (one of Via) that opens the connections to
	// both sides.
	DialerRelay string
	Connections uint32 // connect_from=destination or relay: connections the dialer keeps open
	// Punch opens the path with NAT traversal even when a direct address
	// works (UDP, no relays). Without it, NAT traversal is the fallback when no
	// direct address does.
	Punch bool
}

// RouteSpec is the path a transfer from source to destination takes over a
// route. Routes are two-way: the direction decides relay order and, when only
// one end can dial, which side opens the connections.
func RouteSpec(r *pb.Route, source, destination string, protocol pb.DataProtocol) (Spec, error) {
	spec := Spec{
		RouteID: r.GetName(), Source: source, Destination: destination,
		Via: slices.Clone(r.GetVia()), Protocol: protocol, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE,
	}
	switch {
	case source == r.GetA() && destination == r.GetB():
	case source == r.GetB() && destination == r.GetA():
		slices.Reverse(spec.Via)
	default:
		return Spec{}, fmt.Errorf("route %s does not connect %s and %s", r.GetName(), source, destination)
	}
	// A destination that must dial (behind a firewall or NAT): over TCP it
	// opens the connections itself. UDP is sent by the source as usual; the
	// hop into the destination is then opened by NAT traversal (punching, or
	// a check-in with the last relay).
	if r.GetDialer() == destination && protocol == pb.DataProtocol_DATA_PROTOCOL_TCP {
		spec.ConnectFrom = pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION
	}
	// A relay nobody can reach opens both connections; the ends listen.
	if slices.Contains(spec.Via, r.GetDialer()) {
		if protocol != pb.DataProtocol_DATA_PROTOCOL_TCP {
			return Spec{}, fmt.Errorf("route %s: its dialer, relay %s, opens connections over tcp only; use --protocol tcp", r.GetName(), r.GetDialer())
		}
		spec.ConnectFrom, spec.DialerRelay = pb.ConnectionOrigin_CONNECTION_ORIGIN_RELAY, r.GetDialer()
	}
	return spec, nil
}

// NewSessionID returns a readable unique session id.
func NewSessionID(routeID string) string {
	if routeID == "" {
		routeID = "direct"
	}
	return fmt.Sprintf("%s-%s", routeID, time.Now().UTC().Format("20060102-150405.000"))
}

// Prepare creates every resource for spec and records the session on the
// source node. On failure, everything created so far is torn down again.
func Prepare(ctx context.Context, pool *client.Pool, spec Spec) (_ *pb.RouteSession, err error) {
	if spec.SessionID == "" {
		spec.SessionID = NewSessionID(spec.RouteID)
	}
	if spec.Protocol == pb.DataProtocol_DATA_PROTOCOL_UNSPECIFIED {
		spec.Protocol = pb.DataProtocol_DATA_PROTOCOL_TCP
	}
	if spec.ConnectFrom == pb.ConnectionOrigin_CONNECTION_ORIGIN_UNSPECIFIED {
		spec.ConnectFrom = pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE
	}
	src, err := pool.Get(ctx, spec.Source)
	if err != nil {
		return nil, err
	}
	dst, err := pool.Get(ctx, spec.Destination)
	if err != nil {
		return nil, err
	}
	sess := &pb.RouteSession{
		SessionId: spec.SessionID, RouteId: spec.RouteID, Protocol: spec.Protocol, ConnectFrom: spec.ConnectFrom,
		SourceControl: src.Node.Addr, DestinationControl: dst.Node.Addr,
	}
	defer func() {
		if err != nil {
			if cerr := release(context.WithoutCancel(ctx), pool, sess); cerr != nil {
				slog.Warn("cleanup after failed prepare was incomplete", "session_id", sess.SessionId, "error", cerr)
			}
		}
	}()
	slog.Info("preparing session", "session_id", sess.SessionId, "route_id", spec.RouteID, "source", src.Node.Addr,
		"destination", dst.Node.Addr, "relays", len(spec.Via), "protocol", spec.Protocol.String(), "connect_from", spec.ConnectFrom.String())

	base := &pb.PrepareEndpointRequest{SessionId: sess.SessionId, RouteId: spec.RouteID, Protocol: spec.Protocol, ConnectFrom: spec.ConnectFrom}
	switch spec.ConnectFrom {
	case pb.ConnectionOrigin_CONNECTION_ORIGIN_RELAY:
		if err = prepareRelayDials(ctx, pool, spec, sess, src, dst, base); err != nil {
			return nil, err
		}
	case pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION:
		// The destination dials toward the source: source listener first, then
		// forwards from the source side outward, then the destination dialer.
		req := cloneReq(base)
		req.Role = pb.EndpointRole_ENDPOINT_ROLE_SOURCE
		if sess.Source, err = src.Transfers.PrepareEndpoint(ctx, req); err != nil {
			return nil, fmt.Errorf("prepare source endpoint on %s: %w", src.Node.Name, err)
		}
		next, listener := sess.Source.GetData(), src
		for i := range spec.Via {
			hop, relay, err := createForward(ctx, pool, spec, sess.SessionId, i, listener, next, "")
			if err != nil {
				return nil, err
			}
			sess.Hops = append(sess.Hops, hop)
			if i == 0 {
				sess.Source.Data = hop.Egress
			} else {
				sess.Hops[i-1].Ingress = hop.Egress
			}
			next, listener = hop.Ingress, relay
		}
		if next, err = reachable(ctx, dst, listener, spec.Protocol, next); err != nil {
			return nil, err
		}
		if n := len(sess.Hops); n > 0 {
			sess.Hops[n-1].Ingress = next
		} else {
			sess.Source.Data = next
		}
		req = cloneReq(base)
		req.Role, req.Dial, req.Token, req.Connections = pb.EndpointRole_ENDPOINT_ROLE_DESTINATION, next, sess.Source.GetToken(), spec.Connections
		if sess.Destination, err = dst.Transfers.PrepareEndpoint(ctx, req); err != nil {
			return nil, fmt.Errorf("prepare destination endpoint on %s: %w", dst.Node.Name, err)
		}
	default:
		// The source dials toward the destination: destination listener
		// first, then forwards from the destination side back to the source.
		req := cloneReq(base)
		req.Role = pb.EndpointRole_ENDPOINT_ROLE_DESTINATION
		if sess.Destination, err = dst.Transfers.PrepareEndpoint(ctx, req); err != nil {
			return nil, fmt.Errorf("prepare destination endpoint on %s: %w", dst.Node.Name, err)
		}
		next, listener := sess.Destination.GetData(), dst
		hops := make([]*pb.Hop, len(spec.Via))
		for i := len(spec.Via) - 1; i >= 0; i-- {
			checkIn := "" // only the destination can check in with the relay before it
			if i == len(spec.Via)-1 {
				checkIn = sess.Destination.GetEndpointId()
			}
			hop, relay, err := createForward(ctx, pool, spec, sess.SessionId, i, listener, next, checkIn)
			if err != nil {
				return nil, err
			}
			hops[i] = hop
			sess.Hops = append(sess.Hops, hop) // registered immediately for cleanup
			if i == len(spec.Via)-1 {
				sess.Destination.Data = hop.Egress
			} else {
				hops[i+1].Ingress = hop.Egress
			}
			next, listener = hop.Ingress, relay
		}
		punchable := len(spec.Via) == 0 && spec.Protocol == pb.DataProtocol_DATA_PROTOCOL_UDP
		if spec.Punch && !punchable {
			return nil, errors.New("--punch (NAT traversal) needs a UDP path without relays")
		}
		if spec.Punch {
			err = errors.New("direct addresses skipped (--punch)")
		} else {
			next, err = reachable(ctx, src, listener, spec.Protocol, next)
		}
		if err != nil && punchable {
			direct := err
			if next, err = punch(ctx, src, dst, spec, sess); err != nil {
				return nil, fmt.Errorf("%s cannot reach %s directly (%v), and NAT traversal failed: %w", src.Node.Name, dst.Node.Name, direct, err)
			}
		}
		if err != nil {
			if spec.Protocol == pb.DataProtocol_DATA_PROTOCOL_UDP && len(spec.Via) > 0 {
				err = fmt.Errorf("%w (through relays, NAT traversal covers only the last hop: the destination checking in with the last relay)", err)
			}
			return nil, err
		}
		if len(hops) > 0 {
			hops[0].Ingress = next
		} else {
			sess.Destination.Data = next
		}
		sess.Hops = hops
		sess.Data = next
	}
	created, err := src.Sessions.CreateSession(ctx, sess)
	if err != nil {
		return nil, fmt.Errorf("record session on %s: %w", src.Node.Name, err)
	}
	slog.Info("session ready", "session_id", created.SessionId)
	return created, nil
}

// prepareRelayDials builds a TCP path where relay k = spec.DialerRelay opens
// the connections (docs/architecture.md, "A relay that dials"):
//
//   - the destination listens, and relays after k forward toward it as on
//     any path the source opens;
//   - the source listens, and relays before k forward toward it as on a path
//     the destination opens;
//   - relay k dials both sides, authenticates to each with the token of the
//     endpoint there, and joins the pairs.
//
// Neither end needs to be reachable from k's other side, and nothing needs
// to reach k.
func prepareRelayDials(ctx context.Context, pool *client.Pool, spec Spec, sess *pb.RouteSession, src, dst *client.Conn, base *pb.PrepareEndpointRequest) error {
	if spec.Protocol != pb.DataProtocol_DATA_PROTOCOL_TCP {
		return errors.New("a relay opens connections over tcp only")
	}
	k := slices.Index(spec.Via, spec.DialerRelay)
	if k < 0 {
		return fmt.Errorf("dialer %s is not a relay of this path", spec.DialerRelay)
	}
	var err error
	hops := make([]*pb.Hop, len(spec.Via))
	// The destination side, built from the destination back to relay k.
	req := cloneReq(base)
	req.Role, req.ConnectFrom = pb.EndpointRole_ENDPOINT_ROLE_DESTINATION, pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE
	if sess.Destination, err = dst.Transfers.PrepareEndpoint(ctx, req); err != nil {
		return fmt.Errorf("prepare destination endpoint on %s: %w", dst.Node.Name, err)
	}
	toDst, dstListener := sess.Destination.GetData(), dst
	for i := len(spec.Via) - 1; i > k; i-- {
		hop, relay, err := createForward(ctx, pool, spec, sess.SessionId, i, dstListener, toDst, "")
		if err != nil {
			return err
		}
		hops[i] = hop
		sess.Hops = append(sess.Hops, hop) // registered at once, for cleanup
		toDst, dstListener = hop.Ingress, relay
	}
	// The source side, built from the source out to relay k.
	req = cloneReq(base)
	req.Role, req.ConnectFrom = pb.EndpointRole_ENDPOINT_ROLE_SOURCE, pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION
	if sess.Source, err = src.Transfers.PrepareEndpoint(ctx, req); err != nil {
		return fmt.Errorf("prepare source endpoint on %s: %w", src.Node.Name, err)
	}
	toSrc, srcListener := sess.Source.GetData(), src
	for i := 0; i < k; i++ {
		hop, relay, err := createForward(ctx, pool, spec, sess.SessionId, i, srcListener, toSrc, "")
		if err != nil {
			return err
		}
		hops[i] = hop
		sess.Hops = append(sess.Hops, hop)
		toSrc, srcListener = hop.Ingress, relay
	}
	// Relay k dials both ways.
	dialer, err := pool.Get(ctx, spec.Via[k])
	if err != nil {
		return err
	}
	if toSrc, err = reachable(ctx, dialer, srcListener, pb.DataProtocol_DATA_PROTOCOL_TCP, toSrc); err != nil {
		return fmt.Errorf("relay %s cannot reach %s: %w", dialer.Node.Name, srcListener.Node.Name, err)
	}
	if toDst, err = reachable(ctx, dialer, dstListener, pb.DataProtocol_DATA_PROTOCOL_TCP, toDst); err != nil {
		return fmt.Errorf("relay %s cannot reach %s: %w", dialer.Node.Name, dstListener.Node.Name, err)
	}
	fw, err := dialer.Relays.CreateForward(ctx, &pb.CreateForwardRequest{
		RouteId: spec.RouteID, SessionId: sess.SessionId, HopIndex: uint32(k + 1), Protocol: pb.DataProtocol_DATA_PROTOCOL_TCP,
		DialSource: toSrc, SourceToken: sess.Source.GetToken(), Egress: toDst, EgressToken: sess.Destination.GetToken(),
		Connections: spec.Connections,
	})
	if err != nil {
		return fmt.Errorf("create forward on relay %s: %w", dialer.Node.Name, err)
	}
	hops[k] = &pb.Hop{Index: uint32(k + 1), Control: dialer.Node.Addr, ForwardId: fw.ForwardId, Ingress: toSrc, Egress: toDst, Method: "dials-both"}
	sess.Hops = append(sess.Hops, hops[k])
	if k == 0 {
		sess.Source.Data = toSrc
	} else {
		hops[k-1].Ingress = toSrc
	}
	sess.Hops = hops
	return nil
}

// punch opens a NAT-traversed path from src to dst's UDP endpoint
// (docs/architecture.md, "Punched sessions"):
//
//  1. dst learns its data port's public address from STUN;
//  2. src opens the session's sockets, learns theirs, and connects them to it;
//  3. dst sends PUNCH from its data port to each of them;
//  4. src waits until every socket gets a PONG back.
//
// The punched sockets are recorded as the session's source endpoint, so
// release closes them. It returns the address src sends to.
func punch(ctx context.Context, src, dst *client.Conn, spec Spec, sess *pb.RouteSession) (*pb.DataEndpoint, error) {
	d, err := dst.Transfers.PunchEndpoint(ctx, &pb.PunchEndpointRequest{EndpointId: sess.Destination.GetEndpointId()})
	if err != nil {
		return nil, fmt.Errorf("public address of %s: %w", dst.Node.Name, err)
	}
	if len(d.GetPublic()) == 0 {
		return nil, fmt.Errorf("%s reported no public address", dst.Node.Name)
	}
	public := d.GetPublic()[0]
	sess.Destination = d
	if sess.Source, err = src.Transfers.PrepareEndpoint(ctx, &pb.PrepareEndpointRequest{
		SessionId: sess.SessionId, RouteId: sess.RouteId, Role: pb.EndpointRole_ENDPOINT_ROLE_SOURCE,
		Protocol: pb.DataProtocol_DATA_PROTOCOL_UDP, ConnectFrom: pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE,
		Dial: public, Token: d.GetToken(),
	}); err != nil {
		return nil, fmt.Errorf("open punched sockets on %s: %w", src.Node.Name, err)
	}
	if _, err := dst.Transfers.PunchEndpoint(ctx, &pb.PunchEndpointRequest{EndpointId: d.GetEndpointId(), Peers: sess.Source.GetPublic()}); err != nil {
		return nil, fmt.Errorf("punch from %s: %w", dst.Node.Name, err)
	}
	opened, err := src.Transfers.PunchEndpoint(ctx, &pb.PunchEndpointRequest{EndpointId: sess.Source.GetEndpointId()})
	if err != nil {
		for _, ep := range []struct {
			node   string
			varies bool
		}{{dst.Node.Name, d.GetMappingVaries()}, {src.Node.Name, sess.Source.GetMappingVaries()}} {
			if ep.varies {
				err = fmt.Errorf("%w; STUN servers saw %s at different addresses (its NAT picks a new port per destination). "+
					"Punching gets through that only if %s can be reached at its data_advertise_host; otherwise this path needs a relay", err, ep.node, ep.node)
			}
		}
		return nil, err
	}
	sess.Source = opened
	slog.Info("hop address selected", "from", src.Node.Name, "to", dst.Node.Name, "host", public.GetHost(),
		"port", public.GetPort(), "punched", true, "punch_addresses", len(opened.GetPublic()))
	return public, nil
}

// createForward opens a forward on relay i toward next, which listens on
// listener. The hop's Egress is the address the relay verified it can reach.
//
// If the relay cannot reach next, the hop is UDP and the listener is the
// destination endpoint checkIn, the destination checks in with the relay
// instead: it sends a packet with the forward's secret from its data port
// to the relay, which then sends to wherever that came from. The end-to-end
// probe later in Prepare proves the whole path.
func createForward(ctx context.Context, pool *client.Pool, spec Spec, sessionID string, i int, listener *client.Conn, next *pb.DataEndpoint, checkIn string) (*pb.Hop, *client.Conn, error) {
	relay, err := pool.Get(ctx, spec.Via[i])
	if err != nil {
		return nil, nil, err
	}
	req := &pb.CreateForwardRequest{RouteId: spec.RouteID, SessionId: sessionID, HopIndex: uint32(i + 1), Protocol: spec.Protocol}
	method := "direct"
	egress, err := reachable(ctx, relay, listener, spec.Protocol, next)
	if err != nil {
		if spec.Protocol != pb.DataProtocol_DATA_PROTOCOL_UDP || checkIn == "" {
			return nil, nil, err
		}
		slog.Info("relay cannot reach the destination; the destination will check in", "relay", relay.Node.Name,
			"destination", listener.Node.Name, "reason", err)
		req.EgressFromReceiver, method = true, "check-in"
	} else {
		req.Egress = egress
	}
	fw, err := relay.Relays.CreateForward(ctx, req)
	if err != nil {
		return nil, nil, fmt.Errorf("create forward on relay %s: %w", relay.Node.Name, err)
	}
	hop := &pb.Hop{Index: uint32(i + 1), Control: relay.Node.Addr, ForwardId: fw.ForwardId, Ingress: fw.Ingress, Egress: fw.Egress, Method: method}
	if method == "check-in" {
		at := proto.Clone(fw.GetCheckIn()).(*pb.DataEndpoint)
		if at.GetHost() == "" { // the relay has no data_advertise_host: use the address the CLI reaches it at
			if at.Host, _, err = net.SplitHostPort(relay.Node.Addr); err != nil {
				return nil, nil, fmt.Errorf("relay %s has no data_advertise_host and no usable control address: %w", relay.Node.Name, err)
			}
		}
		if _, err := listener.Transfers.CheckIn(ctx, &pb.CheckInRequest{EndpointId: checkIn, Relay: at, Secret: fw.GetCheckInSecret()}); err != nil {
			_, _ = relay.Relays.DeleteForward(context.WithoutCancel(ctx), &pb.ForwardRef{ForwardId: fw.ForwardId})
			return nil, nil, fmt.Errorf("%s checking in with relay %s at %s: %w", listener.Node.Name, relay.Node.Name, endpointString(at), err)
		}
		hop.Egress = next
		slog.Info("hop address selected", "from", relay.Node.Name, "to", listener.Node.Name, "method", method, "relay_socket", endpointString(at))
	}
	return hop, relay, nil
}

func endpointString(ep *pb.DataEndpoint) string {
	return net.JoinHostPort(ep.GetHost(), fmt.Sprint(ep.GetPort()))
}

// Close tears down a session recorded on sourceNode. It refuses while a job
// is running on it. Missing pieces (e.g. after a node restart) are ignored.
func Close(ctx context.Context, pool *client.Pool, sourceNode, sessionID string) error {
	src, err := pool.Get(ctx, sourceNode)
	if err != nil {
		return err
	}
	sess, err := src.Sessions.GetSession(ctx, &pb.SessionRef{SessionId: sessionID})
	if err != nil {
		return err
	}
	if sess.GetActiveJobId() != "" {
		return fmt.Errorf("session %s is running job %s; abort it first (grover job abort %s)", sessionID, sess.GetActiveJobId(), sess.GetActiveJobId())
	}
	if _, err := src.Sessions.DeleteSession(ctx, &pb.SessionRef{SessionId: sessionID}); err != nil && status.Code(err) != codes.NotFound {
		return err
	}
	return release(ctx, pool, sess)
}

// release frees endpoints and forwards named by sess, best effort.
func release(ctx context.Context, pool *client.Pool, sess *pb.RouteSession) error {
	var errs []error
	ignore := func(err error) error {
		if err == nil || status.Code(err) == codes.NotFound {
			return nil
		}
		return err
	}
	for _, hop := range sess.GetHops() {
		if hop == nil || hop.ForwardId == "" {
			continue
		}
		relay, err := pool.Get(ctx, hop.Control)
		if err == nil {
			_, err = relay.Relays.DeleteForward(ctx, &pb.ForwardRef{ForwardId: hop.ForwardId})
		}
		if err = ignore(err); err != nil {
			errs = append(errs, fmt.Errorf("relay %s: %w", hop.Control, err))
		}
	}
	for _, ep := range []struct {
		node string
		ep   *pb.TransferEndpoint
	}{{sess.GetDestinationControl(), sess.GetDestination()}, {sess.GetSourceControl(), sess.GetSource()}} {
		if ep.ep.GetEndpointId() == "" {
			continue
		}
		c, err := pool.Get(ctx, ep.node)
		if err == nil {
			_, err = c.Transfers.CloseEndpoint(ctx, &pb.EndpointRef{EndpointId: ep.ep.GetEndpointId()})
		}
		if err = ignore(err); err != nil {
			errs = append(errs, fmt.Errorf("endpoint on %s: %w", ep.node, err))
		}
	}
	return errors.Join(errs...)
}

// Acquire returns an idle session matching spec, opening one if needed. A
// session whose far side has gone away (e.g. a node restarted) is replaced.
func Acquire(ctx context.Context, pool *client.Pool, spec Spec) (*pb.RouteSession, error) {
	src, err := pool.Get(ctx, spec.Source)
	if err != nil {
		return nil, err
	}
	dst, err := pool.Get(ctx, spec.Destination)
	if err != nil {
		return nil, err
	}
	list, err := src.Sessions.ListSessions(ctx, &pb.ListSessionsRequest{RouteId: spec.RouteID})
	if err != nil {
		return nil, err
	}
	for _, s := range list.GetSessions() { // newest first
		if s.GetState() != pb.RuntimeState_RUNTIME_STATE_READY || s.GetProtocol() != spec.Protocol ||
			s.GetDestinationControl() != dst.Node.Addr || s.GetConnectFrom() != spec.ConnectFrom || !sameRelays(s, spec, pool) {
			continue
		}
		punched := s.GetConnectFrom() == pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE && s.GetSource().GetEndpointId() != ""
		if spec.Punch && !punched {
			continue
		}
		if s.GetConnectFrom() == pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE {
			probe := &pb.ProbeRequest{Protocol: s.GetProtocol(), Target: s.GetData()}
			if punched {
				probe = &pb.ProbeRequest{EndpointId: s.GetSource().GetEndpointId()}
			}
			if _, err := src.Nodes.Probe(ctx, probe); err != nil {
				slog.Info("replacing stale session", "session_id", s.SessionId, "error", err)
				if err := Close(ctx, pool, spec.Source, s.SessionId); err != nil {
					slog.Warn("closing stale session was incomplete", "session_id", s.SessionId, "error", err)
				}
				continue
			}
		}
		return s, nil
	}
	return Prepare(ctx, pool, spec)
}

// sameRelays reports whether a session still follows the route's relays, which
// may have been edited since it was opened.
func sameRelays(s *pb.RouteSession, spec Spec, pool *client.Pool) bool {
	if len(s.GetHops()) != len(spec.Via) {
		return false
	}
	for i, hop := range s.GetHops() {
		if addr, err := pool.Addr(spec.Via[i]); err != nil || addr != hop.GetControl() {
			return false
		}
	}
	return true
}

// Watch streams job updates to fn until the job reaches a terminal state and
// returns the final snapshot.
func Watch(ctx context.Context, c *client.Conn, jobID string, interval time.Duration, view pb.FileView, fn func(*pb.Job)) (*pb.Job, error) {
	stream, err := c.Transfers.WatchJob(ctx, &pb.WatchJobRequest{JobId: jobID, IntervalMs: uint32(interval.Milliseconds()), Files: view})
	if err != nil {
		return nil, err
	}
	var last *pb.Job
	for {
		j, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if last == nil {
				return nil, fmt.Errorf("watch %s ended without updates", jobID)
			}
			return last, nil
		}
		if err != nil {
			return last, err
		}
		last = j
		if fn != nil {
			fn(j)
		}
	}
}

// IsTerminal reports whether a job state is final.
func IsTerminal(s pb.RuntimeState) bool {
	return s == pb.RuntimeState_RUNTIME_STATE_DONE || s == pb.RuntimeState_RUNTIME_STATE_FAILED || s == pb.RuntimeState_RUNTIME_STATE_ABORTED
}

func cloneReq(r *pb.PrepareEndpointRequest) *pb.PrepareEndpointRequest {
	return &pb.PrepareEndpointRequest{SessionId: r.SessionId, RouteId: r.RouteId, Protocol: r.Protocol, ConnectFrom: r.ConnectFrom}
}
