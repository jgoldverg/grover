// Package relay implements dumb forwards on relay nodes: bytes (TCP) or
// datagrams (UDP) from an allocated ingress port to a fixed egress address.
// A forward knows nothing about files or jobs. It lives until deleted or
// until groverd exits.
//
// UDP forwards must send replies back to the right sender. They learn that
// from packet headers only: data/status packets carry a session key and stream
// id (udpwire), control packets carry a session key (wire.RoutingKey).
package relay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/jgoldverg/grover/internal/dataport"
	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/udpwire"
	"github.com/jgoldverg/grover/internal/wire"
)

var ErrNotFound = errors.New("forward not found")

type Manager struct {
	ports   *dataport.Allocator
	buffers Buffers
	mu      sync.Mutex
	byID    map[string]*forward
}

// Buffers are the socket buffer sizes UDP forwards ask for (0 = the kernel's
// default). A relay passes every stream of a session through one socket each
// way, so the kernel's small default drops bursts that endpoints, which ask
// for large buffers, would have absorbed.
type Buffers struct{ Read, Write uint64 }

func NewManager(ports *dataport.Allocator, buffers Buffers) *Manager {
	return &Manager{ports: ports, buffers: buffers, byID: map[string]*forward{}}
}

func (b Buffers) apply(c *net.UDPConn) {
	if b.Read > 0 {
		_ = c.SetReadBuffer(int(b.Read))
	}
	if b.Write > 0 {
		_ = c.SetWriteBuffer(int(b.Write))
	}
}

type forward struct {
	pb     *pb.Forward
	lease  *dataport.Lease
	cancel context.CancelFunc
	// UDP with egress_from_receiver: the sending socket, bound from the data
	// port range so the receiver can reach it, and the secret a check-in from
	// the receiver must carry.
	egressLease *dataport.Lease
	secret      []byte
	buffers     Buffers

	mu      sync.Mutex
	state   pb.RuntimeState
	errText string

	bytesIn, bytesOut, packets, errors atomic.Uint64
	conns                              atomic.Int32
}

func (m *Manager) Create(req *pb.CreateForwardRequest) (*pb.Forward, error) {
	if req.GetDialSource() != nil {
		return m.createJoin(req)
	}
	egress := req.GetEgress()
	fromReceiver := req.GetEgressFromReceiver()
	if fromReceiver && req.GetProtocol() != pb.DataProtocol_DATA_PROTOCOL_UDP {
		return nil, errors.New("egress_from_receiver is only for udp (for tcp, let the receiver dial: connect_from=destination)")
	}
	if !fromReceiver && (egress.GetHost() == "" || egress.GetPort() == 0) {
		return nil, errors.New("egress host and port are required")
	}
	protocol := req.GetProtocol()
	var (
		lease *dataport.Lease
		err   error
	)
	switch protocol {
	case pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UNSPECIFIED:
		protocol = pb.DataProtocol_DATA_PROTOCOL_TCP
		lease, err = m.ports.AllocateTCP()
	case pb.DataProtocol_DATA_PROTOCOL_UDP:
		lease, err = m.ports.AllocateUDP()
	default:
		return nil, fmt.Errorf("unsupported protocol %s", protocol)
	}
	if err != nil {
		return nil, err
	}
	host, port := lease.Endpoint()
	var egressLease *dataport.Lease
	var secret []byte
	var checkIn *pb.DataEndpoint
	if fromReceiver {
		if egressLease, err = m.ports.AllocateUDP(); err != nil {
			_ = lease.Close()
			return nil, err
		}
		secret = wire.NewToken()
		h, p := egressLease.Endpoint()
		checkIn = &pb.DataEndpoint{Host: h, Port: p} // host is empty without data_advertise_host
	}
	ctx, cancel := context.WithCancel(context.Background())
	f := &forward{
		lease: lease, cancel: cancel, state: pb.RuntimeState_RUNTIME_STATE_RUNNING,
		egressLease: egressLease, secret: secret, buffers: m.buffers,
		pb: &pb.Forward{
			ForwardId:         uuid.NewString(),
			RouteId:           req.GetRouteId(),
			SessionId:         req.GetSessionId(),
			HopIndex:          req.GetHopIndex(),
			Protocol:          protocol,
			Ingress:           &pb.DataEndpoint{Host: host, Port: port},
			Egress:            proto.Clone(egress).(*pb.DataEndpoint),
			CreatedAtUnixNano: time.Now().UnixNano(),
			CheckIn:           checkIn,
			CheckInSecret:     secret,
		},
	}
	m.mu.Lock()
	m.byID[f.pb.ForwardId] = f
	m.mu.Unlock()
	if protocol == pb.DataProtocol_DATA_PROTOCOL_UDP {
		go f.runUDP(ctx)
	} else {
		go f.runTCP(ctx)
	}
	slog.Info("forward created", "forward_id", f.pb.ForwardId, "session_id", f.pb.SessionId, "hop", f.pb.HopIndex,
		"protocol", protocol.String(), "ingress", addr(f.pb.Ingress), "egress", addr(f.pb.Egress))
	return f.snapshot(), nil
}

func (m *Manager) Get(id string) (*pb.Forward, error) {
	m.mu.Lock()
	f := m.byID[id]
	m.mu.Unlock()
	if f == nil {
		return nil, fmt.Errorf("%q: %w", id, ErrNotFound)
	}
	return f.snapshot(), nil
}

func (m *Manager) List(routeID, sessionID string) []*pb.Forward {
	m.mu.Lock()
	var out []*pb.Forward
	for _, f := range m.byID {
		if (routeID == "" || f.pb.RouteId == routeID) && (sessionID == "" || f.pb.SessionId == sessionID) {
			out = append(out, f.snapshot())
		}
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAtUnixNano < out[j].CreatedAtUnixNano })
	return out
}

func (m *Manager) Delete(id string) error {
	m.mu.Lock()
	f := m.byID[id]
	delete(m.byID, id)
	m.mu.Unlock()
	if f == nil {
		return fmt.Errorf("%q: %w", id, ErrNotFound)
	}
	f.stop(pb.RuntimeState_RUNTIME_STATE_ABORTED, "")
	slog.Info("forward deleted", "forward_id", id)
	return nil
}

func (m *Manager) Close() {
	m.mu.Lock()
	all := m.byID
	m.byID = map[string]*forward{}
	m.mu.Unlock()
	for _, f := range all {
		f.stop(pb.RuntimeState_RUNTIME_STATE_ABORTED, "")
	}
}

func (f *forward) stop(state pb.RuntimeState, errText string) {
	f.mu.Lock()
	if f.state != pb.RuntimeState_RUNTIME_STATE_RUNNING {
		f.mu.Unlock()
		return
	}
	f.state, f.errText = state, errText
	f.mu.Unlock()
	f.cancel()
	_ = f.lease.Close()
	_ = f.egressLease.Close()
}

func (f *forward) snapshot() *pb.Forward {
	f.mu.Lock()
	state, errText := f.state, f.errText
	f.mu.Unlock()
	out := proto.Clone(f.pb).(*pb.Forward)
	out.State, out.Error = state, errText
	in, outB := f.bytesIn.Load(), f.bytesOut.Load()
	avg := 0.0
	if secs := time.Since(time.Unix(0, f.pb.CreatedAtUnixNano)).Seconds(); secs > 0 {
		avg = float64(in+outB) / secs
	}
	out.Stats = &pb.Stats{
		BytesIn: in, BytesOut: outB, Packets: f.packets.Load(), Errors: f.errors.Load(),
		ActiveConnections: uint32(f.conns.Load()), AverageBps: avg,
	}
	return out
}

func (f *forward) runTCP(ctx context.Context) {
	for {
		in, err := f.lease.TCP.Accept()
		if err != nil {
			if ctx.Err() == nil {
				f.stop(pb.RuntimeState_RUNTIME_STATE_FAILED, err.Error())
			}
			return
		}
		go f.pipeTCP(ctx, in)
	}
}

func (f *forward) pipeTCP(ctx context.Context, in net.Conn) {
	defer in.Close()
	d := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	out, err := d.DialContext(ctx, "tcp", addr(f.pb.Egress))
	if err != nil {
		f.errors.Add(1)
		slog.Warn("forward dial failed", "forward_id", f.pb.ForwardId, "egress", addr(f.pb.Egress), "error", err)
		return
	}
	defer out.Close()
	f.join(ctx, in, out)
}

// join copies between two connections until both directions end: in's bytes
// count as bytesIn, out's as bytesOut.
func (f *forward) join(ctx context.Context, in, out net.Conn) {
	f.conns.Add(1)
	defer f.conns.Add(-1)
	stop := context.AfterFunc(ctx, func() { _ = in.Close(); _ = out.Close() })
	defer stop()
	var wg sync.WaitGroup
	copyHalf := func(dst, src net.Conn, counter *atomic.Uint64) {
		defer wg.Done()
		if _, err := io.Copy(dst, &countReader{src, counter}); err != nil && ctx.Err() == nil {
			f.errors.Add(1)
		}
		if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}
	wg.Add(2)
	go copyHalf(out, in, &f.bytesIn)
	go copyHalf(in, out, &f.bytesOut)
	wg.Wait()
}

// createJoin makes a TCP forward that opens both of its connections: for a
// relay nobody can reach (behind NAT or a firewall), joining a source and a
// destination that both listen. It keeps `connections` pairs open.
func (m *Manager) createJoin(req *pb.CreateForwardRequest) (*pb.Forward, error) {
	src, dst := req.GetDialSource(), req.GetEgress()
	switch {
	case req.GetProtocol() == pb.DataProtocol_DATA_PROTOCOL_UDP:
		return nil, errors.New("a relay opens both connections only over tcp")
	case src.GetHost() == "" || src.GetPort() == 0 || dst.GetHost() == "" || dst.GetPort() == 0:
		return nil, errors.New("dial_source and egress host and port are required")
	case len(req.GetSourceToken()) != wire.TokenLen || len(req.GetEgressToken()) != wire.TokenLen:
		return nil, errors.New("source_token and egress_token are required")
	}
	n := int(req.GetConnections())
	if n <= 0 {
		n = defaultJoinConnections
	}
	ctx, cancel := context.WithCancel(context.Background())
	f := &forward{
		cancel: cancel, state: pb.RuntimeState_RUNTIME_STATE_RUNNING, buffers: m.buffers,
		pb: &pb.Forward{
			ForwardId: uuid.NewString(), RouteId: req.GetRouteId(), SessionId: req.GetSessionId(), HopIndex: req.GetHopIndex(),
			Protocol: pb.DataProtocol_DATA_PROTOCOL_TCP, Egress: proto.Clone(dst).(*pb.DataEndpoint),
			DialSource: proto.Clone(src).(*pb.DataEndpoint), CreatedAtUnixNano: time.Now().UnixNano(),
		},
	}
	m.mu.Lock()
	m.byID[f.pb.ForwardId] = f
	m.mu.Unlock()
	srcToken, dstToken := slices.Clone(req.GetSourceToken()), slices.Clone(req.GetEgressToken())
	for range n {
		go f.keepJoined(ctx, srcToken, dstToken)
	}
	slog.Info("forward created", "forward_id", f.pb.ForwardId, "session_id", f.pb.SessionId, "hop", f.pb.HopIndex,
		"protocol", "tcp", "dials_source", addr(src), "egress", addr(dst), "connections", n)
	return f.snapshot(), nil
}

// defaultJoinConnections matches what a dialing destination keeps open.
const defaultJoinConnections = 16

// keepJoined keeps one pair open: it dials the destination side, then the
// source side, authenticates to each as a dialing endpoint would, and joins
// them, again whenever the pair ends, until the forward is deleted. The
// destination side goes first, so a source that starts sending on its new
// connection at once always has somewhere to send to.
func (f *forward) keepJoined(ctx context.Context, srcToken, dstToken []byte) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		out, err := f.dialAuthenticated(ctx, f.pb.Egress, dstToken)
		if err == nil {
			var in net.Conn
			if in, err = f.dialAuthenticated(ctx, f.pb.DialSource, srcToken); err == nil {
				backoff = 100 * time.Millisecond
				f.join(ctx, in, out) // in: from the source, carrying the data
				_ = in.Close()
			}
			_ = out.Close()
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			f.errors.Add(1)
			slog.Debug("relay could not open a connection pair", "forward_id", f.pb.ForwardId, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// dialAuthenticated dials ep and presents token, as the endpoint at the far
// end expects from whoever dials it.
func (f *forward) dialAuthenticated(ctx context.Context, ep *pb.DataEndpoint, token []byte) (net.Conn, error) {
	d := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	c, err := d.DialContext(ctx, "tcp", addr(ep))
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if err = wire.WriteHello(c, token); err == nil {
		err = wire.ReadHelloStatus(c)
	}
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("%s: %w", addr(ep), err)
	}
	_ = c.SetDeadline(time.Time{})
	return c, nil
}

type udpKey struct{ session, stream uint32 }

func (f *forward) runUDP(ctx context.Context) {
	ingress := f.lease.UDP
	egress, err := f.openEgress()
	if err != nil {
		f.stop(pb.RuntimeState_RUNTIME_STATE_FAILED, err.Error())
		return
	}
	defer egress.close()
	stop := context.AfterFunc(ctx, egress.close)
	defer stop()
	f.buffers.apply(ingress)
	f.buffers.apply(egress.conn)

	// Where to send replies: each stream's sender, or the last sender for
	// packets without a key. Addresses are netip values (no allocation per
	// packet), and the map is written only when a stream's sender changes.
	var (
		mu      sync.RWMutex
		senders = map[udpKey]netip.AddrPort{}
		last    atomic.Pointer[netip.AddrPort]
	)
	go func() { // sender -> receiver
		buf := make([]byte, 64<<10)
		for {
			n, from, err := ingress.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if k, ok := ingressKey(buf[:n]); ok {
				mu.RLock()
				known, have := senders[k]
				mu.RUnlock()
				if !have || known != from {
					mu.Lock()
					senders[k] = from
					mu.Unlock()
				}
			}
			if l := last.Load(); l == nil || *l != from {
				last.Store(&from)
			}
			if err := egress.send(buf[:n]); err != nil {
				f.errors.Add(1)
				continue
			}
			f.bytesIn.Add(uint64(n))
			f.packets.Add(1)
		}
	}()
	buf := make([]byte, 64<<10)
	for { // receiver -> sender
		n, err := egress.recv(buf)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				f.errors.Add(1)
				continue // e.g. ICMP unreachable while the receiver restarts
			}
			return
		}
		k, keyed := egressKey(buf[:n])
		var to netip.AddrPort
		if l := last.Load(); l != nil {
			to = *l
		}
		if keyed {
			mu.RLock()
			if a, ok := senders[k]; ok {
				to = a
			}
			mu.RUnlock()
		}
		if kind, _, ok := wire.PeekUDPControl(buf[:n]); ok && (kind == wire.UDPDone || kind == wire.UDPError) {
			mu.Lock()
			for key := range senders { // a resent START registers the sender again
				if key.session == k.session {
					delete(senders, key)
				}
			}
			mu.Unlock()
		}
		if !to.IsValid() {
			continue
		}
		if _, err := ingress.WriteToUDPAddrPort(buf[:n], to); err != nil {
			f.errors.Add(1)
			continue
		}
		f.bytesOut.Add(uint64(n))
		f.packets.Add(1)
	}
}

// udpEgress is a forward's sending socket: connected to a fixed next hop, or,
// when the next hop cannot be reached first, waiting for that hop to check in.
type udpEgress struct {
	conn   *net.UDPConn
	fixed  bool
	secret []byte
	peer   atomic.Pointer[netip.AddrPort] // learned from check-ins
	f      *forward
}

var errNoCheckIn = errors.New("the receiver has not checked in yet")

func (f *forward) openEgress() (*udpEgress, error) {
	if f.egressLease != nil {
		return &udpEgress{conn: f.egressLease.UDP, secret: f.secret, f: f}, nil
	}
	egressAddr, err := net.ResolveUDPAddr("udp", addr(f.pb.Egress))
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, egressAddr)
	if err != nil {
		return nil, err
	}
	return &udpEgress{conn: conn, fixed: true, f: f}, nil
}

func (e *udpEgress) close() { _ = e.conn.Close() }

func (e *udpEgress) send(p []byte) error {
	if e.fixed {
		_, err := e.conn.Write(p)
		return err
	}
	peer := e.peer.Load()
	if peer == nil {
		return errNoCheckIn // the end-to-end probe retries until the receiver checks in
	}
	_, err := e.conn.WriteToUDPAddrPort(p, *peer)
	return err
}

// recv returns the next packet from the next hop. With a learned peer, a
// check-in carrying the secret sets (or moves) the peer and is not returned;
// a wrong check-in, and anything from another address, is dropped.
func (e *udpEgress) recv(buf []byte) (int, error) {
	if e.fixed {
		return e.conn.Read(buf)
	}
	for {
		n, from, err := e.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			return 0, err
		}
		if kind, _, ok := wire.PeekUDPControl(buf[:n]); ok && kind == wire.UDPCheckIn {
			secret, ok := wire.DecodeUDPCheckIn(buf[:n])
			if !ok || !wire.TokenEqual(secret, e.secret) {
				e.f.errors.Add(1)
				continue
			}
			if old := e.peer.Load(); old == nil || *old != from {
				e.peer.Store(&from)
				slog.Info("receiver checked in", "forward_id", e.f.pb.ForwardId, "session_id", e.f.pb.SessionId, "from", from.String())
			}
			continue
		}
		if peer := e.peer.Load(); peer == nil || *peer != from {
			continue
		}
		return n, nil
	}
}

// ingressKey identifies sender->receiver packets: data packets by
// (session, stream), START packets by (session, 0).
func ingressKey(p []byte) (udpKey, bool) {
	if len(p) >= udpwire.DataHeaderLen && udpwire.IsDataPacket(p) {
		return udpKey{binary.BigEndian.Uint32(p[2:6]), binary.BigEndian.Uint32(p[6:10])}, true
	}
	if k, ok := wire.RoutingKey(p, true); ok {
		return udpKey{k, 0}, true
	}
	return udpKey{}, false
}

// egressKey identifies receiver->sender packets: status packets go to the
// stream's socket, control replies to the START sender.
func egressKey(p []byte) (udpKey, bool) {
	if len(p) >= udpwire.StatusHeaderLen && udpwire.IsStatusPacket(p) {
		return udpKey{binary.BigEndian.Uint32(p[2:6]), binary.BigEndian.Uint32(p[6:10])}, true
	}
	if k, ok := wire.RoutingKey(p, false); ok {
		return udpKey{k, 0}, true
	}
	return udpKey{}, false
}

type countReader struct {
	r io.Reader
	n *atomic.Uint64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(uint64(n))
	return n, err
}

func addr(ep *pb.DataEndpoint) string {
	return net.JoinHostPort(ep.GetHost(), fmt.Sprint(ep.GetPort()))
}
