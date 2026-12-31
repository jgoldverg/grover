package transfer

// NAT traversal for UDP sessions ("punched" sessions; docs/architecture.md,
// "Punched sessions"). A NAT or stateful firewall lets a packet in only on a
// socket that has sent to its source before. So both ends send first:
//
//   - the destination learns its data port's public address from STUN and,
//     once told the source's addresses, sends PUNCH packets from that port;
//   - the source opens sockets for the session, learns each one's public
//     address from STUN, and connects them to the destination's public
//     address. Files borrow these sockets instead of dialing.
//
// At prepare the CLI carries the addresses. When a job needs more sockets
// later (StartJob, TuneJob), the source opens them and asks the destination to
// punch them with PUNCH_REQ, sent over the session's control socket: one
// socket punched at prepare that files never borrow, so it is free even while
// every other socket carries data.
//
// PING/PONG proves each socket's path (and the token: only a Grover endpoint
// holding it answers), keeps the NAT entries alive, and notices when the path
// is lost (an address changed, a node restarted).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/jgoldverg/grover/internal/dataport"
	"github.com/jgoldverg/grover/internal/stun"
	"github.com/jgoldverg/grover/internal/wire"
)

const (
	stunTimeout       = 5 * time.Second
	stunParallel      = 16 // STUN queries in flight while opening punched sockets
	punchEvery        = 100 * time.Millisecond
	punchFor          = 10 * time.Second // the destination's PUNCH burst
	pingEvery         = 250 * time.Millisecond
	punchProbeTimeout = 5 * time.Second
	keepaliveEvery    = 15 * time.Second
	keepaliveTimeout  = 2 * time.Second
	keepaliveLostRuns = 3 // failed keepalive rounds in a row before the path counts as lost
	growTimeout       = 20 * time.Second

	// maxPunchSockets bounds a punched session's data sockets (a job needs
	// concurrency x parallelism of them).
	maxPunchSockets = 1024
)

// ---------------------------------------------------------------- destination

// discover asks each STUN server, from the data port, what address it sees.
// Replies reach a reader goroutine (any socket of the port's group), which
// hands them to e.stun. mapping_varies is true when servers disagree.
func (e *udpEndpoint) discover(ctx context.Context, servers []string) (netip.AddrPort, bool, error) {
	if len(servers) == 0 {
		return netip.AddrPort{}, false, errNoSTUN
	}
	var seen []netip.AddrPort
	var errs []error
	for _, server := range servers {
		addr, err := e.askSTUN(ctx, server)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		seen = append(seen, addr)
	}
	if len(seen) == 0 {
		return netip.AddrPort{}, false, fmt.Errorf("no STUN server answered: %w", errors.Join(errs...))
	}
	for _, err := range errs {
		slog.Warn("stun server did not answer", "error", err)
	}
	return seen[0], differ(seen), nil
}

func (e *udpEndpoint) askSTUN(ctx context.Context, server string) (netip.AddrPort, error) {
	raddr, err := net.ResolveUDPAddr("udp4", server)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("stun %s: %w", server, err)
	}
	ctx, cancel := context.WithTimeout(ctx, stunTimeout)
	defer cancel()
	tx := stun.NewTxID()
	got := e.stun.Expect(tx)
	defer e.stun.Forget(tx)
	tick := time.NewTicker(pingEvery)
	defer tick.Stop()
	for {
		if _, err := e.conn.WriteToUDP(stun.Request(tx), raddr); err != nil {
			return netip.AddrPort{}, fmt.Errorf("stun %s: %w", server, err)
		}
		select {
		case addr := <-got:
			return addr, nil
		case <-ctx.Done():
			return netip.AddrPort{}, fmt.Errorf("stun %s: no answer within %s", server, stunTimeout)
		case <-tick.C:
		}
	}
}

// punch sends PUNCH from the data port to every peer for punchFor, so each
// peer's packets find an open entry in this side's NAT/firewall. It returns
// after the first round; the rest runs in the background until ctx ends.
func (e *udpEndpoint) punch(ctx context.Context, peers []*net.UDPAddr) {
	pkt := wire.EncodeUDPControl(wire.UDPPunch, 0, "")
	send := func() {
		for _, p := range peers {
			_, _ = e.conn.WriteToUDP(pkt, p)
		}
	}
	send()
	go func() {
		ctx, cancel := context.WithTimeout(ctx, punchFor)
		defer cancel()
		tick := time.NewTicker(punchEvery)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				send()
			}
		}
	}()
}

const (
	checkInFast      = 200 * time.Millisecond // until the relay has surely seen one
	checkInFastFor   = 3 * time.Second
	checkInKeepalive = 15 * time.Second
)

// checkIn sends check-in packets with secret from the data port to a relay,
// often at first and then every 15 s until ctx ends. The relay sends this
// session's data to wherever they come from, and the packets keep the
// firewall/NAT entry for that address open.
func (e *udpEndpoint) checkIn(ctx context.Context, relay *net.UDPAddr, secret []byte) error {
	pkt, err := wire.EncodeUDPCheckIn(secret)
	if err != nil {
		return err
	}
	_, _ = e.conn.WriteToUDP(pkt, relay)
	go func() {
		started := time.Now()
		for {
			wait := checkInKeepalive
			if time.Since(started) < checkInFastFor {
				wait = checkInFast
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
				_, _ = e.conn.WriteToUDP(pkt, relay)
			}
		}
	}()
	return nil
}

// handleNAT answers the NAT traversal control packets that reach the data
// port: PING with this endpoint's token gets a PONG, PUNCH_REQ with it makes
// the port punch toward the listed addresses (then PUNCHED), and everything
// else is dropped.
func (e *udpEndpoint) handleNAT(p []byte, addr *net.UDPAddr) {
	kind, _, _ := wire.PeekUDPControl(p)
	switch kind {
	case wire.UDPPing:
		if key, token, ok := wire.DecodeUDPPing(p); ok && wire.TokenEqual(token, e.token) {
			e.reply(wire.UDPPong, key, "", addr)
		}
	case wire.UDPPunchReq:
		key, token, addrs, ok := wire.DecodeUDPPunchReq(p)
		if !ok || !wire.TokenEqual(token, e.token) {
			return
		}
		peers := make([]*net.UDPAddr, len(addrs))
		for i, a := range addrs {
			peers[i] = net.UDPAddrFromAddrPort(a)
		}
		e.punch(e.ctx, peers) // a resent request punches again; that is harmless
		e.reply(wire.UDPPunched, key, "", addr)
	}
}

// ---------------------------------------------------------------- source

// punchedSockets are a punched session's sockets on the source: one control
// socket, and data sockets that files borrow, one per stream.
type punchedSockets struct {
	peer    *net.UDPAddr // the destination's public data address
	token   []byte
	servers []string
	ports   *dataport.Allocator
	varies  bool
	every   time.Duration // keepalive interval

	ctrl   *dataport.Lease
	ctrlMu sync.Mutex // one reader at a time on ctrl: keepalive or growth

	free chan int // indexes of idle data sockets; capacity maxPunchSockets

	mu     sync.Mutex
	data   []*dataport.Lease
	public []netip.AddrPort // ctrl's first, then each data socket's
	lost   error
	missed int

	growMu   sync.Mutex // one growth at a time
	onPublic func([]netip.AddrPort)
	cancel   context.CancelFunc
}

var errNoSTUN = errors.New("no STUN servers configured on this node (stun_servers is empty), so NAT traversal is off")

// openPunchedSockets opens the control socket and n data sockets, learns their
// public addresses (the control socket asks every server, to notice symmetric
// NAT), and connects them to peer on the same local ports. The destination
// punches them when the CLI passes it their addresses.
func openPunchedSockets(ports *dataport.Allocator, servers []string, peer *net.UDPAddr, token []byte, n int) (_ *punchedSockets, err error) {
	if _, reachable := advertisedIPv4(ports); !reachable && len(servers) == 0 {
		return nil, errNoSTUN
	}
	ps := &punchedSockets{peer: peer, token: token, servers: servers, ports: ports, every: keepaliveEvery,
		free: make(chan int, maxPunchSockets)}
	leases, public, varies, err := ps.open(n+1, true)
	if err != nil {
		return nil, err
	}
	ps.ctrl, ps.data, ps.public, ps.varies = leases[0], leases[1:], ps.withAdvertised(leases, public), varies
	for i := range ps.data {
		ps.free <- i
	}
	return ps, nil
}

// advertisedIPv4 is the node's data_advertise_host, which is set only where
// the node can be reached at it (a public IP or a 1:1 NAT such as a floating
// IP), so peers can send to it first.
func advertisedIPv4(ports *dataport.Allocator) (netip.Addr, bool) {
	host, err := netip.ParseAddr(ports.AdvertiseHost())
	return host, err == nil && host.Is4()
}

// open binds n sockets, finds the address the destination should send to for
// each, and connects them to the destination.
//
// A node that can be reached at its advertised address needs no STUN: the
// destination simply sends first, to advertised-address:local-port, and this
// socket's replies leave through the entry that creates. Only a node that
// cannot be reached asks STUN (from each socket) where its packets appear; with
// all set, the first socket asks every server and varies reports whether they
// disagreed.
func (ps *punchedSockets) open(n int, all bool) (leases []*dataport.Lease, public []netip.AddrPort, varies bool, err error) {
	defer func() {
		if err != nil {
			for _, l := range leases {
				_ = l.Close()
			}
		}
	}()
	for range n {
		l, err := ps.ports.AllocateUDP()
		if err != nil {
			return leases, nil, false, err
		}
		leases = append(leases, l)
	}
	if host, ok := advertisedIPv4(ps.ports); ok {
		public = make([]netip.AddrPort, n)
		for i, l := range leases {
			public[i] = netip.AddrPortFrom(host, uint16(l.Port))
			if err := l.ConnectUDP(ps.peer); err != nil {
				return leases, nil, false, err
			}
		}
		return leases, public, false, nil
	}
	public = make([]netip.AddrPort, n)
	ctx, cancel := context.WithTimeout(context.Background(), stunTimeout+time.Second)
	defer cancel()
	sem := make(chan struct{}, stunParallel)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, l := range leases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			ask := ps.servers[:1]
			if all && i == 0 {
				ask = ps.servers
			}
			var seen []netip.AddrPort
			for _, s := range ask {
				addr, err := stun.Query(ctx, l.UDP, s)
				if err != nil {
					errs[i] = err
					continue
				}
				seen = append(seen, addr)
			}
			if len(seen) == 0 {
				return
			}
			errs[i], public[i] = nil, seen[0]
			if all && i == 0 {
				varies = len(seen) > 1 && differ(seen)
			}
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return leases, nil, false, fmt.Errorf("learn public addresses: %w", err)
	}
	for _, l := range leases {
		if err := l.ConnectUDP(ps.peer); err != nil {
			return leases, nil, false, err
		}
	}
	return leases, public, varies, nil
}

// size is the number of data sockets.
func (ps *punchedSockets) size() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.data)
}

// withAdvertised adds, for each socket, the node's advertised address with
// the socket's local port, unless already listed. open already uses only
// those when the node has an advertised address; this keeps growth and the
// initial set consistent.
func (ps *punchedSockets) withAdvertised(leases []*dataport.Lease, public []netip.AddrPort) []netip.AddrPort {
	out := append([]netip.AddrPort(nil), public...)
	host, err := netip.ParseAddr(ps.ports.AdvertiseHost())
	if err != nil || !host.Is4() {
		return out
	}
	for _, l := range leases {
		if a := netip.AddrPortFrom(host, uint16(l.Port)); !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	return out
}

func (ps *punchedSockets) publicAddrs() []netip.AddrPort {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return append([]netip.AddrPort(nil), ps.public...)
}

// ensure grows the data sockets to at least need: it opens the missing ones,
// asks the destination over the control socket to punch them (PUNCH_REQ,
// answered with PUNCHED), and waits until each gets a PONG. Files keep using
// the existing sockets meanwhile.
func (ps *punchedSockets) ensure(ctx context.Context, need int) error {
	if need > maxPunchSockets {
		return fmt.Errorf("%w: concurrency x parallelism = %d, but a punched session has at most %d sockets", ErrInvalid, need, maxPunchSockets)
	}
	ps.growMu.Lock()
	defer ps.growMu.Unlock()
	have := ps.size()
	if have >= need {
		return nil
	}
	if err := ps.err(); err != nil {
		return err
	}
	leases, public, _, err := ps.open(need-have, false)
	if err != nil {
		return fmt.Errorf("open %d more punched sockets: %w", need-have, err)
	}
	public = ps.withAdvertised(leases, public)
	fail := func(err error) error {
		for _, l := range leases {
			_ = l.Close()
		}
		return fmt.Errorf("punch %d more sockets: %w", len(leases), err)
	}
	// The destination punches first; only then do the new sockets send (their
	// PINGs below). A socket sending first would, behind a NAT that picks a
	// new port per destination (Chameleon's floating IPs), create an entry
	// that the destination's punch to advertised-address:local-port then
	// collides with and is dropped.
	for start := 0; start < len(public); start += wire.MaxPunchAddrs {
		if err := ps.requestPunch(ctx, public[start:min(start+wire.MaxPunchAddrs, len(public))]); err != nil {
			return fail(err)
		}
	}
	conns := make([]*net.UDPConn, len(leases))
	for i, l := range leases {
		conns[i] = l.UDP
	}
	if err := ps.pingAll(ctx, conns, punchProbeTimeout); err != nil {
		return fail(err)
	}
	ps.mu.Lock()
	first := len(ps.data)
	ps.data = append(ps.data, leases...)
	ps.public = append(ps.public, public...)
	all := append([]netip.AddrPort(nil), ps.public...)
	ps.mu.Unlock()
	for i := range leases {
		ps.free <- first + i
	}
	if ps.onPublic != nil {
		ps.onPublic(all)
	}
	slog.Info("punched more sockets", "peer", ps.peer.String(), "added", len(leases), "sockets", first+len(leases))
	return nil
}

// requestPunch sends PUNCH_REQ on the control socket until PUNCHED arrives.
func (ps *punchedSockets) requestPunch(ctx context.Context, addrs []netip.AddrPort) error {
	key := randomSessionKey()
	req, err := wire.EncodeUDPPunchReq(key, ps.token, addrs)
	if err != nil {
		return err
	}
	ps.ctrlMu.Lock()
	defer ps.ctrlMu.Unlock()
	if err := exchange(ctx, ps.ctrl.UDP, req, key, wire.UDPPunched, punchProbeTimeout); err != nil {
		return fmt.Errorf("punch request to %s: %w", ps.peer, err)
	}
	return nil
}

// take borrows n data sockets, waiting for other files to return theirs.
func (ps *punchedSockets) take(ctx context.Context, n int) ([]*net.UDPConn, func(), error) {
	if size := ps.size(); n > size {
		return nil, nil, fmt.Errorf("%w: a file needs %d sockets but the punched session has %d", ErrInvalid, n, size)
	}
	idx := make([]int, 0, n)
	release := func() {
		for _, i := range idx {
			ps.free <- i
		}
	}
	for len(idx) < n {
		if err := ps.err(); err != nil {
			release()
			return nil, nil, err
		}
		select {
		case i := <-ps.free:
			idx = append(idx, i)
		case <-ctx.Done():
			release()
			return nil, nil, ctx.Err()
		}
	}
	ps.mu.Lock()
	conns := make([]*net.UDPConn, n)
	for k, i := range idx {
		conns[k] = ps.data[i].UDP
	}
	ps.mu.Unlock()
	return conns, release, nil
}

func (ps *punchedSockets) err() error {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.lost
}

// probe checks that the control socket and every data socket get a PONG from
// the destination. It waits for all data sockets to be idle.
func (ps *punchedSockets) probe(ctx context.Context, timeout time.Duration) error {
	if err := ps.err(); err != nil {
		return err
	}
	conns, release, err := ps.take(ctx, ps.size())
	if err != nil {
		return err
	}
	defer release()
	ps.ctrlMu.Lock()
	defer ps.ctrlMu.Unlock()
	return ps.pingAll(ctx, append(conns, ps.ctrl.UDP), timeout)
}

func (ps *punchedSockets) pingAll(ctx context.Context, conns []*net.UDPConn, timeout time.Duration) error {
	errs := make([]error, len(conns))
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = pingUntilPong(ctx, c, ps.token, timeout)
		}()
	}
	wg.Wait()
	failed := 0
	var first error
	for _, err := range errs {
		if err != nil {
			failed++
			if first == nil {
				first = err
			}
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d punched sockets get no answer from %s: %w", failed, len(conns), ps.peer, first)
	}
	return nil
}

// keepalive keeps the NAT entries alive and notices a lost path. Each round
// PINGs from every socket; the control socket, which files never use, waits
// for its PONG, so a lost path is noticed during jobs too. After
// keepaliveLostRuns rounds without one the sockets refuse new files.
func (ps *punchedSockets) keepalive(ctx context.Context) {
	tick := time.NewTicker(ps.every)
	defer tick.Stop()
	blind, _ := wire.EncodeUDPPing(0, ps.token)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		ps.mu.Lock()
		data := append([]*dataport.Lease(nil), ps.data...)
		ps.mu.Unlock()
		for _, l := range data {
			_, _ = l.UDP.Write(blind) // the PONG lands in the socket and is skipped by its reader
		}
		ps.ctrlMu.Lock()
		err := pingUntilPong(ctx, ps.ctrl.UDP, ps.token, keepaliveTimeout)
		ps.ctrlMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		ps.mu.Lock()
		if err == nil {
			ps.missed = 0
		} else if ps.missed++; ps.missed >= keepaliveLostRuns && ps.lost == nil {
			ps.lost = fmt.Errorf("punched path to %s lost (no keepalive answers for %s; an address may have changed): %w",
				ps.peer, time.Duration(keepaliveLostRuns)*ps.every, err)
			slog.Warn("punched path lost", "peer", ps.peer.String(), "error", err)
		}
		ps.mu.Unlock()
	}
}

func (ps *punchedSockets) close() {
	if ps.cancel != nil {
		ps.cancel()
	}
	_ = ps.ctrl.Close()
	ps.mu.Lock()
	defer ps.mu.Unlock()
	for _, l := range ps.data {
		_ = l.Close()
	}
}

// pingUntilPong sends a PING from a connected socket every pingEvery until the
// PONG for it arrives.
func pingUntilPong(ctx context.Context, conn *net.UDPConn, token []byte, timeout time.Duration) error {
	key := randomSessionKey()
	pkt, err := wire.EncodeUDPPing(key, token)
	if err != nil {
		return err
	}
	return exchange(ctx, conn, pkt, key, wire.UDPPong, timeout)
}

// exchange sends pkt from a connected socket every pingEvery until a control
// packet of kind want with key arrives. ICMP errors for early packets
// (ECONNREFUSED while the far side is not yet open) are expected and ignored.
func exchange(ctx context.Context, conn *net.UDPConn, pkt []byte, key uint32, want byte, timeout time.Duration) error {
	defer conn.SetReadDeadline(time.Time{}) //nolint:errcheck
	deadline := time.Now().Add(timeout)
	buf := make([]byte, 64)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := conn.Write(pkt); err != nil && !errors.Is(err, syscall.ECONNREFUSED) {
			return err
		}
		next := time.Now().Add(pingEvery)
		if next.After(deadline) {
			next = deadline
		}
		for {
			_ = conn.SetReadDeadline(next)
			n, err := conn.Read(buf)
			if err != nil {
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					break
				}
				if errors.Is(err, syscall.ECONNREFUSED) {
					continue
				}
				return err
			}
			if kind, k, ok := wire.PeekUDPControl(buf[:n]); ok && kind == want && k == key {
				return nil
			}
		}
	}
	return fmt.Errorf("no answer from %s within %s", conn.RemoteAddr(), timeout)
}

func differ(seen []netip.AddrPort) bool {
	for _, a := range seen[1:] {
		if a != seen[0] {
			return true
		}
	}
	return false
}
