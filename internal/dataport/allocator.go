// Package dataport hands out TCP listeners and UDP sockets for the data plane.
// Leases come from [min,max] when a range is configured (so firewalls can be
// opened for a known range), otherwise from OS ephemeral ports. It has no job
// or file semantics; transfer endpoints and relay forwards both use it.
package dataport

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync"

	"github.com/jgoldverg/grover/internal/config"
)

// Options configures an Allocator.
type Options struct {
	BindHost      string // local address to bind, e.g. 0.0.0.0
	AdvertiseHost string // fixed address peers must dial; empty = chosen per hop
	MinPort       int    // 0,0 means OS ephemeral ports
	MaxPort       int
}

type Allocator struct {
	opts  Options
	mu    sync.Mutex
	inUse map[int]struct{}
	mtus  map[netip.Addr]int // local address -> its interface's MTU, read at New
	ifs   []string           // "name=mtu" per interface, for logs
}

// Lease is one bound port. Exactly one of TCP or UDP is set.
type Lease struct {
	AdvertiseHost string
	Port          int
	TCP           *net.TCPListener
	UDP           *net.UDPConn
	// Readers are the UDP sockets sharing Port (UDP is Readers[0]); see
	// AllocateUDPShared.
	Readers []*net.UDPConn

	alloc *Allocator
	once  sync.Once
}

func New(opts Options) (*Allocator, error) {
	if opts.BindHost == "" {
		opts.BindHost = "0.0.0.0"
	}
	if err := config.ValidatePortRange(opts.MinPort, opts.MaxPort); err != nil {
		return nil, err
	}
	a := &Allocator{opts: opts, inUse: make(map[int]struct{}), mtus: map[netip.Addr]int{}}
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("list interfaces: %w", err)
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil || len(addrs) == 0 {
			continue
		}
		a.ifs = append(a.ifs, fmt.Sprintf("%s=%d", iface.Name, iface.MTU))
		for _, addr := range addrs {
			if p, err := netip.ParsePrefix(addr.String()); err == nil {
				a.mtus[p.Addr()] = iface.MTU
			}
		}
	}
	return a, nil
}

// MTU is the MTU of the interface that has local address addr, as it was when
// the allocator was created (groverd start). A connected socket's local
// address names the interface its packets leave from.
func (a *Allocator) MTU(addr netip.Addr) (int, bool) {
	mtu, ok := a.mtus[addr.Unmap()]
	return mtu, ok
}

// InterfaceMTUs lists the up interfaces with addresses as "name=mtu".
func (a *Allocator) InterfaceMTUs() []string { return a.ifs }

func (a *Allocator) AllocateTCP() (*Lease, error) {
	return a.allocate("tcp", func(port int) (*Lease, error) {
		ln, err := net.Listen("tcp", net.JoinHostPort(a.opts.BindHost, strconv.Itoa(port)))
		if err != nil {
			return nil, err
		}
		tcp := ln.(*net.TCPListener)
		return &Lease{TCP: tcp, Port: tcp.Addr().(*net.TCPAddr).Port}, nil
	})
}

func (a *Allocator) AllocateUDP() (*Lease, error) {
	return a.allocate("udp", func(port int) (*Lease, error) {
		addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(a.opts.BindHost, strconv.Itoa(port)))
		if err != nil {
			return nil, err
		}
		conn, err := net.ListenUDP("udp", addr)
		if err != nil {
			return nil, err
		}
		return &Lease{UDP: conn, Readers: []*net.UDPConn{conn}, Port: conn.LocalAddr().(*net.UDPAddr).Port}, nil
	})
}

// AllocateUDPShared binds up to n UDP sockets to one port with SO_REUSEPORT,
// so the kernel spreads incoming flows across them and each can have its own
// reader. It binds one socket where that is not safe or useful: off Linux
// (no flow spreading), and without a port range, because an OS-chosen port
// may already belong to another reuse-port group of the same user, which
// would then share its packets.
func (a *Allocator) AllocateUDPShared(n int) (*Lease, error) {
	if n <= 1 || !reusePortSpreads || a.opts.MinPort == 0 {
		return a.AllocateUDP()
	}
	return a.allocate("udp", func(port int) (*Lease, error) {
		conns, err := listenReusePort(net.JoinHostPort(a.opts.BindHost, strconv.Itoa(port)), n)
		if err != nil {
			return nil, err
		}
		return &Lease{UDP: conns[0], Readers: conns, Port: port}, nil
	})
}

func (a *Allocator) allocate(network string, bind func(port int) (*Lease, error)) (*Lease, error) {
	finish := func(l *Lease) *Lease {
		l.AdvertiseHost = a.opts.AdvertiseHost
		l.alloc = a
		return l
	}
	if a.opts.MinPort == 0 {
		l, err := bind(0)
		if err != nil {
			return nil, fmt.Errorf("bind %s data port: %w", network, err)
		}
		return finish(l), nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for port := a.opts.MinPort; port <= a.opts.MaxPort; port++ {
		if _, busy := a.inUse[port]; busy {
			continue
		}
		l, err := bind(port)
		if err != nil {
			continue // in use by another process
		}
		a.inUse[port] = struct{}{}
		return finish(l), nil
	}
	return nil, fmt.Errorf("no free %s data ports in range %d-%d", network, a.opts.MinPort, a.opts.MaxPort)
}

// Prefixes lists the addresses (CIDR) that sockets from this allocator are
// reachable on: every up, non-loopback, non-link-local interface address
// compatible with the bind host.
func (a *Allocator) Prefixes() ([]string, error) {
	bind, err := netip.ParseAddr(a.opts.BindHost)
	if err != nil {
		return nil, fmt.Errorf("data bind host %q is not an IP address", a.opts.BindHost)
	}
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue // the interface went away
		}
		for _, addr := range addrs {
			p, err := netip.ParsePrefix(addr.String())
			if err == nil && usable(bind, p.Addr()) {
				out = append(out, p.String())
			}
		}
	}
	return out, nil
}

func usable(bind, ip netip.Addr) bool {
	switch {
	case ip.IsLoopback() || ip.IsLinkLocalUnicast():
		return false
	case !bind.IsUnspecified():
		return ip == bind
	default:
		return bind.Is6() || ip.Is4() // 0.0.0.0 accepts IPv4 only
	}
}

// AdvertiseHost is the configured override, or empty.
func (a *Allocator) AdvertiseHost() string { return a.opts.AdvertiseHost }

// Endpoint returns the advertised host and port.
func (l *Lease) Endpoint() (string, uint32) { return l.AdvertiseHost, uint32(l.Port) }

// ConnectUDP replaces a single unconnected UDP socket with one bound to the
// same local address and connected to raddr. The port stays leased throughout.
// A NAT keys its mapping on the local address and port, not on the socket, so
// the new socket keeps the public address the old one was seen from (for
// example by STUN, which a connected socket could not have asked).
func (l *Lease) ConnectUDP(raddr *net.UDPAddr) error {
	if l.UDP == nil || len(l.Readers) > 1 {
		return errors.New("connect: lease is not a single UDP socket")
	}
	laddr := l.UDP.LocalAddr().(*net.UDPAddr)
	if err := l.UDP.Close(); err != nil {
		return err
	}
	conn, err := net.DialUDP("udp", &net.UDPAddr{IP: laddr.IP, Port: laddr.Port}, raddr)
	if err != nil {
		return fmt.Errorf("rebind %s to connect to %s: %w", laddr, raddr, err)
	}
	l.UDP, l.Readers = conn, []*net.UDPConn{conn}
	return nil
}

// Close releases the socket and its port. Safe to call more than once.
func (l *Lease) Close() error {
	if l == nil {
		return nil
	}
	var err error
	l.once.Do(func() {
		if l.TCP != nil {
			err = l.TCP.Close()
		}
		for _, c := range l.Readers {
			if cerr := c.Close(); cerr != nil && err == nil {
				err = cerr
			}
		}
		if l.UDP != nil && len(l.Readers) == 0 {
			err = l.UDP.Close()
		}
		if a := l.alloc; a != nil && a.opts.MinPort != 0 {
			a.mu.Lock()
			delete(a.inUse, l.Port)
			a.mu.Unlock()
		}
	})
	return err
}
