package server

import (
	"context"
	"net"
	"net/netip"
	"time"

	"github.com/jgoldverg/grover/internal/nodeinfo"
	"github.com/jgoldverg/grover/internal/pb"
)

// status is the cheap answer to "is this node up, and what does it run".
func (s *Server) status() *pb.NodeStatus {
	running := uint32(0)
	for _, j := range s.Transfers.ListJobs("") {
		if j.GetState() == pb.RuntimeState_RUNTIME_STATE_RUNNING {
			running++
		}
	}
	return &pb.NodeStatus{
		Hostname: s.host.Hostname, Build: s.build, StartedAtUnixNano: s.started.UnixNano(),
		RunningJobs: running, Sessions: uint32(len(s.Sessions.List(""))),
	}
}

// describe gathers everything about the node. Host facts were read at start;
// the rest costs one file, sysctl, statfs, or socket each.
func (s *Server) describe(ctx context.Context) *pb.NodeDescription {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	d := &pb.NodeDescription{
		Status: s.status(), Os: s.host.OS, Kernel: s.host.Kernel, Virtualization: s.host.Virtualization,
		CpuModel: s.host.CPUModel, CpuCores: s.host.CPUCores, CpuThreads: s.host.CPUThreads,
		TuningDefaults: s.cfg.Tuning.PB(),
		DataPlane: &pb.NodeDataPlane{
			BindHost: s.cfg.DataBindHost, AdvertiseHost: s.cfg.DataAdvertiseHost,
			PortMin: uint32(s.cfg.DataPortMin), PortMax: uint32(s.cfg.DataPortMax), StunServers: s.cfg.StunServers,
		},
		Energy: &pb.NodeEnergy{Monitoring: s.monitor != nil},
	}
	d.MemoryTotalBytes, d.MemoryAvailableBytes, _ = nodeinfo.Memory(ctx)
	for _, f := range []struct{ role, path string }{
		{"config", s.cfg.Path}, {"job logs", s.cfg.JobLogDir}, {"routes", s.cfg.RouteStoreFile},
	} {
		d.Folders = append(d.Folders, nodeinfo.Folder(ctx, f.role, f.path))
	}
	// Interfaces that can carry data: up, not loopback, with an address that
	// is not link-local (which hides macOS's many utun/awdl interfaces).
	if ifaces, err := net.Interfaces(); err == nil {
		for _, iface := range ifaces {
			addrs, err := iface.Addrs()
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 || err != nil {
				continue
			}
			ni := &pb.NodeInterface{Name: iface.Name, Mtu: uint32(iface.MTU), SpeedMbps: nodeinfo.LinkSpeed(iface.Name)}
			for _, a := range addrs {
				if p, err := netip.ParsePrefix(a.String()); err == nil && !p.Addr().IsLinkLocalUnicast() {
					ni.Addresses = append(ni.Addresses, a.String())
				}
			}
			if len(ni.Addresses) > 0 {
				d.Interfaces = append(d.Interfaces, ni)
			}
		}
	}
	b := &pb.NodeBuffers{
		UdpReadWantedBytes: s.cfg.Tuning.UDPSocketRead, UdpWriteWantedBytes: s.cfg.Tuning.UDPSocketWrite,
		Kernel: nodeinfo.KernelBuffers(),
	}
	b.UdpReadGrantedBytes, b.UdpWriteGrantedBytes, _ = nodeinfo.GrantedUDP(b.UdpReadWantedBytes, b.UdpWriteWantedBytes)
	d.Buffers = b
	for _, dom := range s.monitor.Domains() {
		d.Energy.Domains = append(d.Energy.Domains, dom.Name)
	}
	return d
}

// health marks a session FAILED when the data path it relies on is known to
// be gone: today, a punched path whose keepalives went unanswered.
func (s *Server) health(sess *pb.RouteSession) {
	id := sess.GetSource().GetEndpointId()
	if id == "" || sess.GetConnectFrom() != pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE {
		return
	}
	if err := s.Transfers.PunchedHealth(id); err != nil {
		sess.State, sess.Error = pb.RuntimeState_RUNTIME_STATE_FAILED, err.Error()
	}
}
