package server

import (
	"context"
	"net"
	"net/netip"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jgoldverg/grover/internal/history"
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

// watchEnergy sends the node's power every interval until the client leaves.
// It reads the counters itself (a few small sysfs files), independent of the
// energy log groverd keeps.
func (s *Server) watchEnergy(req *pb.WatchEnergyRequest, stream pb.NodeControl_WatchEnergyServer) error {
	if s.monitor == nil {
		return status.Error(codes.FailedPrecondition, "energy monitoring is off on this node (no RAPL, or groverd runs without --energy-monitor)")
	}
	interval := time.Duration(req.GetIntervalMs()) * time.Millisecond
	if interval == 0 {
		interval = time.Second
	}
	interval = max(interval, 200*time.Millisecond)
	domains, ranges := s.monitor.Domains(), s.monitor.Ranges()
	prev, _, _, err := s.monitor.ReadEnergyValues()
	if err != nil {
		return status.Errorf(codes.Unavailable, "read RAPL counters: %v", err)
	}
	prevAt := time.Now()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-tick.C:
		}
		cur, _, _, err := s.monitor.ReadEnergyValues()
		if err != nil {
			return status.Errorf(codes.Unavailable, "read RAPL counters: %v", err)
		}
		now := time.Now()
		watts, total := s.monitor.Watts(prev, cur, ranges, now.Sub(prevAt))
		prev, prevAt = cur, now
		sample := &pb.EnergySample{TimestampUnixNano: now.UnixNano(), TotalWatts: total, RunningJobs: s.status().GetRunningJobs()}
		for i, d := range domains {
			sample.Domains = append(sample.Domains, &pb.DomainPower{Name: d.Name, Watts: watts[i]})
		}
		if err := stream.Send(sample); err != nil {
			return err
		}
	}
}

const powerBatch = 4096 // samples per message: well under gRPC's 4 MiB limit

// getPower streams the node's recorded power for a window, from the energy
// log: each sample's watts are the average since the previous row, with
// counter wraps handled as in watchEnergy.
func (s *Server) getPower(req *pb.PowerRequest, stream pb.NodeControl_GetPowerServer) error {
	if s.monitor == nil {
		return status.Error(codes.FailedPrecondition, "energy monitoring is off on this node (no RAPL, or groverd runs without --energy-monitor)")
	}
	if req.GetUntilUnixNano() <= req.GetSinceUnixNano() {
		return status.Error(codes.InvalidArgument, "until must be after since")
	}
	domains, ranges := s.monitor.Domains(), s.monitor.Ranges()
	var prev *history.NodeEnergyRow
	batch := &pb.PowerBatch{}
	err := s.History.NodeEnergy(req.GetSinceUnixNano(), req.GetUntilUnixNano(), func(row history.NodeEnergyRow) error {
		if len(row.Counters) != len(domains) {
			return status.Errorf(codes.FailedPrecondition, "energy log has %d domains, this node %d (the log predates a change; see energy.*.csv)",
				len(row.Counters), len(domains))
		}
		if prev != nil {
			watts, total := s.monitor.Watts(prev.Counters, row.Counters, ranges, time.Duration(row.UnixNano-prev.UnixNano))
			sample := &pb.EnergySample{TimestampUnixNano: row.UnixNano, TotalWatts: total, RunningJobs: uint32(row.ActiveJobs)}
			for i, d := range domains {
				sample.Domains = append(sample.Domains, &pb.DomainPower{Name: d.Name, Watts: watts[i]})
			}
			batch.Samples = append(batch.Samples, sample)
			if len(batch.Samples) == powerBatch {
				if err := stream.Send(batch); err != nil {
					return err
				}
				batch = &pb.PowerBatch{}
			}
		}
		r := row
		prev = &r
		return nil
	})
	if err != nil {
		return err
	}
	if len(batch.Samples) > 0 {
		return stream.Send(batch)
	}
	return nil
}
