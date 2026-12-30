// Package nodeinfo describes the host groverd runs on: build, OS, CPU,
// memory, disks, link speeds, and socket buffer limits.
//
// Reading host and CPU facts touches many files (gopsutil walks /proc and
// /sys), so ReadHost runs once at groverd start. Everything else here is one
// file, sysctl, or statfs per call and is read when asked.
package nodeinfo

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/mem"

	"github.com/jgoldverg/grover/internal/pb"
)

// Build is the git commit and toolchain of this binary, from the build
// information Go embeds when building inside the repository.
func Build() *pb.BuildInfo {
	b := &pb.BuildInfo{GoVersion: runtime.Version(), Os: runtime.GOOS, Arch: runtime.GOARCH}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return b
	}
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			b.Revision = s.Value
		case "vcs.modified":
			b.Modified = s.Value == "true"
		}
	}
	return b
}

// Host holds the facts that do not change while groverd runs.
type Host struct {
	Hostname       string
	OS             string
	Kernel         string
	Virtualization string
	CPUModel       string
	CPUCores       uint32
	CPUThreads     uint32
}

// ReadHost reads the host's fixed facts. It is the expensive call; run it once.
func ReadHost(ctx context.Context) Host {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	h := Host{}
	h.Hostname, _ = os.Hostname()
	if info, err := host.InfoWithContext(ctx); err == nil {
		h.OS = strings.TrimSpace(info.Platform + " " + info.PlatformVersion)
		h.Kernel = info.KernelVersion
		if info.VirtualizationRole == "guest" && info.VirtualizationSystem != "" {
			h.Virtualization = info.VirtualizationSystem + " (guest)"
		}
	}
	if infos, err := cpu.InfoWithContext(ctx); err == nil && len(infos) > 0 {
		h.CPUModel = strings.TrimSpace(infos[0].ModelName)
	}
	if n, err := cpu.CountsWithContext(ctx, false); err == nil {
		h.CPUCores = uint32(n)
	}
	if n, err := cpu.CountsWithContext(ctx, true); err == nil {
		h.CPUThreads = uint32(n)
	}
	return h
}

// Memory returns total and available memory (one read of /proc/meminfo on Linux).
func Memory(ctx context.Context) (total, available uint64, err error) {
	vm, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return 0, 0, err
	}
	return vm.Total, vm.Available, nil
}

// Folder describes a configured path and the disk under it. A path that does
// not exist yet is measured at its nearest existing parent.
func Folder(ctx context.Context, role, path string) *pb.NodeFolder {
	f := &pb.NodeFolder{Role: role, Path: path}
	if path == "" {
		f.Error = "not set"
		return f
	}
	at := path
	for {
		if _, err := os.Stat(at); err == nil {
			break
		}
		parent := filepath.Dir(at)
		if parent == at {
			break
		}
		at = parent
	}
	if at != path {
		f.Error = "does not exist yet"
	}
	u, err := disk.UsageWithContext(ctx, at)
	if err != nil {
		f.Error = err.Error()
		return f
	}
	f.DiskTotalBytes, f.DiskFreeBytes = u.Total, u.Free
	return f
}

// GrantedUDP opens a UDP socket, asks for the given buffer sizes the way
// groverd's data sockets do, and returns what the kernel actually set (as
// SO_RCVBUF/SO_SNDBUF report it: Linux doubles the request for bookkeeping
// and caps it at rmem_max/wmem_max).
func GrantedUDP(read, write uint64) (gotRead, gotWrite uint64, err error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return 0, 0, err
	}
	defer conn.Close()
	if read > 0 {
		_ = conn.SetReadBuffer(int(read))
	}
	if write > 0 {
		_ = conn.SetWriteBuffer(int(write))
	}
	return socketBuffers(conn)
}
