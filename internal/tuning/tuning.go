// Package tuning is the single definition of transfer tuning: defaults,
// validation, layering (server config -> job request -> live updates), and
// conversion to/from the protobuf message.
//
// Zero values always mean "unset, inherit from the layer below".
package tuning

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jgoldverg/grover/internal/pb"
	"github.com/jgoldverg/grover/internal/udpwire"
)

const (
	MinChunkSize = 4 << 10
	MaxChunkSize = 1 << 30
	// A piece is what a stream takes from a file at a time.
	MinPieceSize = 64 << 10
	MaxPieceSize = 1 << 30
	// UDP payload limits for one datagram.
	MinUDPMTU = 512
	MaxUDPMTU = udpwire.MaxDatagram

	// UDP GSO: one send is at most one UDP datagram's worth of packets, and
	// the kernel takes at most 64 segments.
	MaxUDPGSOBytes    = 65507
	MaxUDPGSOSegments = 64

	ZeroCopyAuto = "auto"
	ZeroCopyOn   = "on"
	ZeroCopyOff  = "off"

	FlowFixed = "fixed"
	FlowBBR   = "bbr"
)

// Tuning holds every per-job knob. TOML tags make it usable directly in the
// groverd config file under a [tuning] table.
type Tuning struct {
	Concurrency uint32 `toml:"concurrency" json:"concurrency,omitempty"`
	Parallelism uint32 `toml:"parallelism" json:"parallelism,omitempty"`
	// ChunkSizeBytes is the buffer each read and write uses.
	ChunkSizeBytes uint64 `toml:"chunk_size_bytes" json:"chunk_size_bytes,omitempty"`
	// PieceSizeBytes is how much of a file a stream takes at a time: it
	// sends that piece, then takes the next. 0 is automatic: a quarter of
	// each stream's share of what is left, within bounds per protocol.
	// Changing it on a running job applies to the next piece any stream takes.
	PieceSizeBytes     uint64 `toml:"piece_size_bytes" json:"piece_size_bytes,omitempty"`
	UDPMTU             uint32 `toml:"udp_mtu" json:"udp_mtu,omitempty"`
	UDPWindowPackets   uint32 `toml:"udp_window_packets" json:"udp_window_packets,omitempty"`
	UDPBatchPackets    uint32 `toml:"udp_batch_packets" json:"udp_batch_packets,omitempty"`
	UDPAckEveryPackets uint32 `toml:"udp_ack_every_packets" json:"udp_ack_every_packets,omitempty"`
	UDPAckEveryMs      uint32 `toml:"udp_ack_every_ms" json:"udp_ack_every_ms,omitempty"`
	UDPSocketRead      uint64 `toml:"udp_socket_read_bytes" json:"udp_socket_read_bytes,omitempty"`
	UDPSocketWrite     uint64 `toml:"udp_socket_write_bytes" json:"udp_socket_write_bytes,omitempty"`
	UDPFlowControl     string `toml:"udp_flow_control" json:"udp_flow_control,omitempty"`
	// UDPGSOSegments is how many packets the sender hands the kernel per send
	// with UDP_SEGMENT (UDP GSO), which cuts them into datagrams in one pass
	// through the network stack. 0 is automatic: as many as fit in one send
	// where the OS supports it (Linux), off elsewhere. 1 is off. A larger
	// value where it is unsupported is an error.
	UDPGSOSegments uint32 `toml:"udp_gso_segments" json:"udp_gso_segments,omitempty"`
	// UDPZeroCopy is whether the sender hands the kernel its buffers to send
	// instead of having them copied (MSG_ZEROCOPY): "auto" (or empty) is on
	// where the OS supports it and GSO makes sends large enough to gain,
	// "on" forces it (an error where unsupported), "off" disables it.
	UDPZeroCopy string `toml:"udp_zerocopy" json:"udp_zerocopy,omitempty"`
}

// Defaults are the built-in values used when nothing else is configured.
func Defaults() Tuning {
	return Tuning{
		Concurrency:        4,
		Parallelism:        1,
		ChunkSizeBytes:     1 << 20,
		UDPMTU:             0, // auto: the sending interface's MTU minus IP and UDP headers
		UDPWindowPackets:   4096,
		UDPBatchPackets:    64,
		UDPAckEveryPackets: 32,
		UDPAckEveryMs:      5,
		UDPSocketRead:      8 << 20,
		UDPSocketWrite:     8 << 20,
		UDPFlowControl:     FlowFixed,
	}
}

// Merge returns base with every non-zero field of override applied.
func (base Tuning) Merge(override Tuning) Tuning {
	out := base
	set32 := func(dst *uint32, v uint32) {
		if v != 0 {
			*dst = v
		}
	}
	set64 := func(dst *uint64, v uint64) {
		if v != 0 {
			*dst = v
		}
	}
	set32(&out.Concurrency, override.Concurrency)
	set32(&out.Parallelism, override.Parallelism)
	set64(&out.ChunkSizeBytes, override.ChunkSizeBytes)
	set64(&out.PieceSizeBytes, override.PieceSizeBytes)
	set32(&out.UDPMTU, override.UDPMTU)
	set32(&out.UDPWindowPackets, override.UDPWindowPackets)
	set32(&out.UDPBatchPackets, override.UDPBatchPackets)
	set32(&out.UDPGSOSegments, override.UDPGSOSegments)
	set32(&out.UDPAckEveryPackets, override.UDPAckEveryPackets)
	set32(&out.UDPAckEveryMs, override.UDPAckEveryMs)
	set64(&out.UDPSocketRead, override.UDPSocketRead)
	set64(&out.UDPSocketWrite, override.UDPSocketWrite)
	if s := strings.ToLower(strings.TrimSpace(override.UDPZeroCopy)); s != "" {
		out.UDPZeroCopy = s
	}
	if s := strings.ToLower(strings.TrimSpace(override.UDPFlowControl)); s != "" {
		out.UDPFlowControl = s
	}
	return out
}

// Validate checks the fields that are set. It accepts partial tunings, so it
// is safe on requests as well as fully merged values.
func (t Tuning) Validate() error {
	var errs []error
	if t.ChunkSizeBytes != 0 && (t.ChunkSizeBytes < MinChunkSize || t.ChunkSizeBytes > MaxChunkSize) {
		errs = append(errs, fmt.Errorf("chunk size must be between %d and %d bytes, got %d", MinChunkSize, MaxChunkSize, t.ChunkSizeBytes))
	}
	if t.PieceSizeBytes != 0 && (t.PieceSizeBytes < MinPieceSize || t.PieceSizeBytes > MaxPieceSize) {
		errs = append(errs, fmt.Errorf("piece size must be between %d and %d bytes, got %d", MinPieceSize, MaxPieceSize, t.PieceSizeBytes))
	}
	if t.UDPMTU != 0 && (t.UDPMTU < MinUDPMTU || t.UDPMTU > MaxUDPMTU) {
		errs = append(errs, fmt.Errorf("udp mtu must be between %d and %d, got %d", MinUDPMTU, MaxUDPMTU, t.UDPMTU))
	}
	if t.UDPGSOSegments > MaxUDPGSOSegments {
		errs = append(errs, fmt.Errorf("udp gso segments must be at most %d, got %d", MaxUDPGSOSegments, t.UDPGSOSegments))
	}
	if t.UDPGSOSegments > 1 && t.UDPMTU != 0 && t.UDPGSOSegments*t.UDPMTU > MaxUDPGSOBytes {
		errs = append(errs, fmt.Errorf("udp gso segments × mtu must be at most %d bytes (one UDP datagram), got %d × %d",
			MaxUDPGSOBytes, t.UDPGSOSegments, t.UDPMTU))
	}
	if t.Concurrency > 1024 {
		errs = append(errs, fmt.Errorf("concurrency must be <= 1024, got %d", t.Concurrency))
	}
	if t.Parallelism > 1024 {
		errs = append(errs, fmt.Errorf("parallelism must be <= 1024, got %d", t.Parallelism))
	}
	switch strings.ToLower(strings.TrimSpace(t.UDPZeroCopy)) {
	case "", ZeroCopyAuto, ZeroCopyOn, ZeroCopyOff:
	default:
		errs = append(errs, fmt.Errorf("udp zerocopy must be auto, on, or off, got %q", t.UDPZeroCopy))
	}
	switch strings.ToLower(strings.TrimSpace(t.UDPFlowControl)) {
	case "", FlowFixed, FlowBBR:
	default:
		errs = append(errs, fmt.Errorf("udp flow control must be fixed or bbr, got %q", t.UDPFlowControl))
	}
	return errors.Join(errs...)
}

// UDPAckEvery returns the ACK interval as a duration.
func (t Tuning) UDPAckEvery() time.Duration {
	return time.Duration(t.UDPAckEveryMs) * time.Millisecond
}

// FromPB converts a protobuf tuning (nil is all zeros).
func FromPB(p *pb.Tuning) Tuning {
	if p == nil {
		return Tuning{}
	}
	return Tuning{
		Concurrency:        p.GetConcurrency(),
		Parallelism:        p.GetParallelism(),
		ChunkSizeBytes:     p.GetChunkSizeBytes(),
		PieceSizeBytes:     p.GetPieceSizeBytes(),
		UDPMTU:             p.GetUdpMtu(),
		UDPWindowPackets:   p.GetUdpWindowPackets(),
		UDPBatchPackets:    p.GetUdpBatchPackets(),
		UDPGSOSegments:     p.GetUdpGsoSegments(),
		UDPZeroCopy:        p.GetUdpZerocopy(),
		UDPAckEveryPackets: p.GetUdpAckEveryPackets(),
		UDPAckEveryMs:      p.GetUdpAckEveryMs(),
		UDPSocketRead:      p.GetUdpSocketReadBytes(),
		UDPSocketWrite:     p.GetUdpSocketWriteBytes(),
		UDPFlowControl:     p.GetUdpFlowControl(),
	}
}

// PB converts to the protobuf message.
func (t Tuning) PB() *pb.Tuning {
	return &pb.Tuning{
		Concurrency:         t.Concurrency,
		Parallelism:         t.Parallelism,
		ChunkSizeBytes:      t.ChunkSizeBytes,
		PieceSizeBytes:      t.PieceSizeBytes,
		UdpMtu:              t.UDPMTU,
		UdpWindowPackets:    t.UDPWindowPackets,
		UdpBatchPackets:     t.UDPBatchPackets,
		UdpGsoSegments:      t.UDPGSOSegments,
		UdpZerocopy:         t.UDPZeroCopy,
		UdpAckEveryPackets:  t.UDPAckEveryPackets,
		UdpAckEveryMs:       t.UDPAckEveryMs,
		UdpSocketReadBytes:  t.UDPSocketRead,
		UdpSocketWriteBytes: t.UDPSocketWrite,
		UdpFlowControl:      t.UDPFlowControl,
	}
}
