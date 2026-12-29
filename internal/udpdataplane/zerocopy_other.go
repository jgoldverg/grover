//go:build !linux

package udpdataplane

// offload holds per-OS GSO and zero-copy state; elsewhere there is none.
type offload struct{} //nolint:unused // embedded in UDPConnTransport; used on Linux

// drainOnNoBuffers: zero-copy is Linux only.
func (t *UDPConnTransport) drainOnNoBuffers(error) {}

// packetPageLimit: zero-copy is Linux only, so nothing reads this elsewhere
// but the shared policy code.
func packetPageLimit() int { return 17 }
