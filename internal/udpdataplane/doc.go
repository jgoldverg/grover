// Package udpdataplane moves one file's bytes over UDP, reliably.
//
// Each file answers one question:
//
//	send.go       what happens to a packet, in order? (start reading here)
//	window.go     how much may be in flight?
//	unacked.go    what has been sent and not acknowledged?
//	recovery.go   what is resent, and when?
//	receive.go    what happens to an arriving packet, and when is an ACK sent?
//	writer.go     how do payloads reach the file, and when is it complete?
//	transport.go  sockets
//
// One goroutine runs each Send (one stream) and each Receive (all streams of a
// file), so nothing here needs a lock.
package udpdataplane
