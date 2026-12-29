// Package udpdataplane moves one file's bytes over UDP, reliably.
//
// Each file answers one question:
//
//	send.go       what happens to a packet, in order? (start reading here)
//	controller.go how much may be in flight, and how fast? (bbr.go, pacer.go)
//	unacked.go    what has been sent and not acknowledged?
//	recovery.go   what is resent, and when?
//	receive.go    what happens to an arriving packet, and when is an ACK sent?
//	transport.go  sockets
//
// One goroutine runs each Send (one stream), and Receive runs one goroutine per
// stream, so a file's streams use separate cores. A stream's state belongs to
// its goroutine; the streams of a file share only the destination (each
// writes its own ranges) and atomic counters. Datagram buffers come from a
// shared pool (pool.go).
package udpdataplane
