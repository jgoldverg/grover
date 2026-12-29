package udpdataplane

import (
	"sync"

	"github.com/jgoldverg/grover/internal/udpwire"
)

// Datagram buffers are recycled instead of allocated per packet. A sender's
// buffer lives until its packet is acknowledged; a receiver's from the
// socket read until the packet is written to the file. sync.Pool needs no
// size: it grows to what is in use, never blocks, and the GC shrinks it.
//
// The pool holds *[]byte so Put does not allocate.
var datagrams = sync.Pool{New: func() any {
	b := make([]byte, udpwire.MaxDatagram)
	return &b
}}

// GetBuffer returns a buffer of udpwire.MaxDatagram bytes. Its contents are
// whatever the last user left.
func GetBuffer() *[]byte {
	b := datagrams.Get().(*[]byte)
	*b = (*b)[:cap(*b)]
	return b
}

// PutBuffer returns a buffer from GetBuffer for reuse; nil is ignored. Nothing
// may use the buffer afterwards.
func PutBuffer(b *[]byte) {
	if b != nil {
		datagrams.Put(b)
	}
}
