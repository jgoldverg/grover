package udpdataplane

import (
	"errors"
	"unsafe"

	"golang.org/x/net/ipv4"
	"golang.org/x/sys/unix"
)

// offload is the Linux state for WriteGSO and DrainZeroCopy.
type offload struct {
	gmsgs   []ipv4.Message
	gsoCmsg []byte
	gsoSize int
	zcOOB   [512]byte
}

// WriteGSO sends each group as one UDP GSO message on a connected socket:
// sendmmsg with the group's packets as iovecs and a UDP_SEGMENT control
// message, so the packets are not copied into one buffer first.
func (t *UDPConnTransport) WriteGSO(groups [][][]byte, segSize int) (int, error) {
	if t.RemoteAddr() == nil {
		return 0, errors.New("udp gso needs a connected socket")
	}
	if t.writer == nil {
		t.writer = t.batchConn(t.RemoteAddr())
	}
	if len(t.gsoCmsg) == 0 || t.gsoSize != segSize {
		t.gsoCmsg, t.gsoSize = udpSegmentCmsg(uint16(segSize)), segSize
	}
	if cap(t.gmsgs) < len(groups) {
		t.gmsgs = make([]ipv4.Message, len(groups))
	}
	msgs := t.gmsgs[:len(groups)]
	for i, g := range groups {
		// A connected socket needs no address; giving one costs the kernel
		// a route lookup per message.
		msgs[i] = ipv4.Message{Buffers: g}
		if len(g) > 1 {
			msgs[i].OOB = t.gsoCmsg
		}
	}
	n, err := t.writer.WriteBatch(msgs, t.sendFlags)
	clear(msgs) // do not keep packets alive
	t.drainOnNoBuffers(err)
	return n, err
}

// udpSegmentCmsg is the control message setting a send's UDP GSO segment size.
func udpSegmentCmsg(size uint16) []byte {
	b := make([]byte, unix.CmsgSpace(2))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&b[0]))
	h.Level, h.Type = unix.SOL_UDP, unix.UDP_SEGMENT
	h.SetLen(unix.CmsgLen(2))
	*(*uint16)(unsafe.Pointer(&b[unix.CmsgLen(0)])) = size
	return b
}
