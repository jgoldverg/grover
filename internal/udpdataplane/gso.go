package udpdataplane

import (
	"context"
	"errors"
	"io"
	"syscall"
	"time"
)

// gsoWriter is a Transport that can send UDP GSO messages: each group of
// packets goes to the kernel as one message (their buffers as its iovecs, not
// copied) with UDP_SEGMENT set to segSize, and the kernel cuts it into one
// datagram per packet in a single pass through the network stack.
type gsoWriter interface {
	// WriteGSO sends groups and returns how many were sent.
	WriteGSO(groups [][][]byte, segSize int) (int, error)
}

// gsoGroups splits packets into runs of at most max for one GSO send each.
// Every packet in a run but the last must be exactly segSize long, so a
// shorter packet (the end of a chunk) always ends its run.
func gsoGroups(packets [][]byte, segSize, max int) [][][]byte {
	var groups [][][]byte
	start := 0
	for i, p := range packets {
		if n := i - start + 1; n == max || len(p) != segSize || i == len(packets)-1 {
			groups = append(groups, packets[start:i+1])
			start = i + 1
		}
	}
	return groups
}

// gsoUnsupported reports kernel errors that mean UDP GSO cannot be used here
// (an old kernel, or a device without the needed offloads).
func gsoUnsupported(err error) bool {
	return errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOPROTOOPT) || errors.Is(err, syscall.EOPNOTSUPP)
}

// writeGroups sends GSO groups in order, waiting when the kernel has no buffer
// space, like writePackets.
func writeGroups(ctx context.Context, t Transport, w gsoWriter, groups [][][]byte, segSize int) error {
	for len(groups) > 0 {
		deadline, ok := ctx.Deadline()
		if !ok {
			deadline = time.Now().Add(writeTimeout)
		}
		if err := t.SetWriteDeadline(deadline); err != nil {
			return err
		}
		n, err := w.WriteGSO(groups, segSize)
		groups = groups[max(n, 0):]
		switch {
		case errors.Is(err, syscall.ENOBUFS):
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(enobufsInterval):
			}
		case err != nil:
			return err
		case n <= 0:
			return io.ErrNoProgress
		}
	}
	return nil
}
