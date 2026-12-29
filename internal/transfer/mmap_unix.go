//go:build linux || darwin

package transfer

import (
	"fmt"
	"math"
	"os"
	"runtime/debug"

	"golang.org/x/sys/unix"
)

// mappedFile writes a destination file through a shared memory mapping of the
// whole file. A UDP file's stream goroutines copy their payloads into its
// pages in parallel: no syscall per packet, and no file write lock to take
// turns on (buffered pwrite holds the inode lock, so concurrent writers to
// one file serialize).
//
// Mapping reserves addresses, not memory: a page is faulted into the page
// cache when first written, written back in the background like any dirty
// page, and can then be dropped, so files larger than RAM are fine. Running
// out of space faults in WriteAt, which reports it as an error.
type mappedFile struct {
	f    *os.File
	data []byte
}

// mapFile maps f, which is already size bytes long. errNoMap means mapping
// is not possible here; the caller then writes the file with WriteAt.
func mapFile(f *os.File, size uint64) (*mappedFile, error) {
	if size == 0 || size > math.MaxInt {
		return nil, errNoMap
	}
	data, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errNoMap, err)
	}
	return &mappedFile{f: f, data: data}, nil
}

// WriteAt copies p into the mapping. A fault (an I/O error, or the file
// truncated underneath) becomes an error instead of killing groverd.
func (m *mappedFile) WriteAt(p []byte, off int64) (n int, err error) {
	if off < 0 || off > int64(len(m.data))-int64(len(p)) {
		return 0, fmt.Errorf("write of %d bytes at %d is past the mapped %d", len(p), off, len(m.data))
	}
	old := debug.SetPanicOnFault(true)
	defer func() {
		debug.SetPanicOnFault(old)
		if r := recover(); r != nil {
			n, err = 0, fmt.Errorf("write at %d through the mapping: %v", off, r)
		}
	}()
	return copy(m.data[off:], p), nil
}

// Sync writes the mapped pages, then the file's metadata, to disk.
func (m *mappedFile) Sync() error {
	if err := unix.Msync(m.data, unix.MS_SYNC); err != nil {
		return fmt.Errorf("msync: %w", err)
	}
	return m.f.Sync()
}

func (m *mappedFile) Close() error {
	if m.data == nil {
		return nil
	}
	err := unix.Munmap(m.data)
	m.data = nil
	return err
}
