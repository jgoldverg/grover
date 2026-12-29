//go:build linux || darwin

package transfer

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func openMapped(t *testing.T, size uint64) (*os.File, *mappedFile) {
	t.Helper()
	d, err := openDestination(t.TempDir(), "x.bin", size)
	if err != nil {
		t.Fatal(err)
	}
	f := d.(*os.File)
	t.Cleanup(func() { _ = f.Close() })
	m, err := mapFile(f, size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return f, m
}

// Streams write their own ranges concurrently; the file holds all of them.
func TestMappedFileParallelWritesReachTheFile(t *testing.T) {
	const streams, chunk, chunks = 4, 4096, 64
	f, m := openMapped(t, streams*chunk*chunks)
	var wg sync.WaitGroup
	for s := range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := bytes.Repeat([]byte{byte('a' + s)}, chunk)
			for c := range chunks {
				if _, err := m.WriteAt(payload, int64((s*chunks+c)*chunk)); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	if err := m.Sync(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	for s := range streams {
		part := got[s*chunk*chunks : (s+1)*chunk*chunks]
		if want := bytes.Repeat([]byte{byte('a' + s)}, chunk*chunks); !bytes.Equal(part, want) {
			t.Fatalf("stream %d's range is wrong", s)
		}
	}
}

func TestMappedFileRejectsWritesPastTheEnd(t *testing.T) {
	_, m := openMapped(t, 10)
	if _, err := m.WriteAt([]byte("abc"), 8); err == nil {
		t.Fatal("want an error for a write past the end")
	}
}

// A fault while writing (here, the file truncated underneath the mapping) is
// an error, not a crash of groverd.
func TestMappedFileFaultIsAnError(t *testing.T) {
	const size = 1 << 20
	f, m := openMapped(t, size)
	if err := os.Truncate(filepath.Clean(f.Name()), 0); err != nil {
		t.Fatal(err)
	}
	_, err := m.WriteAt([]byte("x"), size-1)
	if err == nil || !strings.Contains(err.Error(), "through the mapping") {
		t.Fatalf("got %v, want a fault reported as an error", err)
	}
}
