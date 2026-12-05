package udpdataplane

import (
	"fmt"
	"io"
	"slices"
	"sort"
)

// fileWriter puts payloads where they belong in the file. With flushBytes it
// joins neighbouring payloads into larger writes; a segment is written once it
// reaches flushBytes. Loss leaves holes between segments, so when too much is
// buffered everything is written as it is.
type fileWriter struct {
	dst        io.WriterAt
	flushBytes uint64
	accepted   rangeSet  // received
	flushed    rangeSet  // handed to dst
	segments   []segment // received, not yet written; sorted and disjoint
	buffered   uint64    // bytes in segments
}

const maxBufferedFlushes = 8

type segment struct {
	start uint64
	data  []byte
}

func (s segment) end() uint64 { return s.start + uint64(len(s.data)) }

func newFileWriter(dst io.WriterAt, size, flushBytes uint64) *fileWriter {
	return &fileWriter{dst: dst, flushBytes: flushBytes, accepted: rangeSet{size: size}, flushed: rangeSet{size: size}}
}

// complete reports whether every byte has been received.
func (w *fileWriter) complete() bool { return w.accepted.covered >= w.accepted.size }

// written is how many distinct bytes have been handed to the file.
func (w *fileWriter) written() uint64 { return w.flushed.covered }

// write takes a payload and returns how many of its bytes are new.
func (w *fileWriter) write(offset uint64, payload []byte) (uint64, error) {
	if w.flushBytes == 0 {
		if err := w.writeAt(offset, payload); err != nil {
			return 0, err
		}
		return w.accepted.add(offset, offset+uint64(len(payload))), nil
	}
	added := w.accepted.add(offset, offset+uint64(len(payload)))
	if added == 0 {
		return 0, nil
	}
	i := w.insert(offset, payload)
	switch {
	case w.complete() || w.buffered > w.flushBytes*maxBufferedFlushes:
		return added, w.flush()
	case uint64(len(w.segments[i].data)) >= w.flushBytes:
		return added, w.flushSegment(i)
	}
	return added, nil
}

// insert adds a payload, merged with every segment it touches, and returns the
// index of the resulting segment.
func (w *fileWriter) insert(offset uint64, payload []byte) int {
	seg := segment{offset, slices.Clone(payload)}
	i := 0
	for i < len(w.segments) && w.segments[i].end() < seg.start {
		i++
	}
	j := i
	for j < len(w.segments) && w.segments[j].start <= seg.end() {
		w.buffered -= uint64(len(w.segments[j].data))
		seg = merge(w.segments[j], seg)
		j++
	}
	w.segments = slices.Replace(w.segments, i, j, seg)
	w.buffered += uint64(len(seg.data))
	return i
}

// merge joins two touching segments; b wins where they overlap.
func merge(a, b segment) segment {
	start := min(a.start, b.start)
	data := make([]byte, max(a.end(), b.end())-start)
	copy(data[a.start-start:], a.data)
	copy(data[b.start-start:], b.data)
	return segment{start, data}
}

// flush writes everything buffered.
func (w *fileWriter) flush() error {
	for len(w.segments) > 0 {
		if err := w.flushSegment(0); err != nil {
			return err
		}
	}
	return nil
}

func (w *fileWriter) flushSegment(i int) error {
	seg := w.segments[i]
	if err := w.writeAt(seg.start, seg.data); err != nil {
		return err
	}
	w.buffered -= uint64(len(seg.data))
	w.segments = slices.Delete(w.segments, i, i+1)
	return nil
}

func (w *fileWriter) writeAt(offset uint64, p []byte) error {
	n, err := w.dst.WriteAt(p, int64(offset))
	if err != nil {
		return fmt.Errorf("write payload: %w", err)
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	w.flushed.add(offset, offset+uint64(n))
	return nil
}

// rangeSet counts distinct bytes in [0, size).
type rangeSet struct {
	size    uint64
	covered uint64
	ranges  []byteRange // sorted, disjoint, not touching
}

type byteRange struct{ start, end uint64 }

// add marks [start, end) and returns how many of its bytes are new.
func (s *rangeSet) add(start, end uint64) uint64 {
	end = min(end, s.size)
	if end <= start {
		return 0
	}
	added := end - start
	i := sort.Search(len(s.ranges), func(i int) bool { return s.ranges[i].end >= start })
	j, merged := i, byteRange{start, end}
	for ; j < len(s.ranges) && s.ranges[j].start <= end; j++ {
		r := s.ranges[j]
		added -= min(end, r.end) - max(start, r.start)
		merged = byteRange{min(merged.start, r.start), max(merged.end, r.end)}
	}
	s.ranges = slices.Replace(s.ranges, i, j, merged)
	s.covered += added
	return added
}
