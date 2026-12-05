package udpdataplane

import (
	"errors"
	"io"
	"testing"
)

type recordingWriterAt struct {
	writes []recordedWrite
	data   map[uint64][]byte
	err    error
	short  bool
}

type recordedWrite struct {
	offset uint64
	data   string
}

func newRecordingWriterAt() *recordingWriterAt {
	return &recordingWriterAt{data: make(map[uint64][]byte)}
}

func (w *recordingWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if w.short {
		return len(p) - 1, nil
	}
	cp := append([]byte(nil), p...)
	w.writes = append(w.writes, recordedWrite{offset: uint64(off), data: string(cp)})
	w.data[uint64(off)] = cp
	return len(p), nil
}

func put(w *fileWriter) func(uint64, []byte) (uint64, bool, error) {
	return func(offset uint64, p []byte) (uint64, bool, error) {
		added, err := w.write(offset, p)
		return added, w.complete(), err
	}
}

func TestDirectWriterWritesAndTracksCompletion(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 10, 0)

	added, done, err := put(writer)(0, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if added != 5 || done {
		t.Fatalf("first write added=%d done=%v, want 5 false", added, done)
	}

	added, done, err = put(writer)(5, []byte("world"))
	if err != nil {
		t.Fatal(err)
	}
	if added != 5 || !done {
		t.Fatalf("second write added=%d done=%v, want 5 true", added, done)
	}
	if writer.written() != 10 {
		t.Fatalf("durable bytes = %d, want 10", writer.written())
	}
	if len(dst.writes) != 2 {
		t.Fatalf("writes = %d, want 2", len(dst.writes))
	}
}

func TestDirectWriterDedupesCoverage(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 10, 0)

	if added, _, err := put(writer)(0, []byte("hello")); err != nil || added != 5 {
		t.Fatalf("initial write added=%d err=%v, want 5 nil", added, err)
	}
	if added, done, err := put(writer)(0, []byte("hello")); err != nil || added != 0 || done {
		t.Fatalf("duplicate write added=%d done=%v err=%v, want 0 false nil", added, done, err)
	}
	if writer.written() != 5 {
		t.Fatalf("durable bytes = %d, want 5", writer.written())
	}
}

func TestDirectWriterHandlesOutOfOrderCoverage(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 10, 0)

	added, done, err := put(writer)(5, []byte("world"))
	if err != nil {
		t.Fatal(err)
	}
	if added != 5 || done {
		t.Fatalf("out-of-order write added=%d done=%v, want 5 false", added, done)
	}

	added, done, err = put(writer)(0, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if added != 5 || !done {
		t.Fatalf("hole-filling write added=%d done=%v, want 5 true", added, done)
	}
}

func TestDirectWriterPropagatesWriteErrors(t *testing.T) {
	want := errors.New("disk failed")
	dst := newRecordingWriterAt()
	dst.err = want
	writer := newFileWriter(dst, 10, 0)

	_, _, err := put(writer)(0, []byte("hello"))
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapping %v", err, want)
	}
}

func TestDirectWriterDetectsShortWrites(t *testing.T) {
	dst := newRecordingWriterAt()
	dst.short = true
	writer := newFileWriter(dst, 10, 0)

	_, _, err := put(writer)(0, []byte("hello"))
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("error = %v, want short write", err)
	}
}

func TestCoalescingWriterFlushesContiguousPayloads(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 12, 12)

	if added, done, err := put(writer)(0, []byte("hello ")); err != nil || added != 6 || done {
		t.Fatalf("first write added=%d done=%v err=%v, want 6 false nil", added, done, err)
	}
	if len(dst.writes) != 0 {
		t.Fatalf("writes = %d, want 0 before flush threshold", len(dst.writes))
	}
	if added, done, err := put(writer)(6, []byte("world!")); err != nil || added != 6 || !done {
		t.Fatalf("second write added=%d done=%v err=%v, want 6 true nil", added, done, err)
	}
	if len(dst.writes) != 1 {
		t.Fatalf("writes = %d, want 1 coalesced write", len(dst.writes))
	}
	if dst.writes[0].offset != 0 || dst.writes[0].data != "hello world!" {
		t.Fatalf("write = %+v, want offset=0 data=hello world!", dst.writes[0])
	}
	if writer.written() != 12 {
		t.Fatalf("durable bytes = %d, want 12", writer.written())
	}
}

func TestCoalescingWriterBuffersOutOfOrderUntilHoleArrives(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 12, 12)

	if added, done, err := put(writer)(6, []byte("world!")); err != nil || added != 6 || done {
		t.Fatalf("out-of-order write added=%d done=%v err=%v, want 6 false nil", added, done, err)
	}
	if len(dst.writes) != 0 {
		t.Fatalf("writes = %d, want 0 before contiguous data", len(dst.writes))
	}
	if added, done, err := put(writer)(0, []byte("hello ")); err != nil || added != 6 || !done {
		t.Fatalf("hole write added=%d done=%v err=%v, want 6 true nil", added, done, err)
	}
	if len(dst.writes) != 1 {
		t.Fatalf("writes = %d, want 1", len(dst.writes))
	}
	if dst.writes[0].data != "hello world!" {
		t.Fatalf("write data = %q, want hello world!", dst.writes[0].data)
	}
}

func TestCoalescingWriterFlushesThresholdSizedChunks(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 16, 8)

	if _, _, err := put(writer)(0, []byte("abcdefgh")); err != nil {
		t.Fatal(err)
	}
	if len(dst.writes) != 1 || dst.writes[0].data != "abcdefgh" {
		t.Fatalf("writes = %+v, want one 8 byte flush", dst.writes)
	}
	if _, done, err := put(writer)(8, []byte("ijklmnop")); err != nil || !done {
		t.Fatalf("second write done=%v err=%v, want true nil", done, err)
	}
	if len(dst.writes) != 2 || dst.writes[1].data != "ijklmnop" {
		t.Fatalf("writes = %+v, want second 8 byte flush", dst.writes)
	}
}

func TestCoalescingWriterSpillsOutOfOrderDataInsteadOfFailing(t *testing.T) {
	dst := newRecordingWriterAt()
	writer := newFileWriter(dst, 1000, 100)
	// Ten 90-byte segments with gaps: none reaches the flush size on its own,
	// and together they exceed the buffer bound (8 * 100).
	for i := 0; i < 10; i++ {
		if _, _, err := put(writer)(uint64(i*100+10), make([]byte, 90)); err != nil {
			t.Fatalf("segment %d: %v", i, err)
		}
	}
	if len(dst.writes) == 0 || writer.written() == 0 {
		t.Fatal("expected buffered out-of-order data to be written")
	}
	for i := 0; i < 10; i++ {
		if _, _, err := put(writer)(uint64(i*100), make([]byte, 10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.flush(); err != nil {
		t.Fatal(err)
	}
	if writer.written() != 1000 || !writer.complete() {
		t.Fatalf("durable=%d complete=%v", writer.written(), writer.complete())
	}
}

func TestRangeSetCountsUniqueCoverage(t *testing.T) {
	rt := rangeSet{size: 100}
	if got := rt.add(50, 100); got != 50 {
		t.Fatalf("first out-of-order coverage = %d, want 50", got)
	}
	if got := rt.add(50, 100); got != 0 {
		t.Fatalf("duplicate coverage = %d, want 0", got)
	}
	if got := rt.add(0, 60); got != 50 {
		t.Fatalf("overlap coverage = %d, want 50", got)
	}
	if rt.covered != rt.size {
		t.Fatal("expected complete coverage")
	}
	if rt.covered != 100 {
		t.Fatalf("covered = %d, want 100", rt.covered)
	}
}

func TestRangeSetClampsToExpectedSize(t *testing.T) {
	rt := rangeSet{size: 100}
	if got := rt.add(90, 120); got != 10 {
		t.Fatalf("clamped coverage = %d, want 10", got)
	}
	if got := rt.add(120, 140); got != 0 {
		t.Fatalf("out-of-bounds coverage = %d, want 0", got)
	}
}
