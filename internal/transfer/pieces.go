package transfer

import (
	"slices"
	"sync"

	"github.com/jgoldverg/grover/internal/tuning"
)

// pieceList is where every byte of a file stands while its streams send it.
// Bytes before at were handed to a stream, except the returned ranges, which
// a stream gave back unsent when it was stopped; they are handed out again
// first, lowest offset first. A byte is only ever handed to one stream at a
// time, and a stream that sent a byte keeps it until it is acknowledged, so
// no byte is sent on two streams.
type pieceList struct {
	mu       sync.Mutex
	size     int64
	at       int64
	returned []byteRange // sorted by offset
}

// take hands out the next piece, at most limit bytes.
func (l *pieceList) take(limit int64) (byteRange, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	limit = max(limit, 1)
	if len(l.returned) > 0 {
		r := l.returned[0]
		if r.length <= limit {
			l.returned = l.returned[1:]
			return r, true
		}
		l.returned[0] = byteRange{r.offset + limit, r.length - limit}
		return byteRange{r.offset, limit}, true
	}
	if l.at >= l.size {
		return byteRange{}, false
	}
	r := byteRange{l.at, min(limit, l.size-l.at)}
	l.at += r.length
	return r, true
}

// giveBack returns bytes a stream took but did not send.
func (l *pieceList) giveBack(r byteRange) {
	if r.length <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	i, _ := slices.BinarySearchFunc(l.returned, r.offset, func(x byteRange, off int64) int {
		switch {
		case x.offset < off:
			return -1
		case x.offset > off:
			return 1
		}
		return 0
	})
	l.returned = slices.Insert(l.returned, i, r)
}

// empty says nothing is left to hand out.
func (l *pieceList) empty() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.at >= l.size && len(l.returned) == 0
}

// left is how many bytes are still to be handed out.
func (l *pieceList) left() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.size - l.at
	for _, r := range l.returned {
		n += r.length
	}
	return n
}

// pieceSize is how much a stream takes next: the job's piece size if set,
// otherwise a quarter of each stream's share of what is left, within lo..hi.
func pieceSize(t tuning.Tuning, left int64, streams int, lo, hi int64) int64 {
	if t.PieceSizeBytes > 0 {
		return int64(t.PieceSizeBytes)
	}
	return min(max(left/(4*int64(max(streams, 1))), lo), hi)
}
