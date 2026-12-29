package udpdataplane

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/jgoldverg/grover/internal/metrics"
)

// zcTransport supports zero-copy and records what the sender did with it.
type zcTransport struct {
	scriptedTransport
	enableErr        error
	enabled, copied  bool
	drains, disables int
}

func (z *zcTransport) EnableZeroCopy() error {
	if z.enableErr != nil {
		return z.enableErr
	}
	z.enabled = true
	return nil
}
func (z *zcTransport) DisableZeroCopy()             { z.enabled = false; z.disables++ }
func (z *zcTransport) DrainZeroCopy() (bool, error) { z.drains++; return z.copied, nil }

func TestZeroCopyFollowsSettingSupportAndGSO(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tr        Transport
		mode      ZeroCopy
		gso       int
		wantOn    bool
		wantError bool
	}{
		{"auto, supported, with gso", &zcTransport{}, ZeroCopyAuto, 7, true, false},
		{"auto, without gso", &zcTransport{}, ZeroCopyAuto, 1, false, false}, // 9 KB sends gain nothing
		{"auto, unsupported", &scriptedTransport{}, ZeroCopyAuto, 7, false, false},
		{"on, without gso", &zcTransport{}, ZeroCopyOn, 1, true, false},
		{"on, unsupported", &scriptedTransport{}, ZeroCopyOn, 7, false, true},
		{"off", &zcTransport{}, ZeroCopyOff, 7, false, false},
		{"auto, kernel refuses", &zcTransport{enableErr: errors.New("ENOPROTOOPT")}, ZeroCopyAuto, 7, false, false},
		{"on, kernel refuses", &zcTransport{enableErr: errors.New("ENOPROTOOPT")}, ZeroCopyOn, 7, false, true},
	} {
		zc, err := zeroCopyFor(SendConfig{Transport: tc.tr, ZeroCopy: tc.mode}, tc.gso)
		if (err != nil) != tc.wantError || (zc != nil) != tc.wantOn {
			t.Errorf("%s: on=%v err=%v; want on=%v error=%v", tc.name, zc != nil, err, tc.wantOn, tc.wantError)
		}
	}
}

// In auto mode, a kernel that copies anyway makes zero-copy pure overhead, so
// the stream turns it off; forced on, it stays on.
func TestZeroCopyAutoTurnsOffWhenTheKernelCopies(t *testing.T) {
	for _, mode := range []ZeroCopy{ZeroCopyAuto, ZeroCopyOn} {
		tr := &zcTransport{copied: true}
		s := &sender{cfg: SendConfig{Transport: tr, ZeroCopy: mode, Collector: new(metrics.Counters)}, zc: tr}
		s.drainZeroCopy()
		off := s.zc == nil && tr.disables == 1
		if off != (mode == ZeroCopyAuto) {
			t.Errorf("mode %d: turned off %v", mode, off)
		}
	}
}

func TestParseZeroCopy(t *testing.T) {
	for in, want := range map[string]ZeroCopy{"": ZeroCopyAuto, "auto": ZeroCopyAuto, "ON": ZeroCopyOn, " off ": ZeroCopyOff} {
		if got := ParseZeroCopy(in); got != want {
			t.Errorf("%q: got %d, want %d", in, got, want)
		}
	}
}

func TestZeroCopySegments(t *testing.T) {
	for _, tc := range []struct{ mtu, page, frags, want int }{
		{8972, 4096, 17, 4},  // 3 pages each, 4 when unaligned: 4 × 4 = 16 ≤ 17
		{8972, 16384, 17, 8}, // 16 KB pages (some ARM servers): 2 each
		{8972, 4096, 45, 11}, // a kernel built with more frags
		{1472, 4096, 17, 8},  // a small packet still spans 2 pages when unaligned
		{8972, 4096, 3, 1},   // never below one packet per send
	} {
		if got := zeroCopySegments(tc.mtu, tc.page, tc.frags); got != tc.want {
			t.Errorf("mtu %d, page %d, frags %d: got %d, want %d", tc.mtu, tc.page, tc.frags, got, tc.want)
		}
	}
}

func TestFitZeroCopy(t *testing.T) {
	const mtu = 8972
	limit := zeroCopySegments(mtu, os.Getpagesize(), packetPageLimit())
	tr := &zcTransport{}
	// Automatic GSO with zero-copy: sends shrink to the page limit.
	if gso, zc := fitZeroCopy(SendConfig{MTU: mtu}, limit+3, tr); gso != limit || zc == nil {
		t.Errorf("auto: gso %d, zero-copy %v; want %d, on", gso, zc != nil, limit)
	}
	// GSO explicitly larger, zero-copy only automatic: zero-copy steps aside.
	tr = &zcTransport{enabled: true}
	if gso, zc := fitZeroCopy(SendConfig{MTU: mtu, GSOSegments: limit + 3}, limit+3, tr); gso != limit+3 || zc != nil || tr.enabled {
		t.Errorf("explicit gso: gso %d, zero-copy %v; want %d, off", gso, zc != nil, limit+3)
	}
	// Zero-copy forced on: GSO shrinks even when explicit.
	if gso, zc := fitZeroCopy(SendConfig{MTU: mtu, GSOSegments: limit + 3, ZeroCopy: ZeroCopyOn}, limit+3, &zcTransport{}); gso != limit || zc == nil {
		t.Errorf("forced: gso %d, zero-copy %v; want %d, on", gso, zc != nil, limit)
	}
}

// emsgsizeTransport fails zero-copy GSO sends with EMSGSIZE, as the kernel
// does when a send needs more pages than a packet holds.
type emsgsizeTransport struct {
	zcTransport
	sends int
}

func (e *emsgsizeTransport) WriteGSO(groups [][][]byte, _ int) (int, error) {
	e.sends++
	if e.enabled {
		return 0, syscall.EMSGSIZE
	}
	return len(groups), nil
}

// If a zero-copy send fails with EMSGSIZE anyway, automatic zero-copy turns
// off and the batch goes out copied, instead of failing the transfer.
func TestZeroCopyEMSGSIZEFallsBack(t *testing.T) {
	tr := &emsgsizeTransport{}
	tr.enabled = true
	s := &sender{cfg: SendConfig{Transport: tr, MTU: 10, StreamID: 1}, gso: 4, zc: tr}
	if err := s.write(context.Background(), [][]byte{make([]byte, 10), make([]byte, 10)}); err != nil {
		t.Fatal(err)
	}
	if s.zc != nil || tr.enabled || tr.sends != 2 {
		t.Fatalf("zero-copy still %v (transport %v) after %d sends", s.zc != nil, tr.enabled, tr.sends)
	}
}
