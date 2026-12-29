package udpdataplane

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestGSOGroups(t *testing.T) {
	full := func() []byte { return make([]byte, 10) }
	short := func() []byte { return make([]byte, 4) }
	sizes := func(groups [][][]byte) (out [][]int) {
		for _, g := range groups {
			var s []int
			for _, p := range g {
				s = append(s, len(p))
			}
			out = append(out, s)
		}
		return out
	}
	for name, tc := range map[string]struct {
		packets [][]byte
		want    [][]int
	}{
		"capped at max": {[][]byte{full(), full(), full(), full(), full()}, [][]int{{10, 10, 10}, {10, 10}}},
		// The kernel cuts every segSize bytes, so a short packet can only
		// be the last of its send.
		"short ends a group": {[][]byte{full(), short(), full(), full()}, [][]int{{10, 4}, {10, 10}}},
		"short last":         {[][]byte{full(), full(), short()}, [][]int{{10, 10, 4}}},
		"one":                {[][]byte{short()}, [][]int{{4}}},
		"none":               {nil, nil},
	} {
		got := sizes(gsoGroups(tc.packets, 10, 3))
		if len(got) != len(tc.want) {
			t.Errorf("%s: groups %v, want %v", name, got, tc.want)
			continue
		}
		for i := range got {
			if !bytes.Equal(toBytes(got[i]), toBytes(tc.want[i])) {
				t.Errorf("%s: groups %v, want %v", name, got, tc.want)
			}
		}
	}
}

func toBytes(xs []int) []byte {
	b := make([]byte, len(xs))
	for i, x := range xs {
		b[i] = byte(x)
	}
	return b
}

// Asking for GSO where the transport cannot do it is an error, not a flag
// that silently does nothing.
func TestGSORequiresSupport(t *testing.T) {
	_, err := Send(context.Background(), SendConfig{Transport: &scriptedTransport{}, StreamID: 1, GSOSegments: 4},
		OneChunk(0, strings.NewReader("x")))
	if err == nil || !strings.Contains(err.Error(), "gso") {
		t.Fatalf("got %v, want a gso error", err)
	}
}

// gsoTransport is a transport that supports GSO.
type gsoTransport struct{ scriptedTransport }

func (*gsoTransport) WriteGSO(groups [][][]byte, _ int) (int, error) { return len(groups), nil }

// GSO turns on where the transport supports it and stays off, without error,
// where it does not; asking for it explicitly where unsupported is an error.
func TestGSOSegmentsFollowSupport(t *testing.T) {
	const mtu = 8972 // 7 fit in one send
	for _, tc := range []struct {
		name      string
		tr        Transport
		asked     int
		want      int
		wantError bool
	}{
		{"auto, supported", &gsoTransport{}, 0, 7, false},
		{"auto, unsupported", &scriptedTransport{}, 0, 1, false},
		{"off, supported", &gsoTransport{}, 1, 1, false},
		{"off, unsupported", &scriptedTransport{}, 1, 1, false},
		{"explicit", &gsoTransport{}, 3, 3, false},
		{"explicit, capped", &gsoTransport{}, 20, 7, false},
		{"explicit, unsupported", &scriptedTransport{}, 4, 0, true},
	} {
		got, err := gsoSegments(SendConfig{Transport: tc.tr, MTU: mtu, GSOSegments: tc.asked})
		if (err != nil) != tc.wantError || got != tc.want {
			t.Errorf("%s: got %d, %v; want %d (error %v)", tc.name, got, err, tc.want, tc.wantError)
		}
	}
}
