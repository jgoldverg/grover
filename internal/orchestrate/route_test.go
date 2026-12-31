package orchestrate

import (
	"reflect"
	"testing"

	"github.com/jgoldverg/grover/internal/pb"
)

func TestRouteSpecDirections(t *testing.T) {
	const tcp, udp = pb.DataProtocol_DATA_PROTOCOL_TCP, pb.DataProtocol_DATA_PROTOCOL_UDP
	const bySource, byDest = pb.ConnectionOrigin_CONNECTION_ORIGIN_SOURCE, pb.ConnectionOrigin_CONNECTION_ORIGIN_DESTINATION
	r := &pb.Route{Name: "r", A: "a", B: "b", Via: []string{"r1", "r2"}}
	fwd, err := RouteSpec(r, "a", "b", tcp)
	if err != nil || !reflect.DeepEqual(fwd.Via, []string{"r1", "r2"}) || fwd.ConnectFrom != bySource {
		t.Fatalf("forward: %+v %v", fwd, err)
	}
	back, err := RouteSpec(r, "b", "a", udp)
	if err != nil || !reflect.DeepEqual(back.Via, []string{"r2", "r1"}) || back.ConnectFrom != bySource {
		t.Fatalf("reverse: %+v %v", back, err)
	}
	if !reflect.DeepEqual(r.Via, []string{"r1", "r2"}) {
		t.Fatalf("route was modified: %v", r.Via)
	}
	if _, err := RouteSpec(r, "a", "c", tcp); err == nil {
		t.Fatal("a node off the route should fail")
	}
	r.Dialer = "b"
	if s, err := RouteSpec(r, "a", "b", tcp); err != nil || s.ConnectFrom != byDest {
		t.Fatalf("download to the dialer: %+v %v", s, err)
	}
	if s, err := RouteSpec(r, "b", "a", udp); err != nil || s.ConnectFrom != bySource {
		t.Fatalf("upload from the dialer: %+v %v", s, err)
	}
	// UDP toward the dialer is sent by the source; NAT traversal (punching,
	// or a check-in with the last relay) opens the hop into it.
	if s, err := RouteSpec(r, "a", "b", udp); err != nil || s.ConnectFrom != bySource {
		t.Fatalf("udp toward the dialer: %+v %v", s, err)
	}
}
