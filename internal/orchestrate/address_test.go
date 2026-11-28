package orchestrate

import (
	"reflect"
	"testing"
)

// Addresses from a FABRIC triangle: every site reuses 10.30.6.0/23 for
// management, and each pair of nodes also has a private /30.
func TestSharedHostsPrefersTheLinkBetweenTheTwoNodes(t *testing.T) {
	a := []string{"10.30.6.14/23", "192.168.101.1/30", "192.168.100.1/30"}
	b := []string{"10.30.6.93/23", "192.168.102.2/30", "192.168.100.2/30"}
	relay := []string{"10.30.6.57/23", "192.168.102.1/30", "192.168.101.2/30"}
	for _, tc := range []struct {
		name             string
		dialer, listener []string
		want             []string
	}{
		{"a to b", a, b, []string{"192.168.100.2", "10.30.6.93"}},
		{"a to relay", a, relay, []string{"192.168.101.2", "10.30.6.57"}},
		{"relay to b", relay, b, []string{"192.168.102.2", "10.30.6.93"}},
		{"b to relay", b, relay, []string{"192.168.102.1", "10.30.6.57"}},
		{"nothing shared", []string{"10.0.0.1/24"}, []string{"10.0.1.1/24", "bad"}, []string{}},
	} {
		if got := sharedHosts(tc.dialer, tc.listener); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}
