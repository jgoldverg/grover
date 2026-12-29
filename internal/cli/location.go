package cli

import (
	"fmt"
	"path"
	"strings"

	"github.com/jgoldverg/grover/internal/transfer"
)

// location is a transfer argument: a path on a node.
type location struct {
	Node string // profile name or host:port; empty means the default node
	Path string // absolute path, synthetic://... (sources) or discard:// (destinations)
}

// parseLocation accepts:
//
//	/abs/path                 path on the default node
//	uc:/abs/path              path on profile "uc"
//	host:22444:/abs/path      path on a node by address
//	[::1]:22444:/abs/path     IPv6 address
//	synthetic://<bytes>/name  generated zeros (sources only)
//	uc:synthetic://<bytes>/n  generated zeros on node uc
//	discard://, uc:discard:// received and thrown away (destinations only)
func parseLocation(raw string) (location, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return location{}, fmt.Errorf("empty location")
	}
	if transfer.IsSynthetic(s) || transfer.IsDiscard(s) || strings.HasPrefix(s, "/") {
		return location{Path: s}, nil
	}
	if i := strings.Index(s, ":synthetic://"); i > 0 {
		return location{Node: s[:i], Path: s[i+1:]}, nil
	}
	if node, ok := strings.CutSuffix(s, ":"+transfer.Discard); ok && node != "" {
		return location{Node: node, Path: transfer.Discard}, nil
	}
	i := strings.Index(s, ":/")
	if i <= 0 {
		return location{}, fmt.Errorf("location %q must be /abs/path or node:/abs/path", raw)
	}
	loc := location{Node: s[:i], Path: s[i+1:]}
	if strings.HasPrefix(loc.Node, "[") && !strings.Contains(loc.Node, "]") {
		return location{}, fmt.Errorf("bad IPv6 node in %q; use [addr]:port:/path", raw)
	}
	loc.Path = path.Clean(loc.Path)
	return loc, nil
}

// parseLocations parses "<source>... <destination-dir>".
func parseLocations(args []string) (srcs []location, dst location, err error) {
	for _, raw := range args[:len(args)-1] {
		l, err := parseLocation(raw)
		if err != nil {
			return nil, dst, err
		}
		if transfer.IsDiscard(l.Path) {
			return nil, dst, fmt.Errorf("%s is a destination, not a source", transfer.Discard)
		}
		srcs = append(srcs, l)
	}
	if dst, err = parseLocation(args[len(args)-1]); err != nil {
		return nil, dst, err
	}
	if transfer.IsSynthetic(dst.Path) {
		return nil, dst, fmt.Errorf("destination must be a directory path, not %s", dst.Path)
	}
	return srcs, dst, nil
}
