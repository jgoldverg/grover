package routes

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jgoldverg/grover/internal/pb"
)

func TestPutGetDeletePersist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routes.json")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Put(&pb.Route{Name: "uc-tacc", A: "uc:1", B: "tacc:1", Via: []string{" relay:1 ", ""}, Dialer: "tacc:1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Via) != 1 || r.Via[0] != "relay:1" {
		t.Fatalf("normalized: %v", r)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Get("uc-tacc")
	if err != nil || got.A != "uc:1" || got.B != "tacc:1" || got.Dialer != "tacc:1" {
		t.Fatalf("reloaded: %v %v", got, err)
	}
	if err := reopened.Delete("uc-tacc"); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Get("uc-tacc"); !errors.Is(err, ErrNotFound) {
		t.Fatal("expected not found")
	}
}

// groverd must still start with routes written by an older version, and must
// not destroy them on the next save.
func TestOldFormatRoutesAreSkippedAndKept(t *testing.T) {
	path := filepath.Join(t.TempDir(), "routes.json")
	old := `{"routes":[{"name":"edu","source":"a:1","destination":"b:1","protocol":"tcp"}]}`
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.List()) != 0 {
		t.Fatalf("old route should be skipped: %v", s.List())
	}
	if kept, err := os.ReadFile(path + ".old"); err != nil || string(kept) != old {
		t.Fatalf("old file not preserved: %q %v", kept, err)
	}
}

func TestRelayCanBeTheDialer(t *testing.T) {
	r, err := Normalize(&pb.Route{Name: "x", A: "a", B: "b", Via: []string{"r"}, Dialer: "r"})
	if err != nil || r.Dialer != "r" {
		t.Fatalf("a relay as dialer: %v %v", r, err)
	}
}

func TestNormalizeRejects(t *testing.T) {
	for name, r := range map[string]*pb.Route{
		"no name":         {A: "a", B: "b"},
		"slash in name":   {Name: "a/b", A: "a", B: "b"},
		"one end":         {Name: "x", A: "a"},
		"same ends":       {Name: "x", A: "a", B: "a"},
		"unknown dialer":  {Name: "x", A: "a", B: "b", Dialer: "c"},
		"dialer off path": {Name: "x", A: "a", B: "b", Via: []string{"r"}, Dialer: "c"},
		"relay is end":    {Name: "x", A: "a", B: "b", Via: []string{"b"}},
		"path relay":      {Name: "x", A: "a", B: "b", Via: []string{"/tmp"}},
	} {
		if _, err := Normalize(r); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}
