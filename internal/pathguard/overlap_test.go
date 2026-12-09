package pathguard

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDisjointAliasesAndMissingPaths(t *testing.T) {
	base := t.TempDir()
	selector := filepath.Join(base, "node", "workload-selectors")
	if err := os.MkdirAll(selector, 0755); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(selector, alias); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(base, "dangling")
	if err := os.Symlink(filepath.Join(base, "missing"), dangling); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, debug string
		reject      bool
	}{
		{"cocell", filepath.Join(base, "shared/runtime/debug-homes"), false},
		{"same", selector, true}, {"ancestor", filepath.Dir(selector), true},
		{"child missing", filepath.Join(selector, "boxes/future"), true},
		{"symlink", alias, true}, {"symlink missing child", filepath.Join(alias, "future"), true},
		{"dangling symlink", dangling, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Disjoint(tc.debug, selector)
			if (err != nil) != tc.reject {
				t.Fatalf("unexpected result: %v", err)
			}
		})
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "hardlink")
	if err := os.Link(file, link); err != nil {
		t.Fatal(err)
	}
	if err := Disjoint(file, link); err == nil {
		t.Fatal("accepted same inode")
	}
	root, err := os.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	xs, err := rootAncestors(root, filepath.Join(alias, "future"))
	if err != nil {
		t.Fatal(err)
	}
	ys, err := rootAncestors(root, selector)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, x := range xs {
		for _, y := range ys {
			if os.SameFile(x.info, y.info) && overlaps(x.tail, y.tail) {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("host-root check missed symlink ancestor")
	}
}

func TestHostDisjoint(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires access to PID 1 root")
	}
	base := t.TempDir()
	selector := filepath.Join(base, "workload-selectors")
	if err := os.MkdirAll(selector, 0755); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(selector, alias); err != nil {
		t.Fatal(err)
	}
	if err := HostDisjoint(filepath.Join(base, "debug"), selector, base); err != nil {
		t.Fatal(err)
	}
	if err := HostDisjoint(filepath.Join(alias, "future"), selector, base); err == nil {
		t.Fatal("host alias accepted")
	}
}
