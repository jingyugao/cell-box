package pathguard

import (
	"path/filepath"
	"testing"
)

func TestDisjoint(t *testing.T) {
	base := t.TempDir()
	t.Chdir(base)
	selector := filepath.Join(base, "node", "workload-selectors")
	for _, tc := range []struct {
		name, debug string
		overlap     bool
	}{
		{"equal", selector, true},
		{"parent", filepath.Dir(selector), true},
		{"child", filepath.Join(selector, "boxes"), true},
		{"root", "/", true},
		{"normalized relative", "./node/other/../workload-selectors", true},
		{"similar name", selector + "-backup", false},
		{"CoCell debug HOME", filepath.Join(base, "shared", "runtime", "debug-homes"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := Disjoint(selector, tc.debug); (err != nil) != tc.overlap {
				t.Fatalf("Disjoint(%q, %q) = %v, overlap expected: %t", selector, tc.debug, err, tc.overlap)
			}
		})
	}
}
