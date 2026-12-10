package localrunsc

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

func TestHotSwitchDebugMountIsolation(t *testing.T) {
	base := t.TempDir()
	selector := filepath.Join(base, "workload-selectors")
	spec := boxprovider.Spec{BoxID: "box-one", Image: "example.test/agent@sha256:" + strings.Repeat("a", 64), Config: guestapi.Config{WorkloadHotSwitch: true}, WorkloadSelectorHostPath: selector}
	for _, tc := range []struct {
		debug  string
		reject bool
	}{
		{filepath.Join(base, "shared/runtime/debug-homes"), false},
		{base, true},
		{selector, true},
		{filepath.Join(selector, "boxes"), true},
		{selector + "/../debug-homes", true},
		{"shared/runtime/debug-homes", true},
	} {
		spec.DebugReadWriteHostPath = tc.debug
		if err := validate(spec); (err != nil) != tc.reject {
			t.Fatalf("debug %q: %v", tc.debug, err)
		}
	}
}
