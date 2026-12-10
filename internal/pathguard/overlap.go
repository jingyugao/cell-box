// Package pathguard checks overlap between configured host directories.
package pathguard

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

// Disjoint rejects equal paths and parent-child pairs after lexical
// normalization. Operators supply canonical host paths free of aliases.
func Disjoint(a, b string) error {
	if a == "" || b == "" {
		return errors.New("paths must not be empty")
	}
	a, err := filepath.Abs(a)
	if err != nil {
		return err
	}
	b, err = filepath.Abs(b)
	if err != nil {
		return err
	}
	sep := string(filepath.Separator)
	if a == b || strings.HasPrefix(a, strings.TrimSuffix(b, sep)+sep) || strings.HasPrefix(b, strings.TrimSuffix(a, sep)+sep) {
		return fmt.Errorf("paths %q and %q overlap", a, b)
	}
	return nil
}
