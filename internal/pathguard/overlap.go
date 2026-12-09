// Package pathguard checks overlap between configured host directories.
package pathguard

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Disjoint rejects overlapping paths, resolving symlinks through the nearest
// existing ancestor. SameFile also catches visible aliases to existing inodes.
// The caller must run this in a namespace that can see the configured paths.
func Disjoint(a, b string) error {
	if a == "" || b == "" {
		return errors.New("paths must not be empty")
	}
	a, err := filepath.Abs(filepath.Clean(a))
	if err != nil {
		return err
	}
	b, err = filepath.Abs(filepath.Clean(b))
	if err != nil {
		return err
	}
	if overlaps(a, b) {
		return fmt.Errorf("paths %q and %q overlap", a, b)
	}
	a, err = resolve(a)
	if err != nil {
		return err
	}
	b, err = resolve(b)
	if err != nil {
		return err
	}
	if overlaps(a, b) {
		return fmt.Errorf("resolved paths %q and %q overlap", a, b)
	}
	as, err := ancestors(a)
	if err != nil {
		return err
	}
	bs, err := ancestors(b)
	if err != nil {
		return err
	}
	for _, x := range as {
		for _, y := range bs {
			if os.SameFile(x.info, y.info) && overlaps(x.tail, y.tail) {
				return fmt.Errorf("paths %q and %q overlap through an inode alias", a, b)
			}
		}
	}
	return nil
}

func overlaps(a, b string) bool {
	within := func(parent, child string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	return within(a, b) || within(b, a)
}

func resolve(p string) (string, error) {
	ancestor := p
	for {
		_, err := os.Lstat(ancestor)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("inspect %q: %w", ancestor, err)
		}
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			return "", fmt.Errorf("no existing ancestor for %q", p)
		}
		ancestor = parent
	}
	resolved, err := filepath.EvalSymlinks(ancestor)
	if err != nil {
		return "", fmt.Errorf("resolve %q: %w", ancestor, err)
	}
	tail, err := filepath.Rel(ancestor, p)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolved, tail), nil
}

type ancestor struct {
	info os.FileInfo
	tail string
}

func ancestors(p string) ([]ancestor, error) {
	var out []ancestor
	for current := p; ; current = filepath.Dir(current) {
		info, err := os.Stat(current)
		if err == nil {
			tail, err := filepath.Rel(current, p)
			if err != nil {
				return nil, err
			}
			out = append(out, ancestor{info, tail})
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect %q: %w", current, err)
		}
		if filepath.Dir(current) == current {
			break
		}
	}
	return out, nil
}

// HostDisjoint also checks the host PID 1 filesystem, after confirming that
// nodeBase names the same directory in the service and host mount namespaces.
// openat2 resolves absolute symlinks within that host root.
func HostDisjoint(a, b, nodeBase string) error {
	if err := Disjoint(a, b); err != nil {
		return err
	}
	root, err := os.Open("/proc/1/root")
	if err != nil {
		return fmt.Errorf("open host root: %w", err)
	}
	defer root.Close()
	local, err := os.Stat(nodeBase)
	if err != nil {
		return fmt.Errorf("inspect node base: %w", err)
	}
	host, err := rootStat(root, nodeBase, false)
	if err != nil {
		return fmt.Errorf("inspect host node base: %w", err)
	}
	if !os.SameFile(local, host) {
		return errors.New("node base is not the same directory in host root")
	}
	as, err := rootAncestors(root, a)
	if err != nil {
		return err
	}
	bs, err := rootAncestors(root, b)
	if err != nil {
		return err
	}
	for _, x := range as {
		for _, y := range bs {
			if os.SameFile(x.info, y.info) && overlaps(x.tail, y.tail) {
				return fmt.Errorf("host paths %q and %q overlap through an inode alias", a, b)
			}
		}
	}
	return nil
}

func rootAncestors(root *os.File, p string) ([]ancestor, error) {
	p, err := filepath.Abs(filepath.Clean(p))
	if err != nil {
		return nil, err
	}
	var out []ancestor
	for current := p; ; current = filepath.Dir(current) {
		name := strings.TrimPrefix(current, "/")
		if name == "" {
			name = "."
		}
		info, err := rootStat(root, name, false)
		if err == nil {
			tail, err := filepath.Rel(current, p)
			if err != nil {
				return nil, err
			}
			out = append(out, ancestor{info, tail})
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect host path %q: %w", current, err)
		} else if link, lerr := rootStat(root, name, true); lerr == nil && link.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("cannot resolve host symlink %q: %w", current, err)
		} else if lerr != nil && !errors.Is(lerr, os.ErrNotExist) {
			return nil, fmt.Errorf("inspect host path %q: %w", current, lerr)
		}
		if filepath.Dir(current) == current {
			break
		}
	}
	return out, nil
}

func rootStat(root *os.File, name string, nofollow bool) (os.FileInfo, error) {
	flags := uint64(unix.O_PATH | unix.O_CLOEXEC)
	if nofollow {
		flags |= unix.O_NOFOLLOW
	}
	fd, err := unix.Openat2(int(root.Fd()), name, &unix.OpenHow{Flags: flags, Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS})
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	return f.Stat()
}
