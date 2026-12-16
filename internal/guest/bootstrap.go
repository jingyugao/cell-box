package guest

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

func Bootstrap(c guestapi.Config) error {
	tools, err := validateConfig(c)
	if err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return errors.New("guest bootstrap requires root")
	}
	if err := ensureDir("/etc", 0, 0, 0755); err != nil {
		return err
	}
	if err := ensureAccount("cellbox-agent", c.Agent, "/home/agent"); err != nil {
		return err
	}
	debugHome := debugRoot
	if c.DebugHome != "" {
		debugHome = c.DebugHome
	}
	if c.Debug.UID != 0 || c.Debug.GID != 0 {
		if err := ensureDebugAccount(c.Debug, debugHome); err != nil {
			return err
		}
	}
	for _, d := range []struct {
		path     string
		uid, gid int
		mode     os.FileMode
	}{
		{c.Workspace, int(c.Agent.UID), int(c.Agent.GID), 0750},
		{"/home/agent", int(c.Agent.UID), int(c.Agent.GID), 0750},
		{debugRoot, int(c.Debug.UID), int(c.Debug.GID), 0700},
		{"/run/cellbox", 0, 0, 0711},
		{toolRoot, 0, 0, 0755},
	} {
		if err := ensureDir(d.path, d.uid, d.gid, d.mode); err != nil {
			return err
		}
	}
	if len(c.ToolHomes) > 0 {
		info, err := os.Lstat(guestapi.ToolPolicyDir)
		if err != nil || info.Mode().Perm() != 0700 {
			return errors.New("tool policy directory requires mode 0700")
		}
		if err := checkTrustedParents(filepath.Join(guestapi.ToolPolicyDir, "policy.json"), c.Agent); err != nil {
			return err
		}
	}
	for _, h := range c.ToolHomes {
		home := filepath.Join(guestapi.CredentialRoot, h.Name)
		if err := checkTrustedParents(home, c.Agent); err != nil {
			return err
		}
		if err := validateCredentialHome(home, h); err != nil {
			return err
		}
	}
	if c.DebugHome != "" {
		if err := validateDebugHome(c.DebugHome, c.Debug); err != nil {
			return err
		}
	}
	if err := checkTrustedParents(c.Workspace, c.Agent); err != nil {
		return err
	}
	for _, t := range tools {
		if _, ok := c.ToolHomes[t.spec.ID]; ok {
			continue
		}
		// Release-native tools may have no image fallback. Validate the selected executable at invocation.
		if releaseToolEnabled(c, t.spec.ID) {
			continue
		}
		if err := checkImmutable(t.spec.Executable, true); err != nil {
			return err
		}
	}
	return nil
}

func validateDebugHome(path string, debug guestapi.Identity) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("debug host home: %w", err)
	}
	owner, ok := info.Sys().(*syscall.Stat_t)
	// A root debug process can use a private HOME owned by the publishing service.
	// Preserve its ownership so that service can atomically replace native files.
	root := debug.UID == 0 && debug.GID == 0
	if !ok || !info.IsDir() || (!root && (uint32(owner.Uid) != debug.UID || uint32(owner.Gid) != debug.GID)) || info.Mode().Perm()&0300 != 0300 {
		return errors.New("debug host home must be a writable directory owned by the debug identity")
	}
	if info.Mode().Perm()&0077 != 0 {
		return errors.New("debug host home must be private: set its permissions to 0700 before mounting it")
	}
	return nil
}

func checkTrustedParents(path string, agent guestapi.Identity) error {
	cur := "/"
	for _, part := range strings.Split(strings.TrimPrefix(filepath.Dir(path), "/"), "/") {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return err
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("workspace parent is not a trusted directory: %s", cur)
		}
		if cur == "/home/agent" && path == "/home/agent/workspace" {
			if st.Uid != agent.UID || st.Gid != agent.GID || fi.Mode().Perm()&022 != 0 {
				return fmt.Errorf("workspace parent is not agent-owned and private: %s", cur)
			}
			continue
		}
		if st.Uid != 0 || fi.Mode().Perm()&022 != 0 {
			return fmt.Errorf("workspace parent is not root-owned and immutable: %s", cur)
		}
	}
	return nil
}

func ensureDir(path string, uid, gid int, mode os.FileMode) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return fmt.Errorf("unsafe directory %q", path)
	}
	cur := "/"
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	for i, part := range parts {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if os.IsNotExist(err) {
			createMode := os.FileMode(0755)
			if i == len(parts)-1 {
				createMode = mode
			}
			if err = os.Mkdir(cur, createMode); err != nil {
				return err
			}
			if i < len(parts)-1 {
				if err = os.Chmod(cur, 0755); err != nil {
					return err
				}
			}
			fi, err = os.Lstat(cur)
		}
		if err != nil {
			return err
		}
		if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unsafe directory component %s", cur)
		}
		if i == len(parts)-1 {
			if err := os.Chown(cur, uid, gid); err != nil {
				return err
			}
			if err := os.Chmod(cur, mode); err != nil {
				return err
			}
		}
	}
	return nil
}

// Reuse a base image account with the host owner's numeric identity when
// present; tool execution sets HOME explicitly to the admitted debug mount.
func ensureDebugAccount(id guestapi.Identity, home string) error {
	f, err := openAccountFile("/etc/passwd", 0)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Split(line, ":")
		if len(fields) < 7 {
			continue
		}
		uid, err := strconv.ParseUint(fields[2], 10, 32)
		if err != nil || uid != uint64(id.UID) {
			continue
		}
		gid, err := strconv.ParseUint(fields[3], 10, 32)
		if err != nil || gid != uint64(id.GID) {
			return fmt.Errorf("existing UID %d has a different GID", id.UID)
		}
		return nil
	}
	return ensureAccount("cellbox-debug", id, home)
}

func ensureAccount(name string, id guestapi.Identity, home string) error {
	if err := ensureGroup(name, id.GID); err != nil {
		return err
	}
	f, err := openAccountFile("/etc/passwd", 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if _, err := f.Seek(0, 0); err != nil {
		return err
	}
	existing, err := checkPasswd(f, name, id, home)
	if err != nil {
		return err
	}
	if existing {
		return nil
	}
	_, err = f.WriteString(fmt.Sprintf("%s:x:%d:%d:Cellbox guest:%s:/sbin/nologin\n", name, id.UID, id.GID, home))
	if err != nil {
		return err
	}
	return f.Sync()
}

func checkPasswd(r io.Reader, name string, id guestapi.Identity, home string) (bool, error) {
	existing := false
	s := bufio.NewScanner(r)
	for s.Scan() {
		fields := strings.Split(s.Text(), ":")
		if len(fields) < 7 {
			continue
		}
		uid, _ := strconv.ParseUint(fields[2], 10, 32)
		if fields[0] == name {
			if existing || uid != uint64(id.UID) || fields[3] != strconv.FormatUint(uint64(id.GID), 10) || fields[5] != home || fields[6] != "/sbin/nologin" {
				return false, fmt.Errorf("account %s conflicts", name)
			}
			existing = true
		}
		if uid == uint64(id.UID) && fields[0] != name {
			return false, fmt.Errorf("UID %d already belongs to %s", id.UID, fields[0])
		}
	}
	return existing, s.Err()
}

func ensureGroup(name string, gid uint32) error {
	f, err := openAccountFile("/etc/group", 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if _, err := f.Seek(0, 0); err != nil {
		return err
	}
	existing, err := checkGroup(f, name, gid)
	if err != nil {
		return err
	}
	if existing {
		return nil
	}
	_, err = f.WriteString(fmt.Sprintf("%s:x:%d:\n", name, gid))
	if err != nil {
		return err
	}
	return f.Sync()
}

func openAccountFile(path string, owner uint32) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_APPEND|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0644)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.Mode().IsRegular() || st.Uid != owner || fi.Mode().Perm()&022 != 0 {
		f.Close()
		return nil, fmt.Errorf("unsafe account file %s", path)
	}
	if err := f.Chmod(0644); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func checkGroup(r io.Reader, name string, gid uint32) (bool, error) {
	existing := false
	s := bufio.NewScanner(r)
	for s.Scan() {
		fields := strings.Split(s.Text(), ":")
		if len(fields) < 3 {
			continue
		}
		n, _ := strconv.ParseUint(fields[2], 10, 32)
		if fields[0] == name {
			if existing || n != uint64(gid) {
				return false, fmt.Errorf("group %s conflicts", name)
			}
			existing = true
		}
		if n == uint64(gid) && fields[0] != name {
			return false, fmt.Errorf("GID %d already belongs to %s", gid, fields[0])
		}
	}
	return existing, s.Err()
}
