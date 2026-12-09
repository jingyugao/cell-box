// Package agents installs the native configuration of a mounted release.
package agents

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/jingyugao/cell-box/api/agentconfig"
	"github.com/jingyugao/cell-box/internal/agents/claudecode"
	"github.com/jingyugao/cell-box/internal/agents/codex"
	"golang.org/x/sys/unix"
)

const (
	maxSettingsBytes  = 1 << 20
	managedHookPrefix = "cellbox:"
)

type nativeConfig struct {
	agent, path string
	events      map[string][]agentconfig.Hook
	plugins     agentconfig.ClaudePlugins
}

func configs(m agentconfig.Manifest) []nativeConfig {
	codexConfig := nativeConfig{agent: "codex", path: codex.ConfigPath}
	claudeConfig := nativeConfig{agent: "claudeCode", path: claudecode.ConfigPath}
	pluginConfig := nativeConfig{path: claudecode.PluginConfigPath}
	if c := m.Spec.Agents.Codex; c != nil {
		codexConfig.events = codex.Events(*c)
	}
	if c := m.Spec.Agents.ClaudeCode; c != nil {
		claudeConfig.events = claudecode.Events(*c)
		pluginConfig.plugins = c.Plugins
	}
	return []nativeConfig{codexConfig, claudeConfig, pluginConfig}
}

func openRoot(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, fmt.Errorf("root must be a clean absolute path: %q", path)
	}
	f, _, err := openTrusted(unix.AT_FDCWD, path, unix.O_DIRECTORY)
	return f, err
}

// The Guest runs as root. Temporary roots run under their test process owner.
// Pin each directory while opening its child and never follow a link.
func openTrusted(base int, name string, flags uint64) (*os.File, os.FileInfo, error) {
	resolve := uint64(unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS)
	if base != unix.AT_FDCWD {
		resolve |= unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV
	}
	fd, err := unix.Openat2(base, name, &unix.OpenHow{
		Flags: flags | unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: resolve,
	})
	if err != nil {
		return nil, nil, &os.PathError{Op: "open", Path: name, Err: err}
	}
	f := os.NewFile(uintptr(fd), name)
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	mode := info.Mode()
	if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || mode.Perm()&0022 != 0 ||
		(flags&unix.O_DIRECTORY == 0 && !mode.IsRegular()) {
		f.Close()
		return nil, nil, fmt.Errorf("unsafe owner, permissions or file type for %s", name)
	}
	return f, info, nil
}

func directoryAt(root *os.File, path string, create bool) (*os.File, error) {
	return directoryAtChecked(root, path, create, nil)
}

func directoryAtChecked(root *os.File, path string, create bool, check func(*os.File, os.FileInfo) error) (*os.File, error) {
	dir, info, err := openTrusted(int(root.Fd()), ".", unix.O_DIRECTORY)
	if err == nil && check != nil {
		if err = check(dir, info); err != nil {
			dir.Close()
			return nil, err
		}
	}
	if err != nil || path == "." {
		return dir, err
	}
	for part := range strings.SplitSeq(path, "/") {
		fd := int(dir.Fd())
		next, info, err := openTrusted(fd, part, unix.O_DIRECTORY)
		if create && errors.Is(err, os.ErrNotExist) {
			err = unix.Mkdirat(fd, part, 0755)
			if err == nil {
				err = dir.Sync()
			}
			if err == nil || errors.Is(err, os.ErrExist) {
				next, info, err = openTrusted(fd, part, unix.O_DIRECTORY)
			}
		}
		dir.Close()
		if err != nil {
			return nil, err
		}
		if check != nil {
			if err := check(next, info); err != nil {
				next.Close()
				return nil, err
			}
		}
		dir = next
	}
	return dir, nil
}

// The Agent identity is configurable; require every class to have execute or
// search permission and reject ACLs that can override those mode bits.
func checkAgentExecute(f *os.File, info os.FileInfo) error {
	_, aclErr := unix.Fgetxattr(int(f.Fd()), "system.posix_acl_access", nil)
	if info.Mode().Perm()&0111 != 0111 || (aclErr != unix.ENODATA && aclErr != unix.ENOTSUP && aclErr != unix.EOPNOTSUPP) {
		return fmt.Errorf("%s must be executable by all permission classes without an extended ACL", f.Name())
	}
	return nil
}

// ValidateRelease checks all executable inputs before a legacy setup entry is
// allowed to change managed settings. Materialize also performs this preflight.
func ValidateRelease(m agentconfig.Manifest, releaseRoot string) error {
	return validateRelease(m, releaseRoot, false)
}

// ValidateMountedRelease performs the same checks for a host-published release
// that the runtime will expose to the Guest through a read-only mount. The
// control plane must own the host directory and its publication.
func ValidateMountedRelease(m agentconfig.Manifest, releaseRoot string) error {
	return validateRelease(m, releaseRoot, true)
}

func validateRelease(m agentconfig.Manifest, releaseRoot string, mountedReadOnly bool) error {
	if err := m.Validate(); err != nil {
		return err
	}
	root, err := openRoot(releaseRoot)
	if err != nil {
		return err
	}
	defer root.Close()
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(root.Fd()), &fs); err != nil {
		return err
	}
	paths := make(map[string]bool)
	for _, file := range configs(m) {
		for _, hooks := range file.events {
			for _, hook := range hooks {
				paths[hook.Handler] = true
			}
		}
	}
	if len(paths) != 0 {
		paths["bin/node"] = true
	}
	if len(m.Spec.Cmd) != 0 {
		paths[m.Spec.Cmd[0]] = true
	}
	for _, path := range slices.Sorted(maps.Keys(paths)) {
		isCmd := len(m.Spec.Cmd) > 0 && path == m.Spec.Cmd[0]
		var checkDir func(*os.File, os.FileInfo) error
		if isCmd {
			checkDir = checkAgentExecute
		}
		dir, err := directoryAtChecked(root, filepath.Dir(path), false, checkDir)
		if err != nil {
			return fmt.Errorf("verify release entry %s: %w", path, err)
		}
		f, info, err := openTrusted(int(dir.Fd()), filepath.Base(path), 0)
		dir.Close()
		if err != nil {
			return fmt.Errorf("verify release entry %s: %w", path, err)
		}
		mode := info.Mode().Perm()
		if isCmd {
			if err := checkAgentExecute(f, info); err != nil {
				f.Close()
				return fmt.Errorf("verify release entry %s: %w", path, err)
			}
		}
		f.Close()
		// Published Harness images use 0644/0755 on a read-only mount.
		if mode&0200 != 0 && fs.Flags&unix.ST_RDONLY == 0 && !mountedReadOnly {
			return fmt.Errorf("release entry %s is writable", path)
		}
		if path == "bin/node" && mode&0111 == 0 {
			return errors.New("release bin/node is not executable")
		}
	}
	if c := m.Spec.Agents.ClaudeCode; c != nil {
		return validateReleasedPlugins(root, c.Plugins, fs.Flags&unix.ST_RDONLY != 0 || mountedReadOnly)
	}
	return nil
}

// Materialize installs the selected manifest after preflighting every input.
func Materialize(m agentconfig.Manifest, releaseRoot, targetRoot string) error {
	return MaterializeAfterSetup(m, releaseRoot, targetRoot, nil)
}

// MaterializeAfterSetup verifies the immutable release once, then merges settings
// after the optional image-owned installer has finished writing its hooks.
func MaterializeAfterSetup(m agentconfig.Manifest, releaseRoot, targetRoot string, setup func() error) error {
	if err := ValidateRelease(m, releaseRoot); err != nil {
		return err
	}
	if setup != nil {
		if err := setup(); err != nil {
			return err
		}
	}
	return writeConfigs(configs(m), releaseRoot, targetRoot, m.Metadata.Name)
}

// ClearPluginSettings retires the owned fragment when selecting a legacy release.
func ClearPluginSettings(targetRoot string) error {
	if _, err := os.Lstat(filepath.Join(targetRoot, claudecode.PluginConfigPath)); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return writeConfigs([]nativeConfig{{path: claudecode.PluginConfigPath}}, "", targetRoot, "")
}

// SettingsChange captures only the settings files owned by the materializer.
type SettingsChange struct {
	Path          string
	Before, After settingsImage
}

type settingsImage struct {
	Exists bool
	Data   []byte
	Mode   os.FileMode
	GID    int
}

func withSettingsRoot(targetRoot string, f func(*os.File) error) error {
	root, err := openRoot(targetRoot)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := unix.Flock(int(root.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("lock agent settings under %s: %w", targetRoot, err)
	}
	return f(root)
}

func writeConfigs(files []nativeConfig, releaseRoot, targetRoot, manifestName string) error {
	return withSettingsRoot(targetRoot, func(root *os.File) error {
		changes, err := planConfigs(root, files, releaseRoot, manifestName)
		if err != nil {
			return err
		}
		return applySettings(root, changes, false)
	})
}

// PlanSettings prepares an update without changing the installed settings.
func PlanSettings(m agentconfig.Manifest, releaseRoot, targetRoot string) ([]SettingsChange, error) {
	if err := ValidateRelease(m, releaseRoot); err != nil {
		return nil, err
	}
	var changes []SettingsChange
	err := withSettingsRoot(targetRoot, func(root *os.File) error {
		var err error
		changes, err = planConfigs(root, configs(m), releaseRoot, m.Metadata.Name)
		return err
	})
	return changes, err
}

func planConfigs(root *os.File, files []nativeConfig, releaseRoot, manifestName string) ([]SettingsChange, error) {
	var changes []SettingsChange
	for _, cfg := range files {
		before, err := settingsAt(root, cfg.path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", cfg.path, err)
		}
		if cfg.events == nil && len(cfg.plugins) == 0 && !before.Exists {
			continue
		}
		data, err := cfg.merge(before.Data, releaseRoot, manifestName)
		if err != nil {
			return nil, fmt.Errorf("merge %s: %w", cfg.path, err)
		}
		if len(data) > maxSettingsBytes {
			return nil, fmt.Errorf("%s exceeds %d bytes", cfg.path, maxSettingsBytes)
		}
		after := before
		after.Data, after.Exists = data, data != nil
		if after.Exists && !before.Exists {
			after.Mode, after.GID = 0644, os.Getegid()
		}
		if !sameSettings(before, after) {
			changes = append(changes, SettingsChange{cfg.path, before, after})
		}
	}
	return changes, nil
}

func settingsAt(root *os.File, path string) (settingsImage, error) {
	dir, err := directoryAt(root, filepath.Dir(path), false)
	if errors.Is(err, os.ErrNotExist) {
		return settingsImage{}, nil
	}
	if err != nil {
		return settingsImage{}, err
	}
	defer dir.Close()
	data, info, err := readSettings(dir, filepath.Base(path))
	if err != nil || info == nil {
		return settingsImage{}, err
	}
	return settingsImage{true, data, info.Mode().Perm(), int(info.Sys().(*syscall.Stat_t).Gid)}, nil
}

func sameSettings(a, b settingsImage) bool {
	return a.Exists == b.Exists && (!a.Exists || a.Mode == b.Mode && a.GID == b.GID && bytes.Equal(a.Data, b.Data))
}

// ApplySettings can replay a partial update or restore its before-images. It
// refuses to overwrite an intervening edit.
func ApplySettings(targetRoot string, changes []SettingsChange, restore bool) error {
	if len(changes) == 0 {
		return nil
	}
	return withSettingsRoot(targetRoot, func(root *os.File) error {
		return applySettings(root, changes, restore)
	})
}

func applySettings(root *os.File, changes []SettingsChange, restore bool) error {
	var result error
	for _, change := range changes {
		err := applySetting(root, change, restore)
		if err != nil {
			result = errors.Join(result, fmt.Errorf("%s: %w", change.Path, err))
			if !restore {
				break
			}
		}
	}
	return result
}

func applySetting(root *os.File, change SettingsChange, restore bool) error {
	switch change.Path {
	case codex.ConfigPath, claudecode.ConfigPath, claudecode.PluginConfigPath:
	default:
		return errors.New("invalid managed settings path")
	}
	from, to := change.Before, change.After
	if restore {
		from, to = to, from
	}
	current, err := settingsAt(root, change.Path)
	if err != nil || sameSettings(current, to) {
		return err
	}
	if !sameSettings(current, from) {
		return errors.New("managed settings changed during switch")
	}
	dir, err := directoryAt(root, filepath.Dir(change.Path), to.Exists)
	if err != nil {
		return err
	}
	defer dir.Close()
	name := filepath.Base(change.Path)
	if !to.Exists {
		if err := unix.Unlinkat(int(dir.Fd()), name, 0); err != nil {
			return err
		}
		return dir.Sync()
	}
	return replaceSettings(dir, name, to)
}

func readSettings(dir *os.File, name string) ([]byte, os.FileInfo, error) {
	f, info, err := openTrusted(int(dir.Fd()), name, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSettingsBytes+1))
	if len(data) > maxSettingsBytes {
		return nil, nil, errors.New("existing settings exceed size limit")
	}
	return data, info, err
}

func (c nativeConfig) merge(old []byte, release, manifest string) ([]byte, error) {
	if c.path == claudecode.PluginConfigPath {
		return claudecode.PluginSettings(c.plugins, release)
	}
	doc := make(map[string]any)
	if old != nil {
		dec := json.NewDecoder(bytes.NewReader(old))
		dec.UseNumber() // unmanaged settings can contain integers larger than 2^53
		if !json.Valid(old) || dec.Decode(&doc) != nil || doc == nil {
			return nil, errors.New("existing settings must be a JSON object")
		}
	}
	events := make(map[string]any)
	if value, exists := doc["hooks"]; exists {
		var ok bool
		if events, ok = value.(map[string]any); !ok {
			return nil, errors.New("existing hooks must be an object")
		}
	}
	for event, hooks := range c.events {
		if _, exists := events[event]; !exists && len(hooks) != 0 {
			events[event] = []any{}
		}
	}
	changed := old == nil
	for _, event := range slices.Sorted(maps.Keys(events)) {
		groups, ok := events[event].([]any)
		if !ok {
			return nil, fmt.Errorf("%s hook groups must be an array", event)
		}
		prefix := managedHookPrefix + manifest + "/" + c.agent + "/" + event + "/"
		merged, updated, err := mergeGroups(groups, c.events[event], prefix, release)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", event, err)
		}
		if !updated {
			continue
		}
		changed = true
		if len(merged) == 0 {
			delete(events, event)
		} else {
			events[event] = merged
		}
	}
	if !changed {
		return old, nil
	}
	doc["hooks"] = events
	data, err := json.MarshalIndent(doc, "", "  ")
	return append(data, '\n'), err
}

func quote(word string) string { return "'" + strings.ReplaceAll(word, "'", `'\''`) + "'" }

func mergeGroups(groups []any, hooks []agentconfig.Hook, prefix, release string) ([]any, bool, error) {
	changed := len(hooks) != 0
	kept := make([]any, 0, len(groups)+len(hooks))
	for _, value := range groups {
		group, _ := value.(map[string]any)
		children, ok := group["hooks"].([]any)
		if !ok {
			return nil, false, errors.New("existing hook group must contain a hooks array")
		}
		remaining := slices.DeleteFunc(children, func(child any) bool {
			handler, _ := child.(map[string]any)
			tag, _ := handler["statusMessage"].(string)
			return strings.HasPrefix(tag, managedHookPrefix)
		})
		if len(remaining) != len(children) {
			changed = true
			if len(remaining) == 0 {
				continue
			}
			group["hooks"] = remaining
		}
		kept = append(kept, group)
	}
	node := quote(filepath.Join(release, "bin/node"))
	for _, h := range hooks {
		command := map[string]any{"type": "command", "statusMessage": prefix + h.Name,
			"command": node + " " + quote(filepath.Join(release, h.Handler)), "timeout": h.TimeoutSeconds}
		group := map[string]any{"hooks": []any{command}}
		if h.Match != "" {
			group["matcher"] = h.Match
		}
		kept = append(kept, group)
	}
	return kept, changed, nil
}

func replaceSettings(dir *os.File, name string, image settingsImage) error {
	fd := int(dir.Fd())
	tmp := "." + name + "." + rand.Text()
	n, err := unix.Openat(fd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(fd, tmp, 0)
	f := os.NewFile(uintptr(n), tmp)
	err = f.Chown(-1, image.GID)
	if err == nil {
		_, err = f.Write(image.Data)
	}
	if err == nil {
		err = f.Chmod(image.Mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := unix.Renameat(fd, tmp, fd, name); err != nil {
		return err
	}
	return unix.Fsync(fd)
}
