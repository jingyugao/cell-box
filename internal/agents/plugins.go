package agents

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"

	"github.com/Masterminds/semver/v3"
	"github.com/jingyugao/cell-box/api/agentconfig"
	"github.com/jingyugao/cell-box/internal/agents/claudecode"
	"golang.org/x/sys/unix"
	strictjson "sigs.k8s.io/json"
)

// Limits cover all declared trees together, including disabled plugins.
type pluginBudget struct {
	entries int
	bytes   int64
}

func checkPluginEntry(f *os.File, info os.FileInfo) error {
	mode := info.Mode()
	if mode&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 || mode.Perm()&0004 == 0 ||
		(mode.IsDir() && mode.Perm()&0001 == 0) || (!mode.IsDir() && info.Sys().(*syscall.Stat_t).Nlink != 1) {
		return fmt.Errorf("unsafe plugin entry %q", f.Name())
	}
	if mode.IsRegular() && mode.Perm()&0111 != 0 {
		_, err := unix.Fgetxattr(int(f.Fd()), "security.capability", nil)
		if !errors.Is(err, unix.ENODATA) && !errors.Is(err, unix.EOPNOTSUPP) {
			return fmt.Errorf("cannot establish absence of file capabilities on %q", f.Name())
		}
	}
	return nil
}

func pluginFile(root *os.File, name string) (*os.File, os.FileInfo, error) {
	dir, err := directoryAt(root, path.Dir(name), false)
	if err != nil {
		return nil, nil, err
	}
	defer dir.Close()
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), path.Base(name), &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, nil, fmt.Errorf("expected regular release file %q", name)
	}
	f, info, err := openTrusted(int(dir.Fd()), path.Base(name), 0)
	if err != nil {
		return nil, nil, err
	}
	if err := checkPluginEntry(f, info); err != nil {
		f.Close()
		return nil, nil, err
	}
	return f, info, nil
}

func readPluginMetadata(root *os.File, name string) ([]byte, error) {
	f, info, err := pluginFile(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info.Size() > maxSettingsBytes {
		return nil, fmt.Errorf("plugin metadata %q too large", name)
	}
	return io.ReadAll(io.LimitReader(f, maxSettingsBytes+1))
}

func pluginRuntimeVersion(root *os.File) (*semver.Version, error) {
	data, err := readPluginMetadata(root, "claude/VERSION")
	if err != nil {
		return nil, err
	}
	// The release publisher attests the version of its pinned binary. Never
	// execute a release program as Guest root to probe its version.
	f, info, err := pluginFile(root, "claude/claude")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info.Mode().Perm()&0001 == 0 {
		return nil, errors.New("release claude/claude is not executable by the agent")
	}
	return claudecode.PluginRuntimeVersion(string(data))
}

func validateReleasedPlugins(root *os.File, plugins agentconfig.ClaudePlugins, readOnly bool) error {
	if len(plugins) == 0 {
		return nil
	}
	if !readOnly {
		return errors.New("Claude plugins require a read-only release mount")
	}
	runtime, err := pluginRuntimeVersion(root)
	if err != nil {
		return err
	}
	markets := make(map[string]map[string]string)
	budget := pluginBudget{entries: 4096, bytes: 2 << 30}
	for _, p := range plugins {
		if err := validateReleasedPlugin(root, p, runtime, &budget); err != nil {
			return fmt.Errorf("plugin %q: %w", p.ID, err)
		}
		if markets[p.Marketplace] == nil {
			markets[p.Marketplace] = make(map[string]string)
		}
		markets[p.Marketplace][p.ID] = "./" + strings.TrimPrefix(p.Path, p.MarketplaceDir()+"/")
	}
	for _, name := range slices.Sorted(maps.Keys(markets)) {
		data, err := readPluginMetadata(root, path.Join("plugins", name, ".claude-plugin/marketplace.json"))
		if err != nil {
			return fmt.Errorf("marketplace %q: %w", name, err)
		}
		if err := validateCatalog(data, name, markets[name]); err != nil {
			return fmt.Errorf("marketplace %q: %w", name, err)
		}
	}
	return nil
}

func validateCatalog(data []byte, name string, expected map[string]string) error {
	// The native catalog can inject components or remote sources. Accept only
	// the local mappings approved by agent.yaml, even for a disabled entry.
	var catalog struct {
		Name  string `json:"name"`
		Owner struct {
			Name string `json:"name"`
		} `json:"owner"`
		Plugins []struct {
			Name   string `json:"name"`
			Source string `json:"source"`
		} `json:"plugins"`
	}
	fields, err := strictjson.UnmarshalStrict(data, &catalog)
	if err = errors.Join(err, errors.Join(fields...)); err != nil {
		return err
	}
	if catalog.Name != name || catalog.Owner.Name == "" || len(catalog.Plugins) != len(expected) {
		return errors.New("catalog does not match agent.yaml")
	}
	for _, entry := range catalog.Plugins {
		if source, ok := expected[entry.Name]; !ok || entry.Source != source {
			return fmt.Errorf("unapproved catalog entry %q", entry.Name)
		}
		delete(expected, entry.Name)
	}
	return nil
}

func validateReleasedPlugin(root *os.File, p agentconfig.ClaudePlugin, runtime *semver.Version, budget *pluginBudget) error {
	dir, err := directoryAt(root, p.Path, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	data, err := readPluginMetadata(dir, ".claude-plugin/plugin.json")
	if err != nil {
		return err
	}
	records := make(map[string]string)
	if err := scanPlugin(dir, ".", records, budget); err != nil {
		return err
	}
	h := sha256.New()
	for _, name := range slices.Sorted(maps.Keys(records)) {
		fmt.Fprintf(h, "%s\x00%s\n", name, records[name])
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != p.Digest {
		return fmt.Errorf("plugin digest mismatch: got %s", got)
	}
	return claudecode.ValidatePluginManifest(data, p.ID, runtime, func(rel string) bool { _, ok := records[rel]; return ok })
}

func scanPlugin(dir *os.File, prefix string, records map[string]string, budget *pluginBudget) error {
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if err := checkPluginEntry(dir, info); err != nil {
		return err
	}
	budget.entries--
	if budget.entries < 0 {
		return errors.New("plugin entry limit exceeded")
	}
	records[prefix] = fmt.Sprintf("d\x00%04o\x00-", info.Mode().Perm())
	children, err := dir.ReadDir(budget.entries + 1)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if len(children) > budget.entries {
		return errors.New("plugin entry limit exceeded")
	}
	for _, e := range children {
		name := e.Name()
		if !utf8.ValidString(name) || strings.ContainsRune(name, '\\') || strings.IndexFunc(name, unicode.IsControl) >= 0 {
			return fmt.Errorf("invalid plugin filename %q", name)
		}
		rel := path.Join(prefix, name)
		if len(rel) > 4095 || strings.Count(rel, "/") >= 64 {
			return errors.New("plugin path exceeds release limits")
		}
		if e.IsDir() {
			child, _, err := openTrusted(int(dir.Fd()), name, unix.O_DIRECTORY)
			if err != nil {
				return err
			}
			err = scanPlugin(child, rel, records, budget)
			child.Close()
			if err != nil {
				return err
			}
			continue
		}
		if !e.Type().IsRegular() {
			return fmt.Errorf("plugin entry %q is not a regular file", rel)
		}
		f, info, err := openTrusted(int(dir.Fd()), name, 0)
		if err != nil {
			return err
		}
		budget.entries--
		budget.bytes -= info.Size()
		if budget.entries < 0 || budget.bytes < 0 {
			f.Close()
			return errors.New("plugin tree exceeds release limits")
		}
		h := sha256.New()
		if err = checkPluginEntry(f, info); err == nil {
			_, err = io.CopyN(h, f, info.Size())
		}
		f.Close()
		if err != nil {
			return err
		}
		records[rel] = fmt.Sprintf("f\x00%04o\x00%x", info.Mode().Perm(), h.Sum(nil))
	}
	return nil
}
