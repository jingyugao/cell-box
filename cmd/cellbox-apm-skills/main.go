//go:build linux

// Command cellbox-apm-skills exports frozen, vendored Skills as a JSON file map.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	yaml "sigs.k8s.io/yaml/goyaml.v3"
)

const apmVersion = "0.40.1"

var (
	slug   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	header = regexp.MustCompile("(?s)^\uFEFF?---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|$)")
)

// The YAML decoder otherwise coerces numbers and booleans to strings.
type text string

func (t *text) UnmarshalYAML(node *yaml.Node) error {
	if node.ShortTag() != "!!str" {
		return errors.New("expected a string")
	}
	*t = text(node.Value)
	return nil
}

type manifest struct {
	Name         string
	Version      string
	Description  text
	Targets      []string
	Dependencies struct{ APM []string }
}

type lock struct {
	Format       string `yaml:"lockfile_version"`
	Version      string `yaml:"apm_version"`
	Dependencies []struct {
		Name   string
		Source string
		Type   string            `yaml:"package_type"`
		Path   string            `yaml:"local_path"`
		Hashes map[string]string `yaml:"deployed_file_hashes"`
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 3 {
		return errors.New("usage: cellbox-apm-skills <apm-dir> <project> <lock-sha256>")
	}
	dist, err := filepath.Abs(args[0])
	if err != nil {
		return err
	}
	project, err := os.OpenRoot(args[1])
	if err != nil {
		return err
	}
	defer project.Close()
	stage, err := os.MkdirTemp("", "cellbox-apm-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	files, err := export(project, stage, args[2], func() error { return install(dist, stage) })
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stderr).Encode(map[string]string{"lockSha256": args[2]}); err != nil {
		return err
	}
	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)
	return out.Encode(map[string]any{"files": files})
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

// Keep user configuration and unlisted files out of the installer's writable snapshot.
func export(project *os.Root, stage, pin string, installFrozen func() error) (map[string]string, error) {
	snapshot := func(path string) ([]byte, error) {
		data, err := read(project, path)
		if err != nil {
			return nil, err
		}
		target := filepath.Join(stage, path)
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return nil, err
		}
		return data, os.WriteFile(target, data, 0600)
	}
	raw, err := snapshot("apm.lock.yaml")
	if err != nil {
		return nil, err
	}
	if digest(raw) != pin {
		return nil, errors.New("APM lock digest mismatch")
	}
	var locked lock
	if yaml.Unmarshal(raw, &locked) != nil || locked.Format != "4" || locked.Version != apmVersion ||
		len(locked.Dependencies) == 0 || len(locked.Dependencies) > 64 {
		return nil, errors.New("expected APM 0.40.1 lock v4 with 1 to 64 dependencies")
	}
	data, err := snapshot("apm.yml")
	if err != nil {
		return nil, err
	}
	var root manifest
	if !validManifest(data, &root) || len(root.Dependencies.APM) != len(locked.Dependencies) {
		return nil, errors.New("project manifest does not match lock")
	}
	files := make(map[string]string)
	for _, dep := range locked.Dependencies {
		base := "vendor/" + dep.Name
		path := "skills/" + dep.Name + "/SKILL.md"
		if !slug.MatchString(dep.Name) || dep.Source != "local" || dep.Type != "skill_bundle" ||
			dep.Path != "./"+base || !slices.Contains(root.Dependencies.APM, dep.Path) || len(dep.Hashes) != 2 {
			return nil, errors.New("expected local vendor/<name> Skill dependencies for Claude and Codex")
		}
		if _, exists := files[path]; exists {
			return nil, errors.New("duplicate Skill: " + dep.Name)
		}
		if !exactEntries(project, base, "apm.yml", "skills") || !exactEntries(project, base+"/skills", dep.Name) ||
			!exactEntries(project, base+"/skills/"+dep.Name, "SKILL.md") {
			return nil, errors.New("only single-file Skill packages are supported: " + dep.Name)
		}
		data, err := snapshot(base + "/apm.yml")
		if err != nil {
			return nil, err
		}
		var pkg manifest
		if !validManifest(data, &pkg) || pkg.Name != dep.Name || len(pkg.Dependencies.APM) != 0 {
			return nil, errors.New("invalid Skill manifest: " + dep.Name)
		}
		skill, err := snapshot(base + "/" + path)
		if err != nil {
			return nil, err
		}
		match := header.FindSubmatch(skill)
		var meta struct{ Name, Description text }
		if match == nil || !strictYAML(match[1], &meta) || string(meta.Name) != dep.Name || strings.TrimSpace(string(meta.Description)) == "" {
			return nil, errors.New("invalid Skill metadata: " + dep.Name)
		}
		files[path] = string(skill)
	}
	if err := installFrozen(); err != nil {
		return nil, err
	}
	installed, err := os.OpenRoot(stage)
	if err != nil {
		return nil, err
	}
	defer installed.Close()
	if after, err := read(installed, "apm.lock.yaml"); err != nil || !bytes.Equal(raw, after) {
		return nil, errors.New("APM changed the lock")
	}
	for _, dep := range locked.Dependencies {
		path := "skills/" + dep.Name + "/SKILL.md"
		for _, client := range []string{".agents/", ".claude/"} {
			target := client + path
			data, err := read(installed, target)
			if err != nil || dep.Hashes[target] != "sha256:"+digest(data) || string(data) != files[path] {
				return nil, errors.New("installed Skill differs from locked input: " + target)
			}
		}
	}
	return files, nil
}

func strictYAML(data []byte, out any) bool {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	return dec.Decode(out) == nil && dec.Decode(new(any)) == io.EOF
}

func validManifest(data []byte, m *manifest) bool {
	return strictYAML(data, m) && slug.MatchString(m.Name) && m.Version != "" &&
		len(m.Targets) == 2 && slices.Contains(m.Targets, "claude") && slices.Contains(m.Targets, "codex")
}

func exactEntries(root *os.Root, path string, names ...string) bool {
	dir, err := root.OpenFile(path, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return false
	}
	defer dir.Close()
	entries, err := dir.ReadDir(len(names) + 1)
	if err != nil || len(entries) != len(names) {
		return false
	}
	for _, e := range entries {
		if !slices.Contains(names, e.Name()) || e.Type()&os.ModeSymlink != 0 {
			return false
		}
	}
	return true
}

func read(root *os.Root, path string) ([]byte, error) {
	for dir := filepath.Dir(path); dir != "."; dir = filepath.Dir(dir) {
		if fi, err := root.Lstat(dir); err != nil || !fi.IsDir() {
			return nil, errors.New("invalid directory: " + dir)
		}
	}
	f, err := root.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Sys().(*syscall.Stat_t).Nlink != 1 {
		return nil, errors.New("expected a regular file with a single link: " + path)
	}
	const limit = 1 << 20
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) > limit || !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
		return nil, errors.New("expected UTF-8 input up to 1 MiB: " + path)
	}
	return b, nil
}

func install(dist, stage string) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	apm := func(args ...string) *exec.Cmd {
		sandbox := []string{
			"--die-with-parent", "--unshare-all", "--new-session", "--cap-drop", "ALL", "--clearenv",
			"--ro-bind", "/usr", "/usr", "--symlink", "usr/bin", "/bin", "--symlink", "usr/lib", "/lib",
			"--symlink", "usr/lib64", "/lib64", "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp",
			"--ro-bind", dist, "/tool", "--bind", stage, "/work", "--chdir", "/work",
			"--setenv", "HOME", "/tmp", "--setenv", "PATH", "/usr/bin:/bin", "--setenv", "APM_DISABLE_TELEMETRY", "1",
			"--", "/tool/apm",
		}
		cmd := exec.CommandContext(ctx, "/usr/bin/bwrap", append(sandbox, args...)...)
		cmd.Env = []string{}
		return cmd
	}
	version, err := apm("--version").Output()
	if err != nil {
		return fmt.Errorf("cannot start isolated APM: %w", err)
	}
	if !bytes.Contains(version, []byte("version "+apmVersion+" ")) {
		return errors.New("expected APM " + apmVersion)
	}
	if err := apm("install", "--frozen").Run(); err != nil {
		return fmt.Errorf("offline apm install --frozen failed: %w", err)
	}
	return nil
}
