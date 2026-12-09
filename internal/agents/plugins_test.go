package agents

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jingyugao/cell-box/api/agentconfig"
	"golang.org/x/sys/unix"
)

const pluginPolicy = "etc/claude-code/managed-settings.d/50-cellbox-plugins.json"
const demoPlugin = `{"id":"demo","marketplace":"team","path":"plugins/team/tools/demo","digest":"sha256:7091551dacf0b7169ecc9fcadf17a3e291097048bfa1e6e34fd817b83761f244","enabled":true}`
const demoCatalog = `{"name":"team","owner":{"name":"fixture"},"plugins":[{"name":"demo","source":"./tools/demo"}]}`

func pluginManifest(t *testing.T, entry string) agentconfig.Manifest {
	t.Helper()
	m, err := agentconfig.Parse([]byte(`{"apiVersion":"agents.cellbox.io/v1alpha1","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{"agents":{"claudeCode":{"plugins":[` + entry + `]}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestMountedClaudePluginPolicy(t *testing.T) {
	const child = "CELLBOX_TEST_PLUGIN_MOUNT"
	const release = "/plugin-release"
	if os.Getenv(child) == "" {
		dir := t.TempDir()
		src := filepath.Join(dir, "release")
		p := filepath.Join(src, "plugins/team/tools/demo")
		writeFixture(t, filepath.Join(p, ".claude-plugin/plugin.json"), "{\"name\":\"demo\"}\n", 0644)
		writeFixture(t, filepath.Join(p, "worker"), "#!/bin/sh\nexit 0\n", 0755)
		if err := os.Mkdir(filepath.Join(p, "empty"), 0755); err != nil {
			t.Fatal(err)
		}
		writeFixture(t, filepath.Join(src, "plugins/team/.claude-plugin/marketplace.json"), demoCatalog, 0644)
		writeFixture(t, filepath.Join(src, "claude/VERSION"), "2.1.328\n", 0644)
		writeFixture(t, filepath.Join(src, "claude/claude"), "", 0755)
		if err := ValidateRelease(pluginManifest(t, demoPlugin), src); err == nil {
			t.Fatal("accepted writable release")
		}
		bwrap, err := exec.LookPath("bwrap")
		if err != nil {
			t.Skip("read-only mount test requires bubblewrap")
		}
		cmd := exec.Command(bwrap,
			"--ro-bind", "/usr", "/usr", "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
			"--dev", "/dev", "--proc", "/proc", "--bind", dir, "/tmp", "--ro-bind", src, release,
			"--ro-bind", os.Args[0], "/plugin-test",
			"--setenv", "TMPDIR", "/tmp", "--setenv", "GOTMPDIR", "/tmp", "--setenv", child, "1",
			"/plugin-test", "-test.run=^TestMountedClaudePluginPolicy$", "-test.v")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	m := pluginManifest(t, demoPlugin)
	target := t.TempDir()
	if err := os.Chmod(target, 0700); err != nil {
		t.Fatal(err)
	}
	settings := filepath.Join(target, pluginPolicy)
	const operator = `{"enabledPlugins":{"operator@other":true},"hooks":{"Stop":[]}}`
	writeFixture(t, filepath.Join(target, claudeFile), operator, 0644)
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(settings)
	if err != nil {
		t.Fatal(err)
	}
	var policy struct {
		Enabled map[string]bool                                           `json:"enabledPlugins"`
		Markets map[string]struct{ Source struct{ Source, Path string } } `json:"extraKnownMarketplaces"`
	}
	if err := json.Unmarshal(data, &policy); err != nil {
		t.Fatal(err)
	}
	src := policy.Markets["team"].Source
	if !policy.Enabled["demo@team"] || src.Source != "directory" || src.Path != release+"/plugins/team" {
		t.Fatalf("wrong policy: %s", data)
	}
	before, err := os.Stat(settings)
	if err != nil {
		t.Fatal(err)
	}
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(settings)
	if err != nil || !os.SameFile(before, after) {
		t.Fatal("rewrote identical policy")
	}
	if body, err := os.ReadFile(filepath.Join(target, claudeFile)); err != nil || string(body) != operator {
		t.Fatalf("changed operator settings: %s, %v", body, err)
	}

	// /tmp/release is the publisher's writable view of the same test mount.
	p := "/tmp/release/plugins/team/tools/demo"
	index := "/tmp/release/plugins/team/.claude-plugin/marketplace.json"
	t.Run("linked ancestor", func(t *testing.T) {
		parent := filepath.Dir(p)
		if err := os.Rename(parent, parent+"-real"); err != nil {
			t.Fatal(err)
		}
		defer os.Rename(parent+"-real", parent)
		if err := os.Symlink("tools-real", parent); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(parent)
		called := false
		err := MaterializeAfterSetup(m, release, target, func() error { called = true; return nil })
		if err == nil || called {
			t.Fatalf("linked ancestor reached setup: called=%v err=%v", called, err)
		}
	})
	for _, tc := range []struct{ name, path, body string }{
		{"changed bytes", p + "/worker", "modified"},
		{"invalid runtime", "/tmp/release/claude/VERSION", "2.0.0"},
		{"remote catalog", index, strings.Replace(demoCatalog, `"./tools/demo"`, `{"source":"github","repo":"other/example"}`, 1)},
		{"different directory", index, strings.Replace(demoCatalog, "./tools/demo", "./other", 1)},
		{"catalog injects hook", index, strings.Replace(demoCatalog, `"source":`, `"hooks":{},"source":`, 1)},
		{"undeclared entry", index, strings.Replace(demoCatalog, `}]}`, `},{"name":"other","source":"./other"}]}`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev, err := os.ReadFile(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(tc.path, []byte(tc.body), 0644); err != nil {
				t.Fatal(err)
			}
			defer os.WriteFile(tc.path, prev, 0644)
			if err := Materialize(m, release, target); err == nil {
				t.Fatal("accepted invalid release")
			}
			if body, _ := os.ReadFile(settings); !bytes.Equal(data, body) {
				t.Fatal("changed policy on failure")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		create func(string) error
	}{
		{"symlink", func(path string) error { return os.Symlink("/etc/passwd", path) }},
		{"hardlink", func(path string) error { return os.Link(p+"/worker", path) }},
		{"fifo", func(path string) error { return unix.Mkfifo(path, 0644) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := p + "/empty/invalid"
			if err := tc.create(path); err != nil {
				t.Fatal(err)
			}
			defer os.Remove(path)
			if err := ValidateRelease(m, release); err == nil {
				t.Fatal("accepted unsafe tree")
			}
		})
	}
	for _, mode := range []os.FileMode{0777, 0755 | os.ModeSetuid} {
		if err := os.Chmod(p+"/worker", mode); err != nil {
			t.Fatal(err)
		}
		if err := ValidateRelease(m, release); err == nil {
			t.Fatal("accepted unsafe mode")
		}
	}
	if err := os.Chmod(p+"/worker", 0755); err != nil {
		t.Fatal(err)
	}
	disabled := pluginManifest(t, strings.Replace(demoPlugin, "true", "false", 1))
	if err := os.WriteFile(p+"/worker", []byte("modified"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := Materialize(disabled, release, target); err == nil {
		t.Fatal("did not verify disabled plugin")
	}
	if err := os.WriteFile(p+"/worker", []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := Materialize(disabled, release, target); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(settings)
	if err != nil || !bytes.Contains(body, []byte(`"demo@team": false`)) || bytes.Contains(body, []byte(release)) {
		t.Fatalf("disabled policy: %s, %v", body, err)
	}
	m.Spec.Agents.ClaudeCode = nil
	m.Spec.Agents.Codex = &agentconfig.CodexConfig{}
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(settings); !os.IsNotExist(err) {
		t.Fatalf("stale managed policy: %v", err)
	}
}
