package agents

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/jingyugao/cell-box/api/agentconfig"
	"golang.org/x/sys/unix"
)

const (
	codexFile  = "etc/codex/hooks.json"
	claudeFile = "etc/claude-code/managed-settings.json"
	handler    = "hooks/child's link.mjs"
)

func writeFixture(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func releaseFixture(t *testing.T) (agentconfig.Manifest, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "box's release")
	writeFixture(t, filepath.Join(root, "bin/node"), "#!/bin/sh\nprintf '%s\\n' \"$#\" \"$1\"\n", 0555)
	writeFixture(t, filepath.Join(root, handler), "", 0444)
	data := `apiVersion: agents.cellbox.io/v1alpha1
kind: AgentConfiguration
metadata: {name: product}
spec:
  agents:
    codex:
      hooks:
        sessionStart: [{name: link, match: startup, handler: hooks/child's link.mjs}]
        stop: [{name: link, handler: hooks/child's link.mjs}]
        sessionEnd: [{name: link, match: other, handler: hooks/child's link.mjs, timeoutSeconds: 2}]
    claudeCode:
      hooks:
        preToolUse: [{name: link, match: "Bash|Read", handler: hooks/child's link.mjs, timeoutSeconds: 7}]
`
	m, err := agentconfig.Parse([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return m, root
}

type hookGroup struct {
	Matcher *string          `json:"matcher"`
	Hooks   []map[string]any `json:"hooks"`
}

func readConfig(t *testing.T, path string) ([]byte, map[string][]hookGroup) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct{ Hooks map[string][]hookGroup }
	if err := json.Unmarshal(data, &cfg); err != nil {
		t.Fatal(err)
	}
	return data, cfg.Hooks
}

func TestMaterializeNativeCommandsAndMerge(t *testing.T) {
	m, release := releaseFixture(t)
	target := t.TempDir()
	codexPath, claudePath := filepath.Join(target, codexFile), filepath.Join(target, claudeFile)
	writeFixture(t, codexPath, `{"description":"owner","hooks":{"Stop":[{"hooks":[{"type":"command","command":"hindsight-retain","timeout":29,"async":true}]}],"OtherEvent":[]}}`, 0644)
	writeFixture(t, claudePath, `{"permissions":{"allow":["Read"]},"budget":9007199254740993,"hooks":{"PreToolUse":[{"matcher":"Write","hooks":[{"type":"http","url":"https://example.test/hook"}]}]}}`, 0600)
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	gid := os.Getegid()
	for _, g := range groups {
		if g != gid {
			gid = g
			break
		}
	}
	if err := os.Chown(claudePath, -1, gid); err != nil {
		t.Fatal(err)
	}
	prior, err := os.Stat(claudePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	codexData, cx := readConfig(t, codexPath)
	claudeData, cc := readConfig(t, claudePath)
	if _, ok := cx["OtherEvent"]; !ok || len(cx) != 4 || len(cc) != 1 {
		t.Fatalf("unexpected native events: %v, %v", cx, cc)
	}
	if len(cx["Stop"]) != 2 || cx["Stop"][0].Hooks[0]["command"] != "hindsight-retain" || cx["Stop"][0].Hooks[0]["async"] != true ||
		len(cc["PreToolUse"]) != 2 || cc["PreToolUse"][0].Hooks[0]["type"] != "http" ||
		!bytes.Contains(codexData, []byte(`"owner"`)) || !bytes.Contains(claudeData, []byte(`"Read"`)) || !bytes.Contains(claudeData, []byte("9007199254740993")) {
		t.Fatalf("lost unmanaged configuration: %s\n%s", codexData, claudeData)
	}
	quotedRoot := filepath.Join(filepath.Dir(release), `box'\''s release`)
	wantCommand := "'" + quotedRoot + "/bin/node' '" + quotedRoot + `/hooks/child'\''s link.mjs'`
	for _, tc := range []struct {
		event, matcher string
		groups         []hookGroup
		timeout        float64
	}{
		{"SessionStart", "startup", cx["SessionStart"], 5}, {"Stop", "", cx["Stop"][1:], 5},
		{"SessionEnd", "other", cx["SessionEnd"], 2}, {"PreToolUse", "Bash|Read", cc["PreToolUse"][1:], 7},
	} {
		if len(tc.groups) != 1 || len(tc.groups[0].Hooks) != 1 {
			t.Fatalf("wrong %s groups: %+v", tc.event, tc.groups)
		}
		g := tc.groups[0]
		h := g.Hooks[0]
		if (tc.matcher == "" && g.Matcher != nil) || (tc.matcher != "" && (g.Matcher == nil || *g.Matcher != tc.matcher)) ||
			h["type"] != "command" || h["timeout"] != tc.timeout || h["command"] != wantCommand || h["matcher"] != nil {
			t.Errorf("wrong %s matcher or command: %+v", tc.event, g)
		}
	}
	out, err := exec.Command("/bin/sh", "-c", cx["SessionStart"][0].Hooks[0]["command"].(string)).CombinedOutput()
	if err != nil || string(out) != "1\n"+filepath.Join(release, handler)+"\n" {
		t.Fatalf("shell passed wrong arguments: %q, %v", out, err)
	}
	info, err := os.Stat(claudePath)
	if err != nil || info.Mode().Perm() != 0600 || int(info.Sys().(*syscall.Stat_t).Gid) != gid || os.SameFile(prior, info) {
		t.Fatalf("Claude settings permissions changed: %v, %v", info, err)
	}

	// Selecting another manifest replaces the Box's managed hooks.
	other := m
	other.Metadata.Name = "another-product"
	other.Spec.Agents.ClaudeCode = nil
	if err := Materialize(other, release, target); err != nil {
		t.Fatal(err)
	}
	// Replace the original hook across a release, command and matcher change.
	m.Spec.Agents.Codex.Hooks.SessionStart[0] = agentconfig.Hook{Name: "link", Match: "resume", Handler: "hooks/v2.mjs", TimeoutSeconds: 6}
	_, newRelease := releaseFixture(t)
	writeFixture(t, filepath.Join(newRelease, "hooks/v2.mjs"), "", 0444)
	if err := Materialize(m, newRelease, target); err != nil {
		t.Fatal(err)
	}
	before, cx := readConfig(t, codexPath)
	starts := cx["SessionStart"]
	if len(starts) != 1 || len(starts[0].Hooks) != 1 || starts[0].Matcher == nil || *starts[0].Matcher != "resume" ||
		!strings.Contains(starts[0].Hooks[0]["command"].(string), "hooks/v2.mjs") || starts[0].Hooks[0]["timeout"] != float64(6) ||
		starts[0].Hooks[0]["statusMessage"] != "cellbox:product/codex/SessionStart/link" {
		t.Fatalf("expected only the selected manifest's updated SessionStart hook, got %+v", starts)
	}
	claudeBefore, _ := readConfig(t, claudePath)
	if err := Materialize(m, newRelease, target); err != nil {
		t.Fatal(err)
	}
	after, _ := readConfig(t, codexPath)
	claudeAfter, _ := readConfig(t, claudePath)
	if !bytes.Equal(before, after) || !bytes.Equal(claudeBefore, claudeAfter) {
		t.Fatal("repeating materialization changed native configuration")
	}
}

func TestMaterializeDeletesAndMovesHooks(t *testing.T) {
	m, release := releaseFixture(t)
	m.Spec.Agents.ClaudeCode = nil
	hooks := &m.Spec.Agents.Codex.Hooks
	hooks.SessionStart[0].Name = "moving"
	hooks.Stop[0].Name = "deleted"
	target := t.TempDir()
	path := filepath.Join(target, codexFile)
	writeFixture(t, path, `{"hooks":{
		"Stop":[{"hooks":[{"type":"command","command":"hindsight-retain"}]}],
		"OtherEvent":[{"matcher":"operator","hooks":[
			{"type":"http","statusMessage":"cellbox:former/codex/OtherEvent/retired"},
			{"type":"command","command":"operator-hook","statusMessage":"operator:cellbox:keep"}
		]}]
	}}`, 0644)
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	_, initial := readConfig(t, path)
	if len(initial["SessionStart"]) != 1 || initial["SessionStart"][0].Hooks[0]["statusMessage"] != "cellbox:product/codex/SessionStart/moving" ||
		len(initial["Stop"]) != 2 || initial["Stop"][1].Hooks[0]["statusMessage"] != "cellbox:product/codex/Stop/deleted" {
		t.Fatalf("expected both original declarations to be installed: %+v", initial)
	}
	moved := hooks.SessionStart[0]
	moved.Match = ""
	hooks.SessionStart = nil
	hooks.Stop = []agentconfig.Hook{moved}
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	data, events := readConfig(t, path)
	if len(events["SessionStart"]) != 0 {
		t.Errorf("old SessionStart hook survived the move")
	}
	stop := events["Stop"]
	if len(stop) != 2 || len(stop[0].Hooks) != 1 || stop[0].Hooks[0]["command"] != "hindsight-retain" ||
		len(stop[1].Hooks) != 1 || stop[1].Hooks[0]["statusMessage"] != "cellbox:product/codex/Stop/moving" {
		t.Errorf("Stop must contain only Hindsight and the moved hook, got %+v", stop)
	}
	other := events["OtherEvent"]
	if len(other) != 1 || other[0].Matcher == nil || *other[0].Matcher != "operator" || len(other[0].Hooks) != 1 ||
		other[0].Hooks[0]["command"] != "operator-hook" {
		t.Errorf("other event must retain just the untagged sibling and its matcher, got %+v", other)
	}
	if err := Materialize(m, release, target); err != nil {
		t.Fatal(err)
	}
	again, _ := readConfig(t, path)
	if !bytes.Equal(data, again) {
		t.Fatal("repeating deletion and move changed the settings")
	}
}

func TestMaterializeReclaimsOmittedAgent(t *testing.T) {
	for _, omitted := range []string{"codex", "claudeCode"} {
		t.Run(omitted, func(t *testing.T) {
			m, release := releaseFixture(t)
			target := t.TempDir()
			file, event := codexFile, "Stop"
			if omitted == "claudeCode" {
				file, event = claudeFile, "PreToolUse"
			}
			path := filepath.Join(target, file)
			const unmanaged = `{"type":"command","command":"operator-hook"}`
			writeFixture(t, path, `{"owner":"operator","hooks":{"`+event+`":[{"hooks":[`+unmanaged+`]}]}}`, 0644)
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			_, initial := readConfig(t, path)
			if len(initial[event]) != 2 || initial[event][1].Hooks[0]["statusMessage"] != "cellbox:product/"+omitted+"/"+event+"/link" {
				t.Fatalf("expected the original managed hook alongside the operator hook: %+v", initial[event])
			}
			if omitted == "codex" {
				m.Spec.Agents.Codex = nil
			} else {
				m.Spec.Agents.ClaudeCode = nil
			}
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			data, events := readConfig(t, path)
			groups := events[event]
			if len(events) != 1 || len(groups) != 1 || len(groups[0].Hooks) != 1 || groups[0].Hooks[0]["command"] != "operator-hook" ||
				!bytes.Contains(data, []byte(`"owner"`)) {
				t.Fatalf("omitted agent retained stale hooks or lost unmanaged settings: %s", data)
			}
			clean, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			again, _ := readConfig(t, path)
			after, err := os.Stat(path)
			if err != nil || !os.SameFile(clean, after) || !bytes.Equal(data, again) {
				t.Fatalf("already-clean omitted agent was rewritten: %v", err)
			}
		})
	}
}

func TestMaterializeOnlyDeclaredAgent(t *testing.T) {
	for _, agent := range []string{"codex", "claudeCode"} {
		t.Run(agent, func(t *testing.T) {
			m, release := releaseFixture(t)
			target := t.TempDir()
			present, absent := codexFile, claudeFile
			if agent == "codex" {
				m.Spec.Agents.ClaudeCode = nil
			} else {
				m.Spec.Agents.Codex = nil
				present, absent = claudeFile, codexFile
			}
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			readConfig(t, filepath.Join(target, present))
			if _, err := os.Lstat(filepath.Join(target, filepath.Dir(absent))); !os.IsNotExist(err) {
				t.Fatalf("undeclared agent directory: %v", err)
			}
			path := filepath.Join(target, absent)
			if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
				t.Fatal(err)
			}
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("created settings for omitted agent: %v", err)
			}
			const unmanaged = `{"hooks":{},"owner":"operator"}`
			writeFixture(t, path, unmanaged, 0600)
			if err := Materialize(m, release, target); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(path); err != nil || string(data) != unmanaged {
				t.Fatalf("rewrote unmanaged settings for omitted agent: %s, %v", data, err)
			}
		})
	}
}

func TestMaterializeChecksEveryReleaseEntryBeforeWriting(t *testing.T) {
	for _, issue := range []string{"missing", "symlink", "directory symlink", "writable", "owner writable", "directory", "fifo", "node symlink", "node not executable"} {
		t.Run(issue, func(t *testing.T) {
			m, release := releaseFixture(t)
			target := t.TempDir()
			rel := "hooks/bad"
			bad := filepath.Join(release, rel)
			var err error
			switch issue {
			case "symlink":
				err = os.Symlink(filepath.Join(release, handler), bad)
			case "directory symlink":
				err = os.Symlink("hooks", filepath.Join(release, "alias"))
				rel = "alias/" + filepath.Base(handler)
			case "writable", "owner writable":
				writeFixture(t, bad, "", 0444)
				mode := os.FileMode(0666)
				if issue == "owner writable" {
					mode = 0644
				}
				err = os.Chmod(bad, mode)
			case "directory":
				err = os.Mkdir(bad, 0755)
			case "fifo":
				err = unix.Mkfifo(bad, 0444)
			case "node symlink", "node not executable":
				node := filepath.Join(release, "bin/node")
				if issue == "node symlink" {
					if err := os.Remove(node); err != nil {
						t.Fatal(err)
					}
					err = os.Symlink(filepath.Join(release, handler), node)
				} else {
					err = os.Chmod(node, 0444)
				}
				rel = handler
			}
			if err != nil {
				t.Fatal(err)
			}
			m.Spec.Agents.ClaudeCode.Hooks.PreToolUse[0].Handler = rel
			if err := Materialize(m, release, target); err == nil {
				t.Fatal("invalid release accepted")
			}
			if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
				t.Fatalf("target changed: %v, %v", entries, err)
			}
		})
	}
}

func TestMaterializeRefusesUnsafeExistingDestination(t *testing.T) {
	for _, issue := range []string{"linked directory", "linked file", "writable file", "invalid JSON"} {
		t.Run(issue, func(t *testing.T) {
			m, release := releaseFixture(t)
			target, outside := t.TempDir(), t.TempDir()
			const original = `{"permissions":{"allow":["Read"]}}`
			dest := filepath.Join(target, claudeFile)
			foreign := filepath.Join(outside, filepath.Base(dest))
			writeFixture(t, foreign, original, 0644)
			writeFixture(t, filepath.Join(target, codexFile), "{}", 0644)
			var err error
			if issue == "linked directory" {
				err = os.Symlink(outside, filepath.Dir(dest))
			} else {
				if err := os.MkdirAll(filepath.Dir(dest), 0755); err != nil {
					t.Fatal(err)
				}
				switch issue {
				case "linked file":
					err = os.Symlink(foreign, dest)
				case "writable file":
					writeFixture(t, dest, original, 0644)
					err = os.Chmod(dest, 0666)
				case "invalid JSON":
					writeFixture(t, dest, "{", 0644)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := Materialize(m, release, target); err == nil {
				t.Fatal("unsafe native settings accepted")
			}
			for path, want := range map[string]string{foreign: original, filepath.Join(target, codexFile): "{}"} {
				if got, err := os.ReadFile(path); err != nil || string(got) != want {
					t.Errorf("%s changed: %q, %v", path, got, err)
				}
			}
		})
	}
}

func TestValidateReleaseCommand(t *testing.T) {
	m, err := agentconfig.Parse([]byte(`{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{"cmd":["bin/nested/app","a b"]}}`))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "bin/nested"), 0755); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(root, "bin/nested/app")
	if err := os.WriteFile(entry, nil, 0555); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRelease(m, root); err != nil {
		t.Fatal(err)
	}
	// A named ACL user can lack execute permission even when all mode bits
	// appear executable. Construct a Linux POSIX access ACL without setfacl.
	acl := make([]byte, 4+5*8)
	binary.LittleEndian.PutUint32(acl, 2)
	for i, e := range []struct {
		tag, perm uint16
		id        uint32
	}{
		{1, 5, ^uint32(0)}, {2, 4, uint32(os.Getuid() + 10000)},
		{4, 5, ^uint32(0)}, {16, 5, ^uint32(0)}, {32, 5, ^uint32(0)},
	} {
		p := acl[4+i*8:]
		binary.LittleEndian.PutUint16(p, e.tag)
		binary.LittleEndian.PutUint16(p[2:], e.perm)
		binary.LittleEndian.PutUint32(p[4:], e.id)
	}
	if err := unix.Setxattr(entry, "system.posix_acl_access", acl, 0); err == nil {
		if err := ValidateRelease(m, root); err == nil {
			t.Error("accepted command with an extended ACL")
		}
		if err := unix.Removexattr(entry, "system.posix_acl_access"); err != nil {
			t.Fatal(err)
		}
	} else if err != unix.ENOTSUP && err != unix.EOPNOTSUPP {
		t.Fatal(err)
	}
	for _, dir := range []string{root, filepath.Join(root, "bin"), filepath.Join(root, "bin/nested")} {
		for _, mode := range []os.FileMode{0700, 0745, 0754, 0655} {
			if err := os.Chmod(dir, mode); err != nil {
				t.Fatal(err)
			}
			if err := ValidateRelease(m, root); err == nil {
				t.Errorf("accepted directory %s mode %04o", dir, mode)
			}
		}
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := unix.Setxattr(dir, "system.posix_acl_access", acl, 0); err == nil {
			if err := ValidateRelease(m, root); err == nil {
				t.Errorf("accepted directory %s with an extended ACL", dir)
			}
			if err := unix.Removexattr(dir, "system.posix_acl_access"); err != nil {
				t.Fatal(err)
			}
		} else if err != unix.ENOTSUP && err != unix.EOPNOTSUPP {
			t.Fatal(err)
		} else {
			t.Logf("directory ACL unsupported for %s: %v", dir, err)
		}
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := ValidateRelease(m, root); err != nil {
		t.Fatalf("normal directories rejected: %v", err)
	}
	for _, mode := range []os.FileMode{0544, 0454, 0445, 0554} {
		if err := os.Chmod(entry, mode); err != nil {
			t.Fatal(err)
		}
		if err := ValidateRelease(m, root); err == nil {
			t.Errorf("accepted command mode %04o", mode)
		}
	}
	if err := os.Chmod(entry, 0444); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRelease(m, root); err == nil {
		t.Error("accepted non-executable")
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(entry, 0755); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRelease(m, root); err == nil {
		t.Error("accepted directory")
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, nil, 0555); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, entry); err != nil {
		t.Fatal(err)
	}
	if err := ValidateRelease(m, root); err == nil {
		t.Error("accepted symlink escape")
	}
}
