//go:build linux

package main

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"testing"
)

// Exercise both sides of the frozen installer boundary without downloading APM in CI.
func TestFrozenExport(t *testing.T) {
	const path = "skills/greeting/SKILL.md"
	const content = "---\nname: greeting\ndescription: Greeting sample\n---\nHello.\n"
	const manifest = "name: greeting\nversion: 1.0.0\ntargets: [claude, codex]\n"
	const base = "vendor/greeting/"
	lock := fmt.Sprintf(`lockfile_version: '4'
apm_version: 0.40.1
dependencies:
  - name: greeting
    source: local
    local_path: ./vendor/greeting
    package_type: skill_bundle
    deployed_file_hashes:
      .agents/skills/greeting/SKILL.md: sha256:%[1]s
      .claude/skills/greeting/SKILL.md: sha256:%[1]s
`, digest([]byte(content)))
	for _, tc := range []string{"valid", "wrong pin", "extra hook", "linked input", "hook metadata", "numeric description", "changed lock", "one client drift", "both clients drift"} {
		t.Run(tc, func(t *testing.T) {
			project, stage := t.TempDir(), t.TempDir()
			write := func(dir, file, data string) {
				t.Helper()
				dest := filepath.Join(dir, file)
				if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(dest, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(project, "apm.yml", manifest+"dependencies: {apm: [./vendor/greeting]}\n")
			write(project, "apm.lock.yaml", lock)
			write(project, base+"apm.yml", manifest)
			write(project, ".claude/settings.json", "private")
			write(project, base+path, content)
			pin := digest([]byte(lock))
			switch tc {
			case "wrong pin":
				pin = digest(nil)
			case "extra hook":
				write(project, base+"hooks/hooks.json", "{}")
			case "linked input":
				if err := os.Link(filepath.Join(project, base+path), filepath.Join(project, "other")); err != nil {
					t.Fatal(err)
				}
			case "numeric description":
				write(project, base+path, "---\nname: greeting\ndescription: 42\n---\n")
			case "hook metadata":
				write(project, base+path, "---\nname: greeting\ndescription: test\nhooks: {}\n---\n")
			}
			root, err := os.OpenRoot(project)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			files, err := export(root, stage, pin, func() error {
				if tc != "valid" && tc != "changed lock" && tc != "one client drift" && tc != "both clients drift" {
					t.Fatal("unsafe input reached installer")
				}
				if _, err := os.Stat(filepath.Join(stage, ".claude/settings.json")); !os.IsNotExist(err) {
					t.Fatal("project settings entered staging")
				}
				if tc == "changed lock" {
					write(stage, "apm.lock.yaml", lock+"\n")
				}
				for _, client := range []string{".agents/", ".claude/"} {
					data := content
					if tc == "both clients drift" || tc == "one client drift" && client == ".claude/" {
						data += "changed"
					}
					write(stage, client+path, data)
				}
				return nil
			})
			if tc == "valid" {
				if err != nil || !maps.Equal(files, map[string]string{path: content}) {
					t.Fatalf("export = %v, %v", files, err)
				}
			} else if err == nil || files != nil {
				t.Fatal("expected refusal without output")
			}
		})
	}
}
