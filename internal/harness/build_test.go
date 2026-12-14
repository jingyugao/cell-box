package harness

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const standaloneManifest = "apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: demo}\nspec: {cmd: [bin/start]}\n"

func sourceTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "agent.yaml"), []byte(standaloneManifest), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "bin/start"), []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestBuildInstallsDeterministically(t *testing.T) {
	src := sourceTree(t)
	first, rev, err := Build(t.Context(), src, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	before, err := first.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(src, "bin/start"), time.Unix(1, 0), time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	second, other, err := Build(t.Context(), src, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if after, err := second.Digest(); err != nil || rev != other || before != after {
		t.Fatalf("changed digest %v: %v", after, err)
	}
	shared := t.TempDir()
	if got, err := install(t.Context(), second, shared, "agents"); err != nil || got != rev {
		t.Fatalf("install %s: %v", got, err)
	}
	if st, err := os.Stat(filepath.Join(shared, "agents/versions", rev, "bin/start")); err != nil || st.Mode().Perm() != 0755 {
		t.Fatalf("entry permissions %v: %v", st, err)
	}
}

func TestBuildRejectsUnsafeSource(t *testing.T) {
	for name, change := range map[string]func(string) error{
		"non-executable": func(p string) error { return os.Chmod(p+"/bin/start", 0644) },
		"escape": func(p string) error {
			return os.WriteFile(p+"/agent.yaml", []byte(strings.Replace(standaloneManifest, "bin/start", "../start", 1)), 0644)
		},
		"symlink":  func(p string) error { return os.Symlink("../outside", p+"/link") },
		"hardlink": func(p string) error { return os.Link(p+"/bin/start", p+"/other") },
	} {
		t.Run(name, func(t *testing.T) {
			src := sourceTree(t)
			if err := change(src); err != nil {
				t.Fatal(err)
			}
			if _, _, err := Build(t.Context(), src, t.TempDir()); err == nil {
				t.Fatal("accepted invalid tree")
			}
		})
	}
}
