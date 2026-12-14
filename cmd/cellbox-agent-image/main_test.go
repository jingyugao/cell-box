package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/layout"
)

func TestBuildPushByDigest(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("REGISTRY_AUTH_FILE", "")
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	reg := httptest.NewServer(registry.New())
	defer reg.Close()
	root := t.TempDir()
	if err := os.WriteFile(root+"/agent.yaml", []byte("apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: demo}\nspec: {cmd: [start]}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(root+"/start", []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir() + "/layout"
	receipt, err := run(t.Context(), []string{"build", root, out})
	if err != nil {
		t.Fatal(err)
	}
	digest := receipt.(map[string]string)["digest"]
	index, err := layout.FromPath(out)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := index.ImageIndex()
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := idx.IndexManifest()
	if err != nil || len(manifest.Manifests) != 1 || manifest.Manifests[0].Digest.String() != digest {
		t.Fatalf("layout: %v", err)
	}
	target := strings.TrimPrefix(reg.URL, "http://") + "/test/app@" + digest
	if _, err := run(t.Context(), []string{"push", root, target}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(root+"/start", []byte("changed"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t.Context(), []string{"push", root, target}); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("pushed changed tree: %v", err)
	}
	for _, bad := range []string{"user/repo@" + digest, "localhost:5000/app:dev@" + digest, "http://" + target, "reg.invalid/team/../other@" + digest, "reg.invalid/repo:dev"} {
		if _, err := parseTarget(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func TestVerifyImportAndWorkloadReadback(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	image := "registry.example/team/demo@sha256:" + a
	for _, mode := range []string{"success", "wrong-import", "stale-switch"} {
		t.Run(mode, func(t *testing.T) {
			var current workload
			var mu sync.Mutex
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				out := json.NewEncoder(w)
				switch r.Method + " " + r.URL.Path {
				case "POST /v1/harness-releases":
					w.WriteHeader(202)
					fmt.Fprintf(w, `{"kind":"harness-import","id":"op-1","targetId":%q,"status":"running"}`, image)
				case "GET /v1/operations/op-1":
					fmt.Fprintf(w, `{"kind":"harness-import","id":"op-1","targetId":%q,"status":"succeeded","result":{"image":%q,"profileId":"test","harnessRevision":%q}}`, image, image, b)
				case "GET /v1/harness-releases":
					rev := b
					if mode == "wrong-import" {
						rev = a
					}
					fmt.Fprintf(w, `{"profileId":"test","releases":[{"image":%q,"profileId":"test","harnessRevision":%q}]}`, image, rev)
				case "PUT /v1/boxes/box/workload":
					var input map[string]string
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil || !(input["expectedRevision"] == a && input["revision"] == b && input["requestId"] == "req" || input["expectedRevision"] == b && input["revision"] == a && input["requestId"] == "rollback") {
						t.Error("wrong switch precondition")
					}
					current = workload{input["requestId"], input["expectedRevision"], input["revision"], input["revision"], "ready"}
					out.Encode(current)
				case "GET /v1/boxes/box/workload":
					if mode == "stale-switch" {
						out.Encode(workload{"later", b, a, a, "ready"})
						return
					}
					out.Encode(current)
				default:
					http.NotFound(w, r)
				}
			}))
			defer api.Close()
			t.Setenv("CELLBOX_API_URL", api.URL)
			t.Setenv("CELLBOX_CLIENT_TOKEN", "")
			t.Setenv("CELLBOX_CLIENT_ID", "")
			if _, err := importRelease(t.Context(), "test", image, b); (err != nil) != (mode == "wrong-import") {
				t.Fatalf("import: %v", err)
			}
			if _, err := switchRelease(t.Context(), "box", a, b, "req"); (err != nil) != (mode == "stale-switch") {
				t.Fatalf("switch: %v", err)
			}
			if mode == "success" {
				if _, err := switchRelease(t.Context(), "box", b, a, "rollback"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestBuildKeepsSourceClean(t *testing.T) {
	root := t.TempDir()
	src := root + "/release"
	if err := os.Mkdir(src, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(src+"/agent.yaml", []byte("apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: demo}\nspec: {cmd: [start]}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(src+"/start", []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	alias := root + "/alias"
	if err := os.Symlink(src, alias); err != nil {
		t.Fatal(err)
	}
	for _, out := range []string{src + "/out", alias + "/layout"} {
		if _, err := run(t.Context(), []string{"build", src, out}); err == nil {
			t.Fatalf("allowed nested output %s", out)
		}
	}
	t.Setenv("TMPDIR", alias)
	if _, err := run(t.Context(), []string{"build", src}); err == nil || !strings.Contains(err.Error(), "outside") {
		t.Fatalf("nested scratch: %v", err)
	}
	entries, err := os.ReadDir(src)
	if err != nil || len(entries) != 2 {
		t.Fatalf("source polluted: %v %v", entries, err)
	}
}
