package harness

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

func harnessFixture(t *testing.T, entry, pinned string) (v1.Image, string) {
	t.Helper()
	writeEntry := func(w *tar.Writer, name string, data []byte, mode int64) {
		t.Helper()
		if err := w.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(data)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var bundle, layer bytes.Buffer
	compressed := gzip.NewWriter(&bundle)
	writeEntry(tar.NewWriter(compressed), entry, []byte("#!/bin/sh\n"), 0755)
	if err := compressed.Close(); err != nil {
		t.Fatal(err)
	}
	if pinned == "" {
		pinned = fmt.Sprintf("%x", sha256.Sum256(bundle.Bytes()))
	}
	writeEntry(tar.NewWriter(&layer), bundleName, bundle.Bytes(), 0644)
	part, err := tarball.LayerFromReader(&layer)
	if err != nil {
		t.Fatal(err)
	}
	img, err := mutate.AppendLayers(empty.Image, part)
	if err != nil {
		t.Fatal(err)
	}
	config, err := img.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	config.Config.Labels = map[string]string{revisionLabel: pinned}
	img, err = mutate.ConfigFile(img, config)
	if err != nil {
		t.Fatal(err)
	}
	return img, pinned
}

func TestInstallHarnessImagePinsVerifiedBundle(t *testing.T) {
	shared := t.TempDir()
	img, expected := harnessFixture(t, "launch", "")
	for range 2 {
		digest, err := install(t.Context(), img, shared, "harness")
		if err != nil || digest != expected {
			t.Fatalf("installed revision %q: %v", digest, err)
		}
	}
	path := filepath.Join(shared, "harness", "versions", expected, "launch")
	if err := trustedEntry(path, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(shared, "harness", "current")); !os.IsNotExist(err) {
		t.Fatalf("image installation must leave mutable selection alone: %v", err)
	}
}

func TestInstallRejectsWrongDigestAndArchiveTraversal(t *testing.T) {
	for _, test := range []struct {
		name, entry, pinned string
	}{
		{"digest mismatch", "launch", strings.Repeat("a", 64)},
		{"path traversal", "../launch", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			shared := t.TempDir()
			img, digest := harnessFixture(t, test.entry, test.pinned)
			if _, err := install(t.Context(), img, shared, "harness"); err == nil {
				t.Fatal("accepted invalid Harness image")
			}
			path := filepath.Join(shared, "harness", "versions", digest)
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("rejected bundle was published: %v", err)
			}
		})
	}
}

func TestInstalledV2MayOmitLaunch(t *testing.T) {
	dir := t.TempDir()
	manifest := filepath.Join(dir, "agent.yaml")
	for _, tc := range []struct {
		body  string
		valid bool
	}{
		{`{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{}}`, true},
		{`{"apiVersion":"agents.cellbox.io/v1alpha1","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{"agents":{"codex":{}}}}`, false},
		{`{}`, false},
	} {
		if err := os.WriteFile(manifest, []byte(tc.body), 0644); err != nil {
			t.Fatal(err)
		}
		ok, err := installed(dir)
		if ok != tc.valid || (err == nil) != tc.valid {
			t.Errorf("installed: %v, %v", ok, err)
		}
	}
	if err := os.WriteFile(manifest, []byte(`{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{}}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "launch"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if ok, err := installed(dir); !ok || err != nil {
		t.Fatalf("unused legacy launch rejected: %v", err)
	}
}
