package harness

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/jingyugao/cell-box/api/agentconfig"
)

// Build packages a dedicated release directory. scratch must be a private,
// empty directory outside source and remain available while using the image.
func Build(ctx context.Context, source, scratch string) (v1.Image, string, error) {
	root, err := os.OpenRoot(source)
	if err != nil {
		return nil, "", err
	}
	defer root.Close()
	bundle := filepath.Join(scratch, bundleName)
	file, err := os.OpenFile(bundle, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, "", err
	}
	hash := sha256.New()
	gz := gzip.NewWriter(io.MultiWriter(file, hash))
	tw := tar.NewWriter(gz)
	if err := errors.Join(pack(ctx, root, tw), tw.Close(), gz.Close(), file.Close()); err != nil {
		return nil, "", err
	}
	revision := fmt.Sprintf("%x", hash.Sum(nil))

	// The registry carrier is a single layer with just harness.tar.gz.
	layerPath := filepath.Join(scratch, "layer.tar")
	layerFile, err := os.Create(layerPath)
	if err != nil {
		return nil, "", err
	}
	outer := tar.NewWriter(layerFile)
	if err := errors.Join(wrapBundle(outer, bundle), outer.Close(), layerFile.Close()); err != nil {
		return nil, "", err
	}
	layer, err := tarball.LayerFromFile(layerPath, tarball.WithMediaType(types.OCILayer))
	if err != nil {
		return nil, "", err
	}
	img, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		return nil, "", err
	}
	cfg, err := img.ConfigFile()
	if err != nil {
		return nil, "", err
	}
	cfg.OS, cfg.Architecture = "linux", "amd64"
	cfg.Config.Labels = map[string]string{revisionLabel: revision}
	img, err = mutate.ConfigFile(img, cfg)
	if err != nil {
		return nil, "", err
	}
	return mutate.ConfigMediaType(mutate.MediaType(img, types.OCIManifestSchema1), types.OCIConfigJSON), revision, nil
}

// WalkDir gives a stable order. Preserve executability while dropping host
// ownership, timestamps, write permissions for other users and special bits.
func pack(ctx context.Context, root *os.Root, tw *tar.Writer) error {
	remaining := maxBytes
	files := map[string]bool{}
	var manifest bytes.Buffer
	err := fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Name() == ".git" || d.Name() == ".env" || strings.ContainsAny(path, "\\\r\n") {
			return fmt.Errorf("invalid release path %q", path)
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() || len(files) >= maxEntries {
			return fmt.Errorf("invalid or excessive release entry %q", path)
		}
		f, err := root.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			return err
		}
		if !st.Mode().IsRegular() || st.Size() > remaining || st.Sys().(*syscall.Stat_t).Nlink != 1 {
			return fmt.Errorf("invalid or oversized release file %q", path)
		}
		remaining -= st.Size()
		mode := int64(0644)
		files[path] = st.Mode()&0111 != 0
		if files[path] {
			mode = 0755
		}
		var r io.Reader = f
		if path == "agent.yaml" {
			if st.Size() > 1<<20 {
				return errors.New("agent.yaml exceeds 1 MiB")
			}
			r = io.TeeReader(f, &manifest)
		}
		return writeEntry(tw, path, mode, st.Size(), r)
	})
	if err != nil {
		return err
	}
	m, err := agentconfig.Parse(manifest.Bytes())
	if err != nil {
		return fmt.Errorf("agent.yaml: %w", err)
	}
	if m.APIVersion != agentconfig.Version2 || len(m.Spec.Cmd) == 0 || !files[m.Spec.Cmd[0]] {
		return errors.New("expected v1alpha2 agent.yaml with spec.cmd pointing to an executable release file")
	}
	return nil
}

func writeEntry(tw *tar.Writer, path string, mode, size int64, r io.Reader) error {
	if err := tw.WriteHeader(&tar.Header{Name: path, Typeflag: tar.TypeReg, Mode: mode, Size: size}); err != nil {
		return err
	}
	_, err := io.CopyN(tw, r, size)
	return err
}

func wrapBundle(tw *tar.Writer, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() > maxBytes {
		return errors.New("compressed bundle exceeds size limit")
	}
	return writeEntry(tw, bundleName, 0644, st.Size(), f)
}
