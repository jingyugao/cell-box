// Package harness materializes trusted Harness release images for the Guest.
package harness

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/jingyugao/cell-box/api/agentconfig"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"github.com/jingyugao/cell-box/internal/image"
)

const (
	revisionLabel = "io.cellbox.harness.revision"
	bundleName    = "harness.tar.gz"
	maxBytes      = int64(2 << 30)
	maxEntries    = 4096
)

// Pull installs the release into an operator-configured shared directory.
// Images are data sources. Only the Guest starts the published launch entry.
func Pull(ctx context.Context, ref name.Digest, insecureRegistry, shared, relative string) (string, error) {
	if !filepath.IsAbs(shared) || filepath.Clean(shared) != shared {
		return "", errors.New("Harness publisher requires a clean absolute store directory")
	}
	for dir := shared; ; dir = filepath.Dir(dir) {
		if err := trustedEntry(dir, true); err != nil {
			return "", fmt.Errorf("untrusted Harness store %s: %w", dir, err)
		}
		if dir == "/" {
			break
		}
	}
	resolved, err := image.ResolveRegistryImage(ctx, ref.Name(), "linux/amd64", insecureRegistry, nil, image.RunOptions{})
	if err != nil {
		return "", err
	}
	if resolved.Source != ref.Name() {
		return "", errors.New("Harness image must reference a Linux amd64 image manifest by digest")
	}
	return install(ctx, resolved.RegistryImage, shared, relative)
}

func install(ctx context.Context, img v1.Image, shared, relative string) (string, error) {
	config, err := img.ConfigFile()
	if err != nil {
		return "", err
	}
	revision := config.Config.Labels[revisionLabel]
	if !guestapi.ValidReleaseDigest(revision) {
		return "", errors.New("Harness image requires an io.cellbox.harness.revision SHA-256 label")
	}
	versions, err := versionsDirectory(shared, relative)
	if err != nil {
		return "", err
	}
	destination := filepath.Join(versions, revision)
	if ready, err := installed(destination); ready || err != nil {
		return revision, err
	}
	staging, err := os.MkdirTemp(versions, ".harness-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(staging)
	bundle := filepath.Join(staging, bundleName)
	if err := readBundle(img, revision, bundle); err != nil {
		return "", err
	}
	release := filepath.Join(staging, "release")
	if err := os.Mkdir(release, 0755); err != nil {
		return "", err
	}
	if err := unpack(ctx, bundle, release); err != nil {
		return "", err
	}
	if err := filepath.WalkDir(release, func(path string, entry os.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		return os.Chmod(path, 0755)
	}); err != nil {
		return "", err
	}
	if _, err := installed(release); err != nil {
		return "", err
	}
	if err := os.Rename(release, destination); err != nil {
		// A concurrent build can publish the same content first.
		if ready, _ := installed(destination); !ready {
			return "", err
		}
	}
	return revision, nil
}

func versionsDirectory(shared, relative string) (string, error) {
	if !filepath.IsLocal(relative) || relative == "." || filepath.Clean(relative) != relative {
		return "", errors.New("invalid Harness directory in shared mount")
	}
	dir := shared
	for component := range strings.SplitSeq(filepath.Join(relative, "versions"), string(filepath.Separator)) {
		dir = filepath.Join(dir, component)
		err := os.Mkdir(dir, 0755)
		if err == nil {
			if err := os.Chmod(dir, 0755); err != nil {
				return "", err
			}
		} else if !errors.Is(err, os.ErrExist) {
			return "", err
		}
		if err := trustedEntry(dir, true); err != nil {
			return "", err
		}
	}
	return dir, nil
}

func installed(dir string) (bool, error) {
	if err := trustedEntry(dir, true); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := trustedEntry(filepath.Join(dir, "launch"), false); err == nil {
		return true, nil
	}
	// Only an explicitly versioned v1alpha2 manifest can omit legacy launch.
	path := filepath.Join(dir, "agent.yaml")
	info, err := os.Lstat(path)
	if err != nil {
		return false, fmt.Errorf("missing Harness launch or manifest: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || info.Size() > 1<<20 {
		return false, errors.New("unsafe Harness manifest")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	m, err := agentconfig.Parse(data)
	if err != nil {
		return false, err
	}
	if m.APIVersion != agentconfig.Version2 {
		return false, errors.New("legacy Harness requires launch")
	}
	return true, nil
}

func trustedEntry(path string, directory bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	owner := info.Sys().(*syscall.Stat_t).Uid
	mode := info.Mode()
	if owner != uint32(os.Geteuid()) || mode.Perm()&0022 != 0 ||
		(directory && !mode.IsDir()) || (!directory && (!mode.IsRegular() || mode.Perm()&0111 == 0)) {
		return errors.New("unsafe Harness release path")
	}
	return nil
}

func readBundle(img v1.Image, revision, file string) error {
	layers, err := img.Layers()
	if err != nil {
		return err
	}
	if len(layers) != 1 {
		return errors.New("Harness image must contain a single bundle layer")
	}
	stream, err := layers[0].Uncompressed()
	if err != nil {
		return err
	}
	defer stream.Close()
	limited := &io.LimitedReader{R: stream, N: maxBytes + (1 << 20)}
	reader := tar.NewReader(limited)
	header, err := reader.Next()
	if err != nil || strings.TrimPrefix(header.Name, "./") != bundleName || header.Typeflag != tar.TypeReg || header.Size < 1 || header.Size > maxBytes {
		return errors.New("Harness image must contain a bounded harness.tar.gz file")
	}
	output, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	hash := sha256.New()
	_, err = io.CopyN(io.MultiWriter(output, hash), reader, header.Size)
	if err = errors.Join(err, output.Close()); err != nil {
		return err
	}
	if _, err := reader.Next(); !errors.Is(err, io.EOF) {
		return errors.New("Harness image contains unexpected layer entries")
	}
	if _, err := io.Copy(io.Discard, limited); err != nil || limited.N == 0 {
		return errors.New("invalid Harness image layer stream")
	}
	if hex.EncodeToString(hash.Sum(nil)) != revision {
		return errors.New("Harness bundle digest mismatch")
	}
	return nil
}

func unpack(ctx context.Context, bundle, directory string) error {
	file, err := os.Open(bundle)
	if err != nil {
		return err
	}
	defer file.Close()
	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzipReader.Close()
	limited := &io.LimitedReader{R: gzipReader, N: maxBytes + (16 << 20)}
	reader := tar.NewReader(limited)
	remaining := maxBytes
	for entries := 0; ; entries++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		name := strings.TrimSuffix(strings.TrimPrefix(header.Name, "./"), "/")
		if entries >= maxEntries || !filepath.IsLocal(name) || name == "." || filepath.Clean(name) != name || strings.ContainsAny(name, "\\\r\n") {
			return errors.New("Harness bundle has an invalid archive entry")
		}
		target := filepath.Join(directory, name)
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0755); err != nil {
				return err
			}
		case tar.TypeReg:
			if header.Size < 0 || header.Size > remaining {
				return errors.New("Harness bundle exceeds the unpacked size limit")
			}
			remaining -= header.Size
			if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
				return err
			}
			mode := os.FileMode(0644 | (header.Mode & 0111))
			out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
			if err != nil {
				return err
			}
			_, err = io.CopyN(out, reader, header.Size)
			if err = errors.Join(err, out.Chmod(mode), out.Close()); err != nil {
				return err
			}
		default:
			return errors.New("Harness bundle contains a link or special file")
		}
	}
	if _, err := io.Copy(io.Discard, limited); err != nil || limited.N == 0 {
		return errors.New("invalid Harness archive stream")
	}
	return nil
}
