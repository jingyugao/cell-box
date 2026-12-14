// Command cellbox-agent-image builds and operates standalone mounted releases.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/layout"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/jingyugao/cell-box/internal/harness"
	"github.com/jingyugao/cell-box/internal/image"
)

const usage = `Usage: cellbox-agent-image COMMAND ...
  build DIR [NEW_OCI_LAYOUT]              Validate and print both digests offline
  push DIR REPOSITORY@sha256:DIGEST       Rebuild and push only the reviewed digest
  import PROFILE IMAGE@sha256:DIGEST REV  Verify the Cellbox import receipt
  switch BOX EXPECTED_REV NEW_REV REQUEST_ID
                                         Swap revisions with a new ID to roll back

DIR is a dedicated release tree (agent.yaml v1alpha2 + executable spec.cmd).
Choose an output directory outside DIR. All regular files are included. Keep secrets outside DIR. Use a fully qualified
registry and Docker credentials for push. REV is the 64-hex harnessRevision.
API commands use CELLBOX_API_URL, CELLBOX_CLIENT_ID and CELLBOX_CLIENT_TOKEN.`

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--help" || os.Args[1] == "help") {
		fmt.Println(usage)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	result, err := run(ctx, os.Args[1:])
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(result)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (any, error) {
	switch {
	case (len(args) == 2 || len(args) == 3) && args[0] == "build", len(args) == 3 && args[0] == "push":
		return build(ctx, args)
	case len(args) == 4 && args[0] == "import":
		return importRelease(ctx, args[1], args[2], args[3])
	case len(args) == 5 && args[0] == "switch":
		return switchRelease(ctx, args[1], args[2], args[3], args[4])
	default:
		return nil, errors.New(usage)
	}
}

func parseTarget(value string) (name.Digest, error) {
	ref, err := image.ParseRegistryDigest(value, "")
	if err != nil || path.Clean(value) != value || strings.HasPrefix(value, "../") || ref.Name() != value || !image.ValidRegistryImage(value) {
		return name.Digest{}, errors.New("expected canonical registry/repository@sha256:digest")
	}
	return ref, nil
}

// Resolve existing parents before creating anything. A scratch directory
// under the release would otherwise include its own growing archive.
func checkDestinations(args []string) error {
	resolve := func(dir string) (string, error) {
		real, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return "", err
		}
		return filepath.Abs(real)
	}
	source, err := resolve(args[1])
	if err != nil {
		return err
	}
	dirs := []string{os.TempDir()}
	if args[0] == "build" && len(args) == 3 {
		parent, _ := filepath.Split(args[2])
		if parent == "" {
			parent = "."
		}
		dirs = append(dirs, parent)
	}
	for _, dir := range dirs {
		dest, err := resolve(dir)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(source, dest)
		if err != nil {
			return err
		}
		if filepath.IsLocal(rel) {
			return errors.New("TMPDIR and OCI layout must be outside the release directory")
		}
	}
	return nil
}

func build(ctx context.Context, args []string) (any, error) {
	if err := checkDestinations(args); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "cellbox-agent-image-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	img, revision, err := harness.Build(ctx, args[1], dir)
	if err != nil {
		return nil, err
	}
	digest, err := img.Digest()
	if err != nil {
		return nil, err
	}
	receipt := map[string]string{"digest": digest.String(), "harnessRevision": revision}
	if len(args) == 2 {
		return receipt, nil
	}
	if args[0] == "build" {
		if err := os.Mkdir(args[2], 0700); err != nil {
			return nil, err
		}
		out, err := layout.Write(args[2], empty.Index)
		if err != nil {
			return nil, err
		}
		if err := out.AppendImage(img); err != nil {
			return nil, err
		}
		return receipt, nil
	}
	ref, err := parseTarget(args[2])
	if err != nil {
		return nil, err
	}
	if ref.DigestStr() != digest.String() {
		return nil, errors.New("release changed since review: image digest mismatch")
	}
	opts := []remote.Option{remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain)}
	if err := remote.Write(ref, img, opts...); err != nil {
		return nil, errors.New("push failed; check registry permissions and digest support")
	}
	got, err := remote.Get(ref, opts...)
	if err != nil {
		return nil, errors.New("registry readback failed")
	}
	if got.Digest != digest {
		return nil, errors.New("registry digest mismatch")
	}
	receipt["image"] = ref.Name()
	return receipt, nil
}
