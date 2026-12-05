// Package checkpoint saves and restores gVisor snapshots.
package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Runner invokes runsc with the caller's runtime root and global options.
type Runner func(context.Context, ...string) ([]byte, error)

// Capture checkpoints a container into a staging directory owned by the caller.
// The caller verifies and publishes the resulting snapshot.
func Capture(ctx context.Context, run Runner, containerID, directory string, flags ...string) error {
	if run == nil || !validID(containerID) || directory == "" {
		return errors.New("checkpoint requires a runsc runner, container ID and destination")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	args := append([]string{"checkpoint"}, flags...)
	args = append(args, "--image-path="+directory, containerID)
	if _, err := run(ctx, args...); err != nil {
		return fmt.Errorf("runsc checkpoint: %w", err)
	}
	return nil
}

// Save stops the execution after checkpointing. It publishes a snapshot only
// once its files are durable, and leaves an interrupted attempt for inspection.
func Save(ctx context.Context, run Runner, containerID, directory string) error {
	if run == nil || !validID(containerID) || directory == "" {
		return errors.New("checkpoint requires a runsc runner, container ID and destination")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	directory = filepath.Clean(directory)
	parent := filepath.Dir(directory)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	pending := directory + ".pending"
	if err := os.Mkdir(pending, 0700); err != nil {
		return fmt.Errorf("reserve checkpoint staging directory: %w", err)
	}
	if _, err := os.Lstat(directory); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = fmt.Errorf("checkpoint destination %q: %w", directory, os.ErrExist)
		}
		return errors.Join(err, os.Remove(pending))
	}
	// Persist the reservation before allowing runsc to stop the execution.
	if err := syncPath(parent); err != nil {
		return errors.Join(err, os.Remove(pending))
	}
	if err := Capture(ctx, run, containerID, pending, "--compression=none"); err != nil {
		return err
	}
	if err := Validate(pending); err != nil {
		return err
	}
	entries, err := os.ReadDir(pending)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return fmt.Errorf("unexpected checkpoint entry %q", entry.Name())
		}
		if err := syncPath(filepath.Join(pending, entry.Name())); err != nil {
			return err
		}
	}
	if err := syncPath(pending); err != nil {
		return err
	}
	if err := os.Rename(pending, directory); err != nil {
		return fmt.Errorf("publish checkpoint: %w", err)
	}
	return syncPath(parent)
}

// Validate checks the required payload without reading memory pages.
func Validate(directory string) error {
	info, err := os.Lstat(directory)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("invalid checkpoint directory %q", directory)
	}
	for _, name := range []string{"checkpoint.img", "pages.img", "pages_meta.img"} {
		info, err := os.Lstat(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("invalid checkpoint payload %q", name)
		}
	}
	return nil
}

// Restore starts an execution using the caller's prepared OCI bundle. The caller
// owns writable volumes, execution fencing and application readiness.
func Restore(ctx context.Context, run Runner, containerID, bundle, directory string) error {
	if run == nil || !validID(containerID) || bundle == "" || directory == "" {
		return errors.New("restore requires a runsc runner, container ID, bundle and checkpoint")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := Validate(directory); err != nil {
		return err
	}
	args, err := RestoreArgs(containerID, directory, "--detach", "--bundle="+bundle)
	if err != nil {
		return err
	}
	if _, err := run(ctx, args...); err != nil {
		return fmt.Errorf("runsc restore: %w", err)
	}
	return nil
}

// RestoreArgs builds the runsc subcommand for a caller-verified checkpoint.
// This also supports runtimes that replace their own process to pass inherited
// file descriptors to runsc.
func RestoreArgs(containerID, directory string, flags ...string) ([]string, error) {
	if !validID(containerID) || directory == "" {
		return nil, errors.New("restore requires a container ID and checkpoint")
	}
	args := append([]string{"restore"}, flags...)
	return append(args, "--image-path="+directory, containerID), nil
}

func validID(id string) bool {
	return id != "" && !strings.HasPrefix(id, "-") && !strings.ContainsAny(id, "/\\\x00")
}

func syncPath(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}
