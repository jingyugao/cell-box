package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/service"
)

func publishProfileGuests(profiles []service.Profile, nodeBase string) error {
	var path string
	for i := range profiles {
		profile := &profiles[i]
		if !profile.MountGuest {
			continue
		}
		if path == "" {
			server, err := os.Executable()
			if err != nil {
				return err
			}
			path, err = publishGuestBootstrap(nodeBase, filepath.Join(filepath.Dir(server), filepath.Base(api.GuestBinaryMountPath)))
			if err != nil {
				return fmt.Errorf("publish Guest bootstrap: %w", err)
			}
		}
		profile.GuestBinaryHostPath = path
	}
	return nil
}

func publishGuestBootstrap(nodeBase, source string) (string, error) {
	data, err := os.ReadFile(source)
	if err != nil {
		return "", err
	}
	if len(data) == 0 {
		return "", fmt.Errorf("Guest bootstrap binary is empty")
	}
	dir := filepath.Join(nodeBase, "guest-bootstrap", fmt.Sprintf("%x", sha256.Sum256(data)))
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", err
	}
	target := filepath.Join(dir, filepath.Base(api.GuestBinaryMountPath))
	if _, err := os.Lstat(target); os.IsNotExist(err) {
		file, err := os.CreateTemp(dir, ".guest-")
		if err != nil {
			return "", err
		}
		defer os.Remove(file.Name())
		_, writeErr := file.Write(data)
		modeErr := file.Chmod(0555)
		syncErr := file.Sync()
		closeErr := file.Close()
		for _, err := range []error{writeErr, modeErr, syncErr, closeErr} {
			if err != nil {
				return "", err
			}
		}
		if err := os.Link(file.Name(), target); err != nil && !os.IsExist(err) {
			return "", err
		}
		directory, err := os.Open(dir)
		if err != nil {
			return "", err
		}
		defer directory.Close()
		if err := directory.Sync(); err != nil {
			return "", err
		}
	}
	info, err := os.Lstat(target)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0555 {
		return "", fmt.Errorf("unsafe published Guest bootstrap")
	}
	existing, err := os.ReadFile(target)
	if err != nil {
		return "", err
	}
	if !bytes.Equal(existing, data) {
		return "", fmt.Errorf("published Guest bootstrap does not match its digest")
	}
	return target, nil
}
