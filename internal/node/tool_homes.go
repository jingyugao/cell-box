// SPDX-License-Identifier: Apache-2.0

package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

// PrepareToolHomes reserves identities on the same disk as the credentials.
// Never recycle a UID on revocation or adopt a populated, unmanaged directory.
func PrepareToolHomes(base string, grants guestapi.ToolGrants, reserved map[uint32]bool) (map[string]guestapi.CredentialHome, error) {
	dir := filepath.Join(base, "credentials")
	if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
		return nil, err
	}
	if err := checkHomeOwner(dir, 0); err != nil {
		return nil, err
	}
	root, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err = unix.Flock(int(root.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EWOULDBLOCK) || time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(10 * time.Millisecond)
	}
	ledger := filepath.Join(dir, ".uids.json")
	ids := map[string]uint32{}
	data, err := os.ReadFile(ledger)
	if os.IsNotExist(err) {
		if _, err := root.Readdirnames(1); err != io.EOF {
			return nil, errors.New("missing UID registry in non-empty credential store")
		}
	} else if err != nil {
		return nil, err
	} else if json.Unmarshal(data, &ids) != nil || ids == nil {
		return nil, errors.New("invalid tool UID registry")
	}

	used := map[uint32]bool{}
	for name, uid := range ids {
		if !(guestapi.CredentialHome{Name: name, UID: uid}).Valid() || used[uid] {
			return nil, errors.New("invalid or duplicate tool UID")
		}
		used[uid] = true
	}
	names := make([]string, 0, len(grants))
	for id := range grants {
		names = append(names, id)
	}
	slices.Sort(names)
	homes := make(map[string]guestapi.CredentialHome, len(names))
	next := uint32(guestapi.MinToolUID)
	dirty := false
	for _, id := range names {
		if !guestapi.ValidToolName(id) {
			return nil, errors.New("invalid tool name")
		}
		uid, ok := ids[id]
		if !ok {
			if _, err := os.Lstat(filepath.Join(dir, id)); !os.IsNotExist(err) {
				return nil, fmt.Errorf("unmanaged credential directory for %q", id)
			}
			for next <= guestapi.MaxToolUID && (used[next] || reserved[next]) {
				next++
			}
			if next > guestapi.MaxToolUID {
				return nil, errors.New("tool UID range exhausted")
			}
			uid = next
			ids[id] = uid
			used[uid] = true
			dirty = true
		}
		if reserved[uid] {
			return nil, fmt.Errorf("tool %q conflicts with a reserved identity", id)
		}
		homes[id] = guestapi.CredentialHome{Name: id, UID: uid, Writable: grants[id]}
	}
	// Commit before publishing directories. A retry can finish any missing ones.
	if dirty {
		if err := AtomicJSON(ledger, ids); err != nil {
			return nil, err
		}
	}
	for _, h := range homes {
		path := filepath.Join(dir, h.Name)
		if err := checkHomeOwner(path, h.UID); os.IsNotExist(err) {
			if err := publishToolHome(dir, path, h.UID); err != nil {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		}
	}
	return homes, nil
}

func checkHomeOwner(path string, uid uint32) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	st := fi.Sys().(*syscall.Stat_t)
	if !fi.IsDir() || fi.Mode().Perm() != 0700 || st.Uid != uid || st.Gid != uid {
		return fmt.Errorf("unexpected ownership or mode on %s", path)
	}
	return nil
}

func publishToolHome(dir, path string, uid uint32) error {
	tmp, err := os.MkdirTemp(dir, ".home-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	if err = os.Chown(tmp, int(uid), int(uid)); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	return SyncDir(dir)
}
