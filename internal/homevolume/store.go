// Package homevolume manages node-local, per-owner persistent home directories.
package homevolume

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

const DefaultBase = "/var/lib/cellbox"
const MountPath = "/home/agent"

// VolumeSpecHash identifies the immutable on-disk format for independent HOME volumes.
const VolumeSpecHash = "cellbox-home-volume-v1"

const (
	identityName = ".identity.json"
	initName     = ".identity.initializing"
	stateName    = ".state.json"
	lockDir      = ".home-locks"
)

var ownerPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// ErrBusy indicates that another operation currently owns this volume lock.
var ErrBusy = errors.New("persistent volume is busy")
var ErrStaleVolume = errors.New("persistent volume identity is stale")

// Identity ties a HOME directory to its logical owner and backing inode.
type Identity struct {
	ID       string `json:"id"`
	OwnerUID string `json:"ownerUID"`
	NodeName string `json:"nodeName"`
	SpecHash string `json:"specHash"`
	Device   uint64 `json:"device"`
	Inode    uint64 `json:"inode"`
}

type executionState struct {
	Phase            string `json:"phase"`
	Pod              string `json:"pod,omitempty"`
	Snapshot         string `json:"snapshot,omitempty"`
	ConsumedSnapshot string `json:"consumedSnapshot,omitempty"`
}

// RemoveVolume deletes an independently managed volume after validating its
// immutable identity and data inode. Missing volumes are already removed.
func RemoveVolume(base, volumeUID, node string) error {
	if strings.TrimSpace(node) == "" {
		return errors.New("node is required")
	}
	homes, dir, _, err := paths(base, volumeUID)
	if err != nil {
		return err
	}
	if err := ensurePrivateDir(homes, false); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	unlock, err := lockOwner(base, volumeUID, false)
	if errors.Is(err, fs.ErrNotExist) {
		if externalUID.MatchString(volumeUID) {
			if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
				return errors.New("cannot remove external volume without its lock")
			}
		}
		return nil
	}
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkPathNoSymlink(base, dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := verify(base, volumeUID, node, VolumeSpecHash, ""); err != nil {
		return err
	}
	return os.RemoveAll(dir)
}

// SyncVolume flushes an independently managed volume after validating its
// immutable identity and backing inode.
func SyncVolume(base, volumeUID, node, id string) error {
	if strings.TrimSpace(node) == "" || id == "" {
		return errors.New("node and volume identity are required")
	}
	unlock, err := lockOwner(base, volumeUID, false)
	if err != nil {
		return err
	}
	defer unlock()
	_, _, data, err := paths(base, volumeUID)
	if err != nil {
		return err
	}
	if _, err := verify(base, volumeUID, node, VolumeSpecHash, id); err != nil {
		return err
	}
	f, err := os.Open(data)
	if err != nil {
		return err
	}
	err = syncFS(int(f.Fd()))
	closeErr := f.Close()
	if err != nil {
		return fmt.Errorf("sync home volume filesystem: %w", err)
	}
	return closeErr
}

// PromoteLegacy converts a legacy per-sandbox HOME into an independent HOME
// volume in place. The caller must first ensure the legacy runtime is stopped
// and cleaned up. A missing legacy HOME is initialized as an empty volume.
func PromoteLegacy(base, owner, node, spec string) error {
	if strings.TrimSpace(node) == "" {
		return errors.New("node is required")
	}
	homes, dir, data, err := paths(base, owner)
	if err != nil {
		return err
	}
	if err := ensurePrivateDir(homes, false); errors.Is(err, fs.ErrNotExist) {
		_, err := Prepare(base, owner, node, VolumeSpecHash, true)
		return err
	} else if err != nil {
		return err
	}
	// Older layouts may have the data directory but no lock directory. Create
	// the lock directory before taking the owner lock so promotion is atomic
	// with respect to all normal HOME operations.
	if err := ensureLockDir(homes, true); err != nil {
		return err
	}
	unlock, err := lockOwner(base, owner, true)
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkPathNoSymlink(base, dir); errors.Is(err, fs.ErrNotExist) {
		if err := ensureOwnerDir(dir); err != nil {
			return err
		}
		_, err := initializeHome(dir, data, owner, node, VolumeSpecHash)
		return err
	} else if err != nil {
		return err
	}
	markerPath := filepath.Join(dir, identityName)
	if _, markerErr := os.Lstat(markerPath); errors.Is(markerErr, fs.ErrNotExist) {
		if spec != "" {
			return errors.New("legacy spec is required to identify an existing HOME")
		}
		// With no legacy identity, initializeHome accepts only a genuinely empty
		// unknown directory (or a matching interrupted initialization). It
		// refuses non-empty data whose ownership cannot be established.
		_, err := initializeHome(dir, data, owner, node, VolumeSpecHash)
		return err
	} else if markerErr != nil {
		return markerErr
	}
	if spec == "" {
		// Empty legacy spec cannot identify a legacy marker. A marker already
		// promoted to the independent-volume format is safe to retry.
		if _, err := verify(base, owner, node, VolumeSpecHash, ""); err == nil {
			return removeVolumeState(filepath.Join(dir, stateName))
		}
		return errors.New("legacy spec is required to promote an existing HOME")
	}
	identity, err := verify(base, owner, node, spec, "")
	if err != nil {
		// A successful conversion is an idempotent retry.
		if _, promotedErr := verify(base, owner, node, VolumeSpecHash, ""); promotedErr == nil {
			return removeVolumeState(filepath.Join(dir, stateName))
		}
		return err
	}
	statePath := filepath.Join(dir, stateName)
	state, err := readState(statePath)
	if err != nil {
		return err
	}
	f, err := os.Open(data)
	if err != nil {
		return err
	}
	err = syncFS(int(f.Fd()))
	closeErr := f.Close()
	if err != nil {
		return fmt.Errorf("sync home filesystem: %w", err)
	}
	if closeErr != nil {
		return closeErr
	}
	state.Phase, state.Pod = "new", ""
	state.Snapshot, state.ConsumedSnapshot = "", ""
	// Commit the reset before changing the identity marker. If the marker write
	// fails, retry still recognizes the legacy identity and repeats this reset;
	// the reverse order could leave a promoted identity with stale active state.
	if err := writeJSONAtomic(statePath, state, 0600); err != nil {
		return err
	}
	identity.SpecHash = VolumeSpecHash
	if err := writeJSONAtomic(filepath.Join(dir, identityName), identity, 0600); err != nil {
		return err
	}
	return removeVolumeState(statePath)
}

func removeVolumeState(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil {
		return err
	}
	return closeErr
}

type initializingIdentity struct {
	ID       string `json:"id"`
	OwnerUID string `json:"ownerUID"`
	NodeName string `json:"nodeName"`
	SpecHash string `json:"specHash"`
}

// New independent volumes may pin a separately mounted store. Its identifier
// travels with the internal UID through the existing tickets and checkpoints.
// Neither the public volume ID nor the current default selects an existing disk.
var externalUID = regexp.MustCompile(`^vol-x([0-9a-f]{16})-[0-9a-f]{32}$`)
var storeID = regexp.MustCompile(`^[0-9a-f]{16}$`)

func validateStore(base, id string) error {
	if !storeID.MatchString(id) {
		return errors.New("home store ID must be 16 lowercase hex digits")
	}
	root := filepath.Join(base, "home-store")
	if err := checkPathNoSymlink(base, root); err != nil {
		return fmt.Errorf("home store unavailable: %v", err)
	}
	if err := ensurePrivateDir(root, false); err != nil {
		return fmt.Errorf("invalid home store: %v", err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(root, &st); err != nil || st.Uid != uint32(os.Geteuid()) {
		return errors.New("untrusted home store owner")
	}
	marker := filepath.Join(root, ".store-id")
	info, err := os.Lstat(marker)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 17 || info.Mode().Perm()&0022 != 0 || info.Sys().(*syscall.Stat_t).Uid != st.Uid {
		return errors.New("missing or invalid home store marker")
	}
	value, err := os.ReadFile(marker)
	if err != nil || strings.TrimSuffix(string(value), "\n") != id {
		return errors.New("home store identity mismatch")
	}
	return nil
}

// ValidateExternalStore checks the configured mount before accepting new volumes.
func ValidateExternalStore(base, id string) error {
	if err := validateStore(base, id); err != nil {
		return err
	}
	var parent, store syscall.Stat_t
	if syscall.Stat(base, &parent) != nil || syscall.Stat(filepath.Join(base, "home-store"), &store) != nil || parent.Dev == store.Dev {
		return errors.New("home store must be mounted on a separate filesystem")
	}
	return nil
}

// Path returns the data directory for an owner after validating the owner key.
func Path(base, owner string) (string, error) {
	if !validOwner(owner) {
		return "", fmt.Errorf("invalid home owner %q", owner)
	}
	if strings.TrimSpace(base) == "" {
		return "", errors.New("home base is empty")
	}
	if !filepath.IsAbs(filepath.Clean(base)) {
		return "", errors.New("home base must be an absolute path")
	}
	if externalUID.MatchString(owner) {
		return filepath.Join(base, "home-store", owner, "data"), nil
	}
	return filepath.Join(base, "homes", owner, "data"), nil
}

func validOwner(owner string) bool { return ownerPattern.MatchString(owner) }

func paths(base, owner string) (homes, dir, data string, err error) {
	data, err = Path(base, owner)
	if err != nil {
		return
	}
	if match := externalUID.FindStringSubmatch(owner); match != nil {
		if err = validateStore(base, match[1]); err != nil {
			return
		}
	}
	dir = filepath.Dir(data)
	homes = filepath.Dir(dir)
	return
}

// Prepare creates a home only when initialize is true. Existing homes are
// returned only after their immutable identity and backing inode are verified.
func Prepare(base, owner, node, spec string, initialize bool) (Identity, error) {
	if initialize && (strings.TrimSpace(node) == "" || strings.TrimSpace(spec) == "") {
		return Identity{}, errors.New("node and spec are required to initialize a home")
	}
	homes, dir, data, err := paths(base, owner)
	if err != nil {
		return Identity{}, err
	}
	if initialize {
		if err := mkdirPrivatePath(base); err != nil {
			return Identity{}, err
		}
		if err := ensurePrivateDir(homes, !externalUID.MatchString(owner)); err != nil {
			return Identity{}, err
		}
		if err := ensureLockDir(homes, true); err != nil {
			return Identity{}, err
		}
	} else if err := ensurePrivateDir(homes, false); err != nil {
		return Identity{}, err
	}
	unlock, err := lockOwner(base, owner, initialize)
	if err != nil {
		return Identity{}, err
	}
	defer unlock()

	if initialize {
		if err := ensureOwnerDir(dir); err != nil {
			return Identity{}, err
		}
		return initializeHome(dir, data, owner, node, spec)
	}
	return verify(base, owner, node, spec, "")
}

// Verify validates the marker and data inode without modifying the filesystem.
// Empty node or spec values skip that corresponding comparison.
func Verify(base, owner, node, spec, id string) (Identity, error) {
	return verify(base, owner, node, spec, id)
}

// WithVolume validates and exclusively accesses an independent volume while
// holding the same per-owner lock used by lifecycle operations. Lock
// acquisition is nonblocking and returns ErrBusy if the owner is in use.
func WithVolume(ctx context.Context, base, owner, node string, work func(string) error) error {
	if work == nil {
		return errors.New("volume callback is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	unlock, err := lockOwnerContext(ctx, base, owner, false)
	if err != nil {
		if errors.Is(err, ErrBusy) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errors.New("persistent volume access unavailable")
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	identity, err := Verify(base, owner, node, VolumeSpecHash, "")
	if err != nil {
		return ErrStaleVolume
	}
	_, _, data, err := paths(base, owner)
	if err != nil {
		return fmt.Errorf("%w: invalid volume identity", ErrStaleVolume)
	}
	current, err := identityForData(data, identity.ID, owner, node, VolumeSpecHash)
	if err != nil || current.Device != identity.Device || current.Inode != identity.Inode {
		return ErrStaleVolume
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := work(data); err != nil {
		return err
	}
	return ctx.Err()
}

// VerifyExecution checks the parent sandbox's durable claim before a child
// Gofer may open HOME. A valid directory alone does not authorize execution.
func VerifyExecution(base, owner, spec, id, pod string) error {
	if id == "" || pod == "" {
		return errors.New("home and execution identities are required")
	}
	unlock, err := lockOwner(base, owner, false)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := Verify(base, owner, "", spec, id); err != nil {
		return err
	}
	_, dir, _, err := paths(base, owner)
	if err != nil {
		return err
	}
	state, err := readState(filepath.Join(dir, stateName))
	if err != nil {
		return err
	}
	if state.Phase != "active" || state.Pod != pod {
		return errors.New("home is not claimed by this execution Pod")
	}
	return nil
}

func verify(base, owner, node, spec, id string) (Identity, error) {
	_, dir, data, err := paths(base, owner)
	if err != nil {
		return Identity{}, err
	}
	if err := checkPathNoSymlink(base, filepath.Join(dir, identityName)); err != nil {
		return Identity{}, err
	}
	identity, err := readIdentity(filepath.Join(dir, identityName))
	if err != nil {
		return Identity{}, err
	}
	if identity.OwnerUID != owner || (node != "" && identity.NodeName != node) || (spec != "" && identity.SpecHash != spec) || (id != "" && identity.ID != id) {
		return Identity{}, errors.New("home identity does not match requested owner, node, spec, or id")
	}
	if err := verifyData(data, identity); err != nil {
		return Identity{}, err
	}
	return identity, nil
}

// Checkpoint flushes the home filesystem and records a suspended snapshot for
// the currently active execution Pod.
func Checkpoint(base, owner, id, pod, snapshot string) error {
	if pod == "" || snapshot == "" {
		return errors.New("pod and snapshot are required")
	}
	if _, err := Verify(base, owner, "", "", id); err != nil {
		return err
	}
	unlock, err := lockOwner(base, owner, false)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := Verify(base, owner, "", "", id); err != nil {
		return err
	}
	_, dir, data, err := paths(base, owner)
	if err != nil {
		return err
	}
	state, err := readState(filepath.Join(dir, stateName))
	if err != nil {
		return err
	}
	if state.Phase != "active" || state.Pod != pod {
		return errors.New("home execution pod is not active")
	}
	if snapshot == state.ConsumedSnapshot {
		return errors.New("snapshot was already consumed")
	}
	f, err := os.Open(data)
	if err != nil {
		return err
	}
	err = syncFS(int(f.Fd()))
	closeErr := f.Close()
	if err != nil {
		return fmt.Errorf("sync home filesystem: %w", err)
	}
	if closeErr != nil {
		return closeErr
	}
	state.Phase, state.Pod, state.Snapshot = "suspended", "", snapshot
	return writeJSONAtomic(filepath.Join(dir, stateName), state, 0600)
}

// ValidateCheckpoint confirms that the home is suspended at the given snapshot.
func ValidateCheckpoint(base, owner, id, snapshot string) error {
	if _, err := Verify(base, owner, "", "", id); err != nil {
		return err
	}
	_, dir, _, err := paths(base, owner)
	if err != nil {
		return err
	}
	state, err := readState(filepath.Join(dir, stateName))
	if err != nil {
		return err
	}
	if snapshot == "" || state.Phase != "suspended" || state.Snapshot != snapshot {
		return errors.New("home checkpoint does not match")
	}
	return nil
}

// ClaimExecution atomically claims a new or suspended home for a single Pod.
func ClaimExecution(base, owner, id, pod, snapshot string) error {
	if pod == "" {
		return errors.New("pod is required")
	}
	unlock, err := lockOwner(base, owner, false)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := Verify(base, owner, "", "", id); err != nil {
		return err
	}
	return claimExecutionLocked(base, owner, id, pod, snapshot)
}

// claimExecutionLocked requires the caller to hold lockOwner for owner.
func claimExecutionLocked(base, owner, id, pod, snapshot string) error {
	_, dir, _, err := paths(base, owner)
	if err != nil {
		return err
	}
	state, err := readState(filepath.Join(dir, stateName))
	if err != nil {
		return err
	}
	if snapshot == "" {
		if state.Phase != "new" || state.Snapshot != "" {
			return errors.New("home cannot be claimed as a new execution")
		}
	} else if state.Phase != "suspended" || state.Snapshot != snapshot || state.ConsumedSnapshot == snapshot {
		return errors.New("home checkpoint cannot be resumed")
	}
	state.Phase, state.Pod = "active", pod
	if snapshot != "" {
		state.ConsumedSnapshot = snapshot
		state.Snapshot = ""
	}
	return writeJSONAtomic(filepath.Join(dir, stateName), state, 0600)
}

// Remove deletes only the validated owner's directory. Missing homes are
// already removed; recursive deletion does not follow symlinks inside data.
func Remove(base, owner, node, spec string) error {
	homes, dir, _, err := paths(base, owner)
	if err != nil {
		return err
	}
	if err := ensurePrivateDir(homes, false); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	unlock, err := lockOwner(base, owner, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkPathNoSymlink(base, dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	identity, err := Verify(base, owner, node, spec, "")
	if err != nil {
		return err
	}
	if identity.OwnerUID != owner {
		return errors.New("refusing to remove a home owned by another identity")
	}
	return os.RemoveAll(dir)
}

var syncFS = func(fd int) error { return unix.Syncfs(fd) }

func initializeHome(dir, data, owner, node, spec string) (Identity, error) {
	marker := filepath.Join(dir, identityName)
	initMarker := filepath.Join(dir, initName)
	if _, err := os.Lstat(marker); err == nil {
		identity, err := readIdentity(marker)
		if err != nil {
			return Identity{}, err
		}
		if identity.OwnerUID != owner || identity.NodeName != node || identity.SpecHash != spec {
			return Identity{}, errors.New("home identity does not match requested owner, node, or spec")
		}
		if err := verifyData(data, identity); err != nil {
			return Identity{}, err
		}
		if spec == VolumeSpecHash {
			if err := removeVolumeState(filepath.Join(dir, stateName)); err != nil {
				return Identity{}, err
			}
			if err := removeMatchingInitMarker(initMarker, identity); err != nil {
				return Identity{}, err
			}
			return identity, nil
		}
		_, stateErr := readState(filepath.Join(dir, stateName))
		if errors.Is(stateErr, fs.ErrNotExist) {
			partial, initErr := readInitializing(initMarker)
			if initErr != nil || !matchesInitializing(partial, identity) {
				return Identity{}, errors.New("missing home state without a matching interrupted initialization")
			}
			entries, readErr := os.ReadDir(data)
			if readErr != nil {
				return Identity{}, readErr
			}
			if len(entries) != 0 {
				return Identity{}, errors.New("refusing to reset state for a non-empty home")
			}
			if err := writeJSONAtomic(filepath.Join(dir, stateName), executionState{Phase: "new"}, 0600); err != nil {
				return Identity{}, err
			}
			return identity, removeInitMarker(initMarker)
		}
		if stateErr != nil {
			return Identity{}, stateErr
		}
		if err := removeMatchingInitMarker(initMarker, identity); err != nil {
			return Identity{}, err
		}
		return identity, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return Identity{}, err
	}

	st, err := os.Lstat(dir)
	if err != nil {
		return Identity{}, err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return Identity{}, errors.New("home owner path is not a real directory")
	}
	init, err := readInitializing(initMarker)
	if errors.Is(err, fs.ErrNotExist) {
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			return Identity{}, readErr
		}
		if len(entries) != 0 {
			return Identity{}, errors.New("refusing to initialize a non-empty unknown home directory")
		}
		id, idErr := randomID()
		if idErr != nil {
			return Identity{}, idErr
		}
		init = initializingIdentity{ID: id, OwnerUID: owner, NodeName: node, SpecHash: spec}
		if err := writeJSONAtomic(initMarker, init, 0600); err != nil {
			return Identity{}, err
		}
	} else if err != nil {
		return Identity{}, err
	} else if init.OwnerUID != owner || init.NodeName != node || init.SpecHash != spec || init.ID == "" {
		return Identity{}, errors.New("partial home initialization identity does not match")
	}

	if err := ensurePrivateDir(data, true); err != nil {
		return Identity{}, err
	}
	entries, err := os.ReadDir(data)
	if err != nil {
		return Identity{}, err
	}
	if len(entries) != 0 {
		return Identity{}, errors.New("refusing to adopt non-empty data directory during partial initialization")
	}
	identity, err := identityForData(data, init.ID, owner, node, spec)
	if err != nil {
		return Identity{}, err
	}
	if err := writeJSONAtomic(marker, identity, 0600); err != nil {
		return Identity{}, err
	}
	if spec != VolumeSpecHash {
		if err := writeJSONAtomic(filepath.Join(dir, stateName), executionState{Phase: "new"}, 0600); err != nil {
			return Identity{}, err
		}
	}
	if err := os.Remove(initMarker); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Identity{}, err
	}
	return identity, nil
}

func matchesInitializing(partial initializingIdentity, identity Identity) bool {
	return partial.ID == identity.ID && partial.OwnerUID == identity.OwnerUID && partial.NodeName == identity.NodeName && partial.SpecHash == identity.SpecHash
}

func removeMatchingInitMarker(path string, identity Identity) error {
	partial, err := readInitializing(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !matchesInitializing(partial, identity) {
		return errors.New("initializing marker does not match home identity")
	}
	return removeInitMarker(path)
}

func removeInitMarker(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func identityForData(data, id, owner, node, spec string) (Identity, error) {
	fi, err := os.Lstat(data)
	if err != nil {
		return Identity{}, err
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return Identity{}, errors.New("home data is not a real directory")
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return Identity{}, errors.New("home data inode information is unavailable")
	}
	return Identity{ID: id, OwnerUID: owner, NodeName: node, SpecHash: spec, Device: uint64(st.Dev), Inode: st.Ino}, nil
}

func verifyData(data string, identity Identity) error {
	current, err := identityForData(data, identity.ID, identity.OwnerUID, identity.NodeName, identity.SpecHash)
	if err != nil {
		return err
	}
	if current.Device != identity.Device || current.Inode != identity.Inode {
		return errors.New("home data inode does not match its identity")
	}
	return nil
}

func readIdentity(path string) (Identity, error) {
	var identity Identity
	if err := readPrivateJSON(path, &identity); err != nil {
		return Identity{}, err
	}
	if identity.ID == "" || identity.OwnerUID == "" || identity.NodeName == "" || identity.SpecHash == "" || identity.Device == 0 || identity.Inode == 0 {
		return Identity{}, errors.New("home identity marker is incomplete")
	}
	return identity, nil
}

func readState(path string) (executionState, error) {
	var state executionState
	if err := readPrivateJSON(path, &state); err != nil {
		return state, err
	}
	switch state.Phase {
	case "new":
		if state.Pod != "" || state.Snapshot != "" {
			return state, errors.New("invalid new home state")
		}
	case "active":
		if state.Pod == "" || state.Snapshot != "" {
			return state, errors.New("invalid active home state")
		}
	case "suspended":
		if state.Pod != "" || state.Snapshot == "" {
			return state, errors.New("invalid suspended home state")
		}
	default:
		return state, errors.New("invalid home execution state")
	}
	return state, nil
}

func readInitializing(path string) (initializingIdentity, error) {
	var identity initializingIdentity
	if err := readPrivateJSON(path, &identity); err != nil {
		return identity, err
	}
	if identity.ID == "" {
		return identity, errors.New("partial home identity is incomplete")
	}
	return identity, nil
}

func readPrivateJSON(path string, dst any) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0 || fi.Mode().Perm()&0077 != 0 {
		return errors.New("home metadata is not a private regular file")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, dst); err != nil {
		return fmt.Errorf("decode home metadata: %w", err)
	}
	return nil
}

func writeJSONAtomic(path string, value any, mode fs.FileMode) error {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".home-tmp-")
	if err != nil {
		return err
	}
	tmp := file.Name()
	defer os.Remove(tmp)
	if err := file.Chmod(mode); err != nil {
		file.Close()
		return err
	}
	b, err := json.Marshal(value)
	if err != nil {
		file.Close()
		return err
	}
	if _, err := file.Write(append(b, '\n')); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	closeErr := d.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func randomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func mkdirPrivatePath(path string) error {
	clean := filepath.Clean(path)
	if !filepath.IsAbs(clean) {
		return errors.New("home base must be an absolute path")
	}
	current := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(clean, current), current) {
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		fi, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			if err := os.Mkdir(current, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			fi, err = os.Lstat(current)
		}
		if err != nil {
			return err
		}
		if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("home base path component %q is not a real directory", current)
		}
	}
	return nil
}

func ensurePrivateDir(path string, create bool) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) && create {
		if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		fi, err = os.Lstat(path)
	}
	if err != nil {
		return err
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%q is not a real directory", path)
	}
	if fi.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("%q is not private", path)
	}
	return nil
}

func ensureOwnerDir(path string) error {
	if err := ensurePrivateDir(path, true); err != nil {
		return err
	}
	return nil
}

func ensureLockDir(homes string, create bool) error {
	path := filepath.Join(homes, lockDir)
	return ensurePrivateDir(path, create)
}

func lockOwner(base, owner string, create bool) (func(), error) {
	if !validOwner(owner) {
		return nil, fmt.Errorf("invalid home owner %q", owner)
	}
	homes, _, _, err := paths(base, owner)
	if err != nil {
		return nil, err
	}
	if err := ensureLockDir(homes, create); err != nil {
		return nil, err
	}
	path := filepath.Join(homes, lockDir, owner+".lock")
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	f, err := os.OpenFile(path, flags|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

func lockOwnerContext(ctx context.Context, base, owner string, create bool) (func(), error) {
	if !validOwner(owner) {
		return nil, errors.New("invalid persistent volume owner")
	}
	homes, _, _, err := paths(base, owner)
	if err != nil {
		return nil, err
	}
	if err := ensureLockDir(homes, create); err != nil {
		return nil, err
	}
	path := filepath.Join(homes, lockDir, owner+".lock")
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	closeFile := func() { _ = f.Close() }
	if err := ctx.Err(); err != nil {
		closeFile()
		return nil, err
	}
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == syscall.EWOULDBLOCK || err == syscall.EAGAIN {
		closeFile()
		return nil, ErrBusy
	}
	if err != nil {
		closeFile()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		closeFile()
	}, nil
}

func checkPathNoSymlink(base, target string) error {
	base = filepath.Clean(base)
	target = filepath.Clean(target)
	if !filepath.IsAbs(base) || !filepath.IsAbs(target) {
		return errors.New("home paths must be absolute")
	}
	rel, err := filepath.Rel(base, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("home path escapes configured base")
	}
	current := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(target, current), current) {
		if part == "" {
			continue
		}
		current = filepath.Join(current, part)
		fi, err := os.Lstat(current)
		if err != nil {
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink in home path at %q", current)
		}
	}
	return nil
}
