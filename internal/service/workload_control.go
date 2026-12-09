package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/jingyugao/cell-box/api/agentconfig"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/agents"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

const workloadStatusKind = "workload_status"
const workloadRequestKind = "workload_requests"

type workloadStatus struct {
	DesiredRevision  string    `json:"desiredRevision"`
	ActiveRevision   string    `json:"activeRevision"`
	PreviousRevision string    `json:"previousRevision"`
	State            string    `json:"state"`
	RequestID        string    `json:"requestId"`
	Error            *APIError `json:"error"`
}

func initialWorkload(b boxRecord) workloadStatus {
	return workloadStatus{DesiredRevision: b.Box.HarnessRevision, ActiveRevision: b.Box.HarnessRevision, State: "idle"}
}

func workloadRequestKey(boxID, requestID string) string { return hash(boxID + "\x00" + requestID) }

func loadWorkload(ctx context.Context, db sqlReader, b boxRecord) (workloadStatus, error) {
	status, err := readRecord[workloadStatus](ctx, db, workloadStatusKind, b.Box.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return initialWorkload(b), nil
	}
	return status, err
}

func (s *Service) getWorkload(w http.ResponseWriter, r *http.Request) {
	b, err := s.box(clientID(r), r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	requestID := r.URL.Query().Get("requestId")
	var status workloadStatus
	if requestID != "" {
		if !validName.MatchString(requestID) {
			fail(w, apiError("INVALID_REQUEST", "Invalid requestId"))
			return
		}
		status, err = readRecord[workloadStatus](r.Context(), s.store.db, workloadRequestKind, workloadRequestKey(b.Box.ID, requestID))
		if errors.Is(err, sql.ErrNoRows) {
			err = apiError("NOT_FOUND", "Workload request not found")
		}
	} else {
		status, err = loadWorkload(r.Context(), s.store.db, b)
	}
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// A separate request record preserves idempotency even after later attempts.
func putWorkload(tx *storeTx, b boxRecord, status workloadStatus) error {
	if err := tx.put(workloadStatusKind, b.Box.ID, b.ClientID, b.Box.ID, status); err != nil {
		return err
	}
	return tx.put(workloadRequestKind, workloadRequestKey(b.Box.ID, status.RequestID), b.ClientID, b.Box.ID, status)
}

func (s *Service) switchWorkload(w http.ResponseWriter, r *http.Request, revision string, expected *string, requestID string) {
	if !guestapi.ValidReleaseDigest(revision) || expected == nil || !guestapi.ValidReleaseDigest(*expected) || !validName.MatchString(requestID) {
		fail(w, apiError("INVALID_REQUEST", "revision, expectedRevision and a valid requestId are required"))
		return
	}
	id := r.PathValue("id")
	unlock := s.workloads.lock(id)
	defer unlock()
	// Replays are queries and must remain available even if the Box has since
	// stopped or entered a lifecycle operation.
	if _, err := s.box(clientID(r), id); err != nil {
		fail(w, err)
		return
	}
	old, err := readRecord[workloadStatus](r.Context(), s.store.db, workloadRequestKind, workloadRequestKey(id, requestID))
	if err == nil {
		if old.DesiredRevision != revision {
			fail(w, apiError("CONFLICT", "requestId already belongs to a different revision"))
			return
		}
		writeJSON(w, http.StatusOK, old)
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		fail(w, err)
		return
	}
	b, release, err := s.beginIOWithPolicy(clientID(r), id, true)
	if err != nil {
		fail(w, err)
		return
	}
	defer release()
	if !profileCapabilities(b.Profile).WorkloadHotSwitch || !guestapi.ValidReleaseDigest(b.Box.HarnessRevision) {
		fail(w, apiError("UNSUPPORTED_CAPABILITY", "Box does not support pinned mounted workload hot switch"))
		return
	}
	var status workloadStatus
	// Check duplicates and CAS before doing filesystem work; serialize all writers
	// for this Box through the lock and the durable database transaction.
	duplicate := false
	err = s.store.Write(r.Context(), func(tx *storeTx) error {
		var e error
		b, e = tx.Box(clientID(r), id)
		if e != nil {
			return e
		}
		old, e := readRecord[workloadStatus](tx.ctx, tx.tx, workloadRequestKind, workloadRequestKey(id, requestID))
		if e == nil {
			if old.DesiredRevision != revision {
				return apiError("CONFLICT", "requestId already belongs to a different revision")
			}
			status, duplicate = old, true
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		status, e = loadWorkload(tx.ctx, tx.tx, b)
		if e != nil {
			return e
		}
		if status.State == "switching" || status.State == "rolling_back" {
			return apiError("CONFLICT", "Workload operation is in progress")
		}
		if status.ActiveRevision != *expected {
			return apiError("CONFLICT", "expectedRevision does not match activeRevision")
		}
		return nil
	})
	if err != nil {
		fail(w, err)
		return
	}
	if duplicate {
		writeJSON(w, http.StatusOK, status)
		return
	}
	if err = validateWorkloadCandidate(b.Profile, revision); err != nil {
		fail(w, apiError("INVALID_REQUEST", "Invalid v1alpha2 workload candidate: "+err.Error()))
		return
	}
	// The intent is durable before selector publication or any future Guest RPC.
	status.DesiredRevision, status.PreviousRevision, status.State, status.RequestID, status.Error = revision, status.ActiveRevision, "switching", requestID, nil
	err = s.store.Write(r.Context(), func(tx *storeTx) error { return putWorkload(tx, b, status) })
	if err != nil {
		fail(w, err)
		return
	}
	err = publishWorkloadSelector(b, status.ActiveRevision)
	if err != nil {
		status.Error = &APIError{Code: "SELECTOR_WRITE_FAILED", Message: "Could not publish the active workload selector"}
	} else {
		status.Error = &APIError{Code: "GUEST_READY_UNAVAILABLE", Message: "Guest ready and process rollback are not yet supported; no switch was attempted"}
	}
	status.State = "failed"
	// Continue settling after a disconnected client; GET(requestId) resolves an
	// unknown HTTP outcome. If this write fails, startup recovery handles intent.
	if err = s.store.Write(s.ctx, func(tx *storeTx) error { return putWorkload(tx, b, status) }); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, status)
}

func workloadPaths(p Profile) (selectorRoot, releaseRoot string, err error) {
	root := p.Guest.Env[guestapi.WorkloadReleasesEnv]
	relative, ok := strings.CutPrefix(root, api.SharedMountPath+"/")
	if !ok || path.Clean(root) != root || relative == "" {
		return "", "", errors.New("invalid mounted release path")
	}
	selectorRoot = filepath.Join(p.SharedReadOnlyHostPath, ".cellbox-workload")
	releaseRoot = filepath.Join(p.SharedReadOnlyHostPath, filepath.FromSlash(relative))
	if p.HarnessHostPath != "" {
		releaseRoot = p.HarnessHostPath
	}
	return selectorRoot, releaseRoot, nil
}

// Check the actual service container paths before advertising the capability.
func validateWorkloadAccess(p Profile) error {
	// Helm supplies the exact hostPath mounts even when profiles live in an
	// external Secret; an image-local directory is not evidence of host access.
	if raw, ok := os.LookupEnv("CELLBOX_WORKLOAD_HOST_PATHS"); ok {
		var paths []string
		if err := json.Unmarshal([]byte(raw), &paths); err != nil {
			return fmt.Errorf("invalid CELLBOX_WORKLOAD_HOST_PATHS: %w", err)
		}
		required := []string{p.SharedReadOnlyHostPath}
		if p.HarnessHostPath != "" {
			required = append(required, p.HarnessHostPath)
		}
		for _, wanted := range required {
			found := false
			for _, mounted := range paths {
				if mounted == wanted {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("workload host path %s is not declared as a server mount", wanted)
			}
		}
	}
	dir, err := openSelectorRoot(p)
	if err != nil {
		return err
	}
	defer dir.Close()
	name := ".access-" + randomID("")
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	err = unix.Close(fd)
	removeErr := unix.Unlinkat(int(dir.Fd()), name, 0)
	if err != nil {
		return err
	}
	if removeErr != nil {
		return removeErr
	}
	_, release, err := workloadPaths(p)
	if err != nil {
		return err
	}
	fd, err = unix.Openat2(unix.AT_FDCWD, release, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return err
	}
	return unix.Close(fd)
}

func validateWorkloadCandidate(p Profile, revision string) error {
	_, root, err := workloadPaths(p)
	if err != nil {
		return err
	}
	release := filepath.Join(root, "versions", revision)
	dir, err := unix.Openat2(unix.AT_FDCWD, release, &unix.OpenHow{Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	fd, err := unix.Openat2(dir, "agent.yaml", &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), "agent.yaml")
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 1<<20 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return errors.New("invalid manifest")
	}
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(data) > 1<<20 {
		return errors.New("manifest too large")
	}
	m, err := agentconfig.Parse(data)
	if err != nil {
		return err
	}
	if m.APIVersion != agentconfig.Version2 {
		return errors.New("candidate must use v1alpha2")
	}
	return agents.ValidateMountedRelease(m, release)
}

func publishWorkloadSelector(b boxRecord, revision string) error {
	if !validName.MatchString(b.Box.ID) || !guestapi.ValidReleaseDigest(revision) {
		return errors.New("invalid selector")
	}
	rootDir, err := openSelectorRoot(b.Profile)
	if err != nil {
		return err
	}
	defer rootDir.Close()
	rootFD := int(rootDir.Fd())
	if err = unix.Mkdirat(rootFD, "boxes", 0755); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	if err = rootDir.Sync(); err != nil {
		return err
	}
	fd, err := unix.Openat2(rootFD, "boxes", &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(fd), "boxes")
	defer dir.Close()
	if err := trustedSelectorDir(dir); err != nil {
		return err
	}
	name := ".selector-" + randomID("")
	tmpFD, err := unix.Openat(fd, name, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0644)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(fd, name, 0)
	f := os.NewFile(uintptr(tmpFD), name)
	if err = f.Chmod(0644); err == nil {
		_, err = f.WriteString(revision + "\n")
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = unix.Renameat(fd, name, fd, b.Box.ID); err != nil {
		return err
	}
	return dir.Sync()
}

// Create missing selection directories on the host, syncing every parent entry.
func openSelectorRoot(p Profile) (*os.File, error) {
	root, _, err := workloadPaths(p)
	if err != nil {
		return nil, err
	}
	relative, err := filepath.Rel(p.SharedReadOnlyHostPath, root)
	if err != nil || !filepath.IsLocal(relative) || relative == "." {
		return nil, errors.New("invalid selector root")
	}
	fd, err := unix.Openat2(unix.AT_FDCWD, p.SharedReadOnlyHostPath, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), p.SharedReadOnlyHostPath)
	for _, component := range strings.Split(relative, string(filepath.Separator)) {
		if err = trustedSelectorDir(dir); err != nil {
			dir.Close()
			return nil, err
		}
		fd = int(dir.Fd())
		if err = unix.Mkdirat(fd, component, 0755); err != nil && !errors.Is(err, unix.EEXIST) {
			dir.Close()
			return nil, err
		}
		if err = dir.Sync(); err != nil {
			dir.Close()
			return nil, err
		}
		next, openErr := unix.Openat2(fd, component, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
		dir.Close()
		if openErr != nil {
			return nil, openErr
		}
		dir = os.NewFile(uintptr(next), component)
	}
	if err = trustedSelectorDir(dir); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func trustedSelectorDir(dir *os.File) error {
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return errors.New("untrusted workload selector directory")
	}
	return nil
}

// ensureWorkloadSelector persists the initial pin before publishing any selector.
func (s *Service) ensureWorkloadSelector(ctx context.Context, b boxRecord) error {
	if !profileCapabilities(b.Profile).WorkloadHotSwitch || !guestapi.ValidReleaseDigest(b.Box.HarnessRevision) {
		return nil
	}
	var status workloadStatus
	err := s.store.Write(ctx, func(tx *storeTx) error {
		var err error
		status, err = readRecord[workloadStatus](ctx, tx.tx, workloadStatusKind, b.Box.ID)
		if errors.Is(err, sql.ErrNoRows) {
			status = initialWorkload(b)
			return tx.put(workloadStatusKind, b.Box.ID, b.ClientID, b.Box.ID, status)
		}
		return err
	})
	if err != nil {
		return err
	}
	if err = publishWorkloadSelector(b, status.ActiveRevision); err != nil {
		return fmt.Errorf("recover workload selector for %s: %w", b.Box.ID, err)
	}
	if status.State == "switching" || status.State == "rolling_back" {
		status.State = "failed"
		status.Error = &APIError{Code: "INTERRUPTED", Message: "Workload operation interrupted by Cellbox restart; active selector restored"}
		return s.store.Write(ctx, func(tx *storeTx) error { return putWorkload(tx, b, status) })
	}
	return nil
}

func (s *Service) recoverWorkloads(ctx context.Context) error {
	// Old retention versions could leave status and request records after deleting a Box.
	if err := s.store.Write(ctx, func(tx *storeTx) error {
		return tx.exec(`DELETE FROM runtime_records WHERE kind IN ('workload_status','workload_requests') AND box_id NOT IN (SELECT id FROM runtime_records WHERE kind='boxes')`)
	}); err != nil {
		return err
	}
	boxes, err := listRecords[boxRecord](ctx, s.store.db, "boxes", "")
	if err != nil {
		return err
	}
	for _, b := range boxes {
		if b.Box.Phase == "deleted" {
			continue
		}
		if profileCapabilities(b.Profile).WorkloadHotSwitch && guestapi.ValidReleaseDigest(b.Box.HarnessRevision) {
			if err = validateWorkloadAccess(b.Profile); err != nil {
				return fmt.Errorf("recover profile %s workload host paths: %w", b.Profile.ID, err)
			}
		}
		if err = s.ensureWorkloadSelector(ctx, b); err != nil {
			return err
		}
	}
	return nil
}
