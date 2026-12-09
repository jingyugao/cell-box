package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"os"
	"syscall"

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
	if err := validateSelectorIsolation(s.config, b.Profile); err != nil {
		fail(w, apiError("UNSUPPORTED_CAPABILITY", "Writable debug path conflicts with workload selector"))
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
	// The intent is durable before selector publication or any future Guest RPC.
	status.DesiredRevision, status.PreviousRevision, status.State, status.RequestID, status.Error = revision, status.ActiveRevision, "switching", requestID, nil
	err = s.store.Write(r.Context(), func(tx *storeTx) error { return putWorkload(tx, b, status) })
	if err != nil {
		fail(w, err)
		return
	}
	err = s.publishWorkloadSelector(b, status.ActiveRevision)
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

func (s *Service) publishWorkloadSelector(b boxRecord, revision string) error {
	if !validName.MatchString(b.Box.ID) || !guestapi.ValidReleaseDigest(revision) {
		return errors.New("invalid selector")
	}
	if err := validateSelectorIsolation(s.config, b.Profile); err != nil {
		return err
	}
	rootDir, err := openSelectorRoot(s.selectorBase(b.Profile))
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
func (s *Service) selectorBase(p Profile) string {
	return selectorBase(s.config, p)
}

// The base is an existing, controlled service mount, not a Release mount.
func openSelectorRoot(base string) (*os.File, error) {
	fd, err := unix.Openat2(unix.AT_FDCWD, base, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return nil, err
	}
	dir := os.NewFile(uintptr(fd), base)
	if err = trustedSelectorDir(dir); err != nil {
		dir.Close()
		return nil, err
	}
	err = unix.Mkdirat(fd, "workload-selectors", 0755)
	if err != nil && !errors.Is(err, unix.EEXIST) {
		dir.Close()
		return nil, err
	}
	if err == nil {
		if err = dir.Sync(); err != nil {
			dir.Close()
			return nil, err
		}
	}
	next, err := unix.Openat2(fd, "workload-selectors", &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
	dir.Close()
	if err != nil {
		return nil, err
	}
	dir = os.NewFile(uintptr(next), "workload-selectors")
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
	if err = s.publishWorkloadSelector(b, status.ActiveRevision); err != nil {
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
	// Warm Pods can be prepared before the first Box exists.
	for _, p := range s.config.Profiles {
		if p.WorkloadHotSwitch {
			dir, err := openSelectorRoot(s.selectorBase(p))
			if err != nil {
				return fmt.Errorf("initialize workload selector directory: %w", err)
			}
			dir.Close()
		}
	}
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
		if err := validateSelectorIsolation(s.config, b.Profile); err != nil {
			return fmt.Errorf("recover profile %s: %w", b.Profile.ID, err)
		}
		if err = s.ensureWorkloadSelector(ctx, b); err != nil {
			return err
		}
	}
	return nil
}
