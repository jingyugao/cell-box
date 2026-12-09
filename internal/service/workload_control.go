package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

const workloadStatusKind = "workload_status"
const workloadRequestKind = "workload_requests"

type workloadStatus struct {
	DesiredRevision       string    `json:"desiredRevision"`
	ActiveRevision        string    `json:"activeRevision"`
	PreviousRevision      string    `json:"previousRevision"`
	State                 string    `json:"state"`
	RequestID             string    `json:"requestId"`
	Error                 *APIError `json:"error"`
	RollbackError         *APIError `json:"rollbackError,omitempty"`
	PreviousRollbackError *APIError `json:"previousRollbackError,omitempty"`
	Restored              bool      `json:"restored,omitempty"`
	Generation            int64     `json:"generation,omitempty"`
	ActiveGeneration      int64     `json:"activeGeneration,omitempty"`
	ActiveIdle            bool      `json:"activeIdle,omitempty"`
	CommitPending         bool      `json:"commitPending,omitempty"`
	RetryReconcile        bool      `json:"retryReconcile,omitempty"`
}

func (status workloadStatus) response() workloadStatus {
	status.Generation, status.ActiveGeneration, status.ActiveIdle = 0, 0, false
	status.CommitPending, status.RetryReconcile = false, false
	return status
}

func (status workloadStatus) selection() guestapi.WorkloadSelection {
	if status.CommitPending {
		return guestapi.WorkloadSelection{Revision: status.DesiredRevision, Generation: status.Generation}
	}
	generation := status.ActiveGeneration
	if generation == 0 && status.State == "ready" {
		// Older ready records already had the operation generation.
		generation = status.Generation
	}
	return guestapi.WorkloadSelection{Revision: status.ActiveRevision, Generation: generation}
}

func (status workloadStatus) guestOperation() guestapi.WorkloadSwitch {
	return guestapi.WorkloadSwitch{
		RequestID: status.RequestID, Generation: status.Generation,
		Revision: status.DesiredRevision, ActiveRevision: status.PreviousRevision,
	}
}

func (status workloadStatus) inProgress() bool {
	return status.State == "switching" || status.State == "rolling_back"
}

func (status workloadStatus) blocksSwitch() bool {
	return status.inProgress() || status.CommitPending || status.RollbackError != nil
}

// WorkloadHealth supplies the durable workload state for running port checks.
func (s *Service) WorkloadHealth(ctx context.Context, id string) boxprovider.WorkloadHealth {
	status, err := readRecord[workloadStatus](ctx, s.store.db, workloadStatusKind, id)
	if err != nil {
		return boxprovider.WorkloadHealth{}
	}
	return boxprovider.WorkloadHealth{
		Generation: status.Generation, Switching: status.inProgress() || status.CommitPending, Idle: status.ActiveIdle,
	}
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
	writeJSON(w, http.StatusOK, status.response())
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
	b, status, release, err := s.admitWorkloadSwitch(r, revision, *expected, requestID)
	if err != nil {
		fail(w, err)
		return
	}
	if release == nil {
		writeJSON(w, http.StatusOK, status.response())
		return
	}
	defer release()

	// Once intent is durable, a disconnected caller can read its outcome by
	// requestId. Service shutdown leaves the intent for startup reconciliation.
	status, err = s.runWorkloadSwitch(s.ctx, b, status)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, status.response())
}

func (s *Service) admitWorkloadSwitch(r *http.Request, revision, expected, requestID string) (boxRecord, workloadStatus, func(), error) {
	client, id := clientID(r), r.PathValue("id")
	unlock := s.workloads.lock(id)
	defer unlock()
	b, err := s.box(client, id)
	if err != nil {
		return b, workloadStatus{}, nil, err
	}
	old, err := readRecord[workloadStatus](r.Context(), s.store.db, workloadRequestKind, workloadRequestKey(id, requestID))
	if err == nil {
		if old.DesiredRevision != revision {
			err = apiError("CONFLICT", "requestId already belongs to a different revision")
		}
		return b, old, nil, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return b, workloadStatus{}, nil, err
	}
	b, release, err := s.beginIOWithPolicy(client, id, true)
	if err != nil {
		return b, workloadStatus{}, nil, err
	}
	var status workloadStatus
	err = s.store.Write(r.Context(), func(tx *storeTx) error {
		var err error
		status, err = loadWorkload(tx.ctx, tx.tx, b)
		if err != nil {
			return err
		}
		if status.blocksSwitch() {
			return apiError("CONFLICT", "A workload operation is in progress or requires recovery")
		}
		if b.Box.Phase != "running" {
			return apiError("CONFLICT", "Workload switching requires a running Box")
		}
		if !profileCapabilities(b.Profile).WorkloadHotSwitch || !guestapi.ValidReleaseDigest(b.Box.HarnessRevision) {
			return apiError("UNSUPPORTED_CAPABILITY", "Box does not support pinned mounted workload hot switch")
		}
		if err := validateSelectorIsolation(s.config, b.Profile); err != nil {
			return apiError("UNSUPPORTED_CAPABILITY", "Writable debug path conflicts with workload selector")
		}
		if status.ActiveRevision != expected {
			return apiError("CONFLICT", "expectedRevision does not match activeRevision")
		}
		status = workloadStatus{
			ActiveRevision: expected, PreviousRevision: expected, DesiredRevision: revision,
			State: "switching", RequestID: requestID, Generation: status.Generation + 1,
			ActiveGeneration: status.selection().Generation, ActiveIdle: status.ActiveIdle,
		}
		return putWorkload(tx, b, status)
	})
	if err != nil {
		release()
		return b, status, nil, err
	}
	return b, status, release, nil
}

var errGuestWorkloadNotFound = errors.New("Guest workload operation not found")

func (s *Service) guestWorkload(ctx context.Context, b boxRecord, method, path string, request any, operation guestapi.WorkloadSwitch) (guestapi.WorkloadResult, error) {
	var result guestapi.WorkloadResult
	var body io.Reader
	if request != nil {
		data, err := json.Marshal(request)
		if err != nil {
			return result, err
		}
		body = bytes.NewReader(data)
	}
	res, err := s.guestRequest(ctx, b, method, path, body)
	if err != nil {
		return result, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return result, errGuestWorkloadNotFound
	}
	if res.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
		return result, fmt.Errorf("Guest workload HTTP %d: %s", res.StatusCode, bytes.TrimSpace(detail))
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 32<<10)).Decode(&result); err != nil {
		return result, err
	}
	if result.WorkloadSwitch != operation {
		return result, errors.New("Guest workload result does not match the operation")
	}
	return result, nil
}

func (s *Service) lookupGuestWorkload(ctx context.Context, b boxRecord, op guestapi.WorkloadSwitch, timeout time.Duration) (guestapi.WorkloadResult, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	q := url.Values{"requestId": {op.RequestID}, "generation": {strconv.FormatInt(op.Generation, 10)}}
	return s.guestWorkload(ctx, b, http.MethodGet, guestapi.WorkloadSwitchPath+"?"+q.Encode(), nil, op)
}

func (s *Service) saveWorkload(ctx context.Context, b boxRecord, status workloadStatus) error {
	err := s.store.Write(ctx, func(tx *storeTx) error { return putWorkload(tx, b, status) })
	if err != nil && ctx.Err() == nil {
		slog.Error("cannot persist workload progress", "box", b.Box.ID, "request", status.RequestID, "error", err)
		s.cancel()
	}
	return err
}

func (s *Service) runWorkloadSwitch(ctx context.Context, b boxRecord, status workloadStatus) (workloadStatus, error) {
	if err := s.publishWorkloadSelector(b, status.selection()); err != nil {
		status.State = "failed"
		status.Error = &APIError{Code: "SELECTOR_WRITE_FAILED", Message: err.Error()}
		return status, s.saveWorkload(ctx, b, status)
	}
	op := status.guestOperation()
	// Only the bodyless request may bind a newly restarted Guest. Never
	// retry the mutation automatically when its outcome is unknown.
	result, err := s.lookupGuestWorkload(ctx, b, op, 12*time.Second)
	if errors.Is(err, errGuestWorkloadNotFound) {
		attempt, cancel := context.WithTimeout(ctx, 34*time.Second)
		result, err = s.guestWorkload(attempt, b, http.MethodPut, guestapi.WorkloadSwitchPath, op, op)
		cancel()
		if errors.Is(err, errGuestWorkloadNotFound) {
			status.State = "failed"
			status.Error = &APIError{Code: "UNSUPPORTED_CAPABILITY", Message: "Guest does not support workload switching"}
			return status, s.saveWorkload(ctx, b, status)
		}
		if err != nil {
			result, err = s.lookupGuestWorkload(ctx, b, op, 3*time.Second)
		}
	}
	if err == nil && result.State == "failed" && result.Settled && result.Error != "" {
		status = guestWorkloadFailure(status, result)
		return status, s.saveWorkload(ctx, b, status)
	}
	if err == nil && result.State == "ready" && result.Error == "" && result.RollbackError == "" {
		// This SQLite write is the commit decision. Startup republishes its
		// selector if the process exits before the file or public status writes.
		status.CommitPending = true
	} else {
		detail := "Guest did not report a terminal workload result"
		if err != nil {
			detail = err.Error()
		}
		status.State = "rolling_back"
		status.Error = &APIError{Code: "GUEST_OUTCOME_UNKNOWN", Message: detail}
	}
	if err := s.saveWorkload(ctx, b, status); err != nil {
		return status, err
	}
	return s.settleWorkload(ctx, b, status)
}

func guestWorkloadFailure(status workloadStatus, result guestapi.WorkloadResult) workloadStatus {
	status.State, status.Restored = "failed", result.Restored
	if result.Error != "" && (status.Error == nil || status.Error.Code != "INTERRUPTED" || !result.Interrupted) {
		status.Error = &APIError{Code: "WORKLOAD_SWITCH_FAILED", Message: result.Error}
	}
	if result.RollbackError != "" {
		status.RollbackError = &APIError{Code: "WORKLOAD_RECOVERY_FAILED", Message: result.RollbackError}
	}
	return status
}

func confirmsWorkloadDecision(result guestapi.WorkloadResult, commit bool) bool {
	if !result.Settled {
		return false
	}
	if commit && result.State == "ready" {
		return result.Error == "" && result.RollbackError == ""
	}
	return result.State == "failed" && result.Error != "" && result.Committed == commit &&
		(!commit || result.RollbackError != "")
}

func (s *Service) settleWorkload(ctx context.Context, b boxRecord, status workloadStatus) (workloadStatus, error) {
	op := status.guestOperation()
	status.RollbackError = nil
	commit := status.CommitPending
	if commit {
		status.State = "switching"
		if err := s.publishWorkloadSelector(b, status.selection()); err != nil {
			status.RetryReconcile = true
			status.Error = &APIError{Code: "SELECTOR_WRITE_FAILED", Message: err.Error()}
			return status, s.saveWorkload(ctx, b, status)
		}
	} else {
		status.State = "rolling_back"
	}
	// GET is harmless and binds a restarted Guest to the current execution.
	result, err := s.lookupGuestWorkload(ctx, b, op, 12*time.Second)
	if err == nil || errors.Is(err, errGuestWorkloadNotFound) {
		request := guestapi.WorkloadReconcile{WorkloadSwitch: op, Commit: commit}
		reconcile, cancel := context.WithTimeout(ctx, 34*time.Second)
		result, err = s.guestWorkload(reconcile, b, http.MethodPost, guestapi.WorkloadSwitchPath+"/reconcile", request, op)
		cancel()
		if err != nil && ctx.Err() == nil {
			// The reconciliation response may have been lost. Accept only a
			// journal result that confirms the same durable decision.
			got, checkErr := s.lookupGuestWorkload(ctx, b, op, 3*time.Second)
			if checkErr == nil && confirmsWorkloadDecision(got, commit) {
				result, err = got, nil
			}
		}
	}
	if ctx.Err() != nil {
		return status, ctx.Err()
	}
	if err != nil || !confirmsWorkloadDecision(result, commit) {
		message := "Guest did not confirm the selected workload after reconciliation"
		if err != nil {
			message = err.Error()
		}
		status.RetryReconcile = true
		if status.Error == nil || commit || status.Error.Code == "GUEST_OUTCOME_UNKNOWN" {
			status.Error = &APIError{Code: "GUEST_OUTCOME_UNKNOWN", Message: message}
		}
		return status, s.saveWorkload(ctx, b, status)
	}
	if commit {
		status.ActiveRevision, status.ActiveGeneration, status.ActiveIdle = status.DesiredRevision, status.Generation, result.Idle
		status.Error = nil
	}
	status.CommitPending, status.RetryReconcile = false, false
	if result.PreviousRollbackError != "" {
		status.PreviousRollbackError = &APIError{Code: "WORKLOAD_RECOVERY_FAILED", Message: result.PreviousRollbackError}
	}
	if result.State == "failed" {
		status = guestWorkloadFailure(status, result)
	} else {
		status.State, status.Error = "ready", nil
	}
	return status, s.saveWorkload(ctx, b, status)
}

func (s *Service) publishWorkloadSelector(b boxRecord, selection guestapi.WorkloadSelection) error {
	if !validName.MatchString(b.Box.ID) || !guestapi.ValidReleaseDigest(selection.Revision) || selection.Generation < 0 {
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
		_, err = f.WriteString(selection.String())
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
	if err = s.publishWorkloadSelector(b, status.selection()); err != nil {
		return fmt.Errorf("recover workload selector for %s: %w", b.Box.ID, err)
	}
	return nil
}

func (s *Service) recoverWorkloadOperation(ctx context.Context, b boxRecord) error {
	status, err := loadWorkload(ctx, s.store.db, b)
	if err != nil || !status.inProgress() && !status.CommitPending {
		return err
	}
	if !status.CommitPending && status.Error == nil {
		status.Error = &APIError{Code: "INTERRUPTED", Message: "Cellbox restarted before the workload commit"}
	}
	if status.Generation == 0 {
		// Old intent records never called a Guest.
		status.State = "failed"
		return s.saveWorkload(ctx, b, status)
	}
	_, err = s.settleWorkload(ctx, b, status)
	return err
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
		if err := s.recoverWorkloadOperation(ctx, b); err != nil {
			return fmt.Errorf("reconcile workload for %s: %w", b.Box.ID, err)
		}
	}
	return nil
}

func (s *Service) startWorkloadReconciliation() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				s.retryWorkloadReconciliation(s.ctx)
			}
		}
	}()
}

func (s *Service) retryWorkloadReconciliation(ctx context.Context) {
	boxes, err := listRecords[boxRecord](ctx, s.store.db, "boxes", `AND id IN (
		SELECT box_id FROM runtime_records WHERE kind = ? AND json_extract(record, '$.retryReconcile') = 1
	)`, workloadStatusKind)
	if err != nil {
		if ctx.Err() == nil {
			slog.Error("cannot list pending workload reconciliations", "error", err)
		}
		return
	}
	for _, record := range boxes {
		if ctx.Err() != nil {
			return
		}
		if record.Box.Phase == "deleted" {
			continue
		}
		b, release, err := s.beginIOWithPolicy(record.ClientID, record.Box.ID, true)
		if err != nil {
			continue
		}
		status, err := loadWorkload(ctx, s.store.db, b)
		if err == nil && status.RetryReconcile {
			_, err = s.settleWorkload(ctx, b, status)
		}
		release()
		if err != nil && ctx.Err() == nil {
			slog.Error("cannot reconcile pending workload", "box", b.Box.ID, "error", err)
		}
	}
}
