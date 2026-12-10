package guest

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jingyugao/cell-box/api/agentconfig"
	"github.com/jingyugao/cell-box/internal/agents"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

const workloadRunDir = "/run/cellbox/workload-switch"
const workloadReadyTimeout = 8 * time.Second

type workloadJournal struct {
	guestapi.WorkloadResult
	Settings []agents.SettingsChange
	PID      int
}

func readWorkloadJournal() (workloadJournal, error) {
	var j workloadJournal
	raw, err := os.ReadFile(filepath.Join(workloadRunDir, "operation"))
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return j, err
	}
	if err := json.Unmarshal(raw, &j); err != nil {
		return j, err
	}
	if !j.WorkloadSwitch.Valid() {
		return j, errors.New("invalid Guest workload journal")
	}
	return j, nil
}

func saveWorkloadJournal(j workloadJournal) error {
	if err := os.MkdirAll(workloadRunDir, 0711); err != nil {
		return err
	}
	if err := syncWorkloadDir(filepath.Dir(workloadRunDir)); err != nil {
		return err
	}
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(workloadRunDir, ".operation-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(workloadRunDir, "operation")); err != nil {
		return err
	}
	return syncWorkloadDir(workloadRunDir)
}

func syncWorkloadDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (s *Server) getWorkloadSwitch(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.WorkloadHotSwitch {
		http.NotFound(w, r)
		return
	}
	// The atomically published journal can be read even during a ready wait.
	j, err := readWorkloadJournal()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	generation, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil || generation != j.Generation || r.URL.Query().Get("requestId") != j.RequestID {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, j.WorkloadResult)
}

func (s *Server) switchWorkload(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.WorkloadHotSwitch {
		http.NotFound(w, r)
		return
	}
	var req guestapi.WorkloadSwitch
	if !decodeJSONLimit(w, r, &req, 1024) {
		return
	}
	if !req.Valid() {
		http.Error(w, "invalid workload switch", 400)
		return
	}
	s.workloadMu.Lock()
	defer s.workloadMu.Unlock()
	j, err := readWorkloadJournal()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if j.WorkloadSwitch == req {
		writeJSON(w, http.StatusOK, j.WorkloadResult)
		return
	}
	if j.Generation >= req.Generation || j.RollbackError != "" || j.Generation != 0 && !j.Settled {
		http.Error(w, "previous workload operation requires reconciliation", 409)
		return
	}
	j = workloadJournal{WorkloadResult: guestapi.WorkloadResult{WorkloadSwitch: req, State: "switching"}}
	if err := saveWorkloadJournal(j); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	// The serialized operation runs to a durable outcome even if the request
	// is canceled. Its result remains available from the journal.
	if err := s.runWorkloadSwitch(&j); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, http.StatusOK, j.WorkloadResult)
}

func (s *Server) runWorkloadSwitch(j *workloadJournal) error {
	_, selection, _, err := s.resolveWorkloadSelection(workloadSelectorDir)
	if err != nil || selection.Revision != j.ActiveRevision || selection.Generation >= j.Generation ||
		!s.runningRevision(j.ActiveRevision) {
		return s.failWorkload(j, errors.Join(errors.New("active workload is unavailable"), err), errors.New("could not verify the active workload"), false)
	}
	cfg, v2, err := s.prepareWorkloadRevision(j.Revision)
	if err == nil && !v2 {
		err = errors.New("candidate must use a v1alpha2 manifest")
	}
	if err != nil {
		return s.failWorkload(j, fmt.Errorf("preflight candidate: %w", err), nil, false)
	}
	s.setWorkloadChanging(true)
	defer func() { s.setWorkloadChanging(j.State == "ready" && !j.Settled) }()
	if err := s.stopHotWorkload(); err != nil {
		return s.failWorkload(j, fmt.Errorf("stop active workload: %w", err), errors.New("cannot safely restart the old workload after a stop failure"), false)
	}
	j.Settings, err = planWorkloadSettings(cfg, j.Revision)
	if err == nil {
		err = saveWorkloadJournal(*j)
	}
	if err == nil {
		err = agents.ApplySettings("/", j.Settings, false)
	}
	if err != nil {
		return s.rollbackWorkload(j, fmt.Errorf("prepare managed candidate configuration: %w", err), selection)
	}
	if err := s.startHotWorkload(cfg, j.Revision, true); err != nil {
		return s.rollbackWorkload(j, fmt.Errorf("start candidate: %w", err), selection)
	}
	j.State, j.PID, j.Idle = "ready", s.hotWorkloadPID(), len(cfg.Command) == 0
	if err := saveWorkloadJournal(*j); err != nil {
		return s.rollbackWorkload(j, fmt.Errorf("record candidate readiness: %w", err), selection)
	}
	return nil
}

func planWorkloadSettings(cfg guestapi.Config, revision string) ([]agents.SettingsChange, error) {
	root := cfg.Env[guestapi.WorkloadReleasesEnv]
	release := filepath.Join(root, "versions", revision)
	data, err := readWorkloadManifest(root, release)
	if err != nil {
		return nil, err
	}
	m, err := agentconfig.Parse(data)
	if err != nil {
		return nil, err
	}
	return agents.PlanSettings(m, release, "/")
}

func (s *Server) failWorkload(j *workloadJournal, cause, rollbackErr error, restored bool) error {
	j.State, j.Error, j.PID = "failed", cause.Error(), s.hotWorkloadPID()
	j.Restored, j.Settled = restored, true
	if rollbackErr != nil {
		j.RollbackError = rollbackErr.Error()
		s.mu.Lock()
		s.workloadFailed = true
		s.mu.Unlock()
	} else {
		j.Settings = nil
	}
	return saveWorkloadJournal(*j)
}

func (s *Server) rollbackWorkload(j *workloadJournal, cause error, selection guestapi.WorkloadSelection) error {
	var restored bool
	rollbackErr := s.stopHotWorkload()
	if rollbackErr == nil {
		rollbackErr = agents.ApplySettings("/", j.Settings, true)
	}
	if rollbackErr == nil {
		cfg, _, err := s.prepareWorkloadRevision(j.ActiveRevision)
		if err == nil {
			err = s.startHotWorkload(cfg, j.ActiveRevision, s.selectionRequiresReady(selection, *j))
		}
		if err != nil {
			rollbackErr = errors.Join(err, s.stopHotWorkload())
		} else {
			restored = true
		}
	}
	return s.failWorkload(j, cause, rollbackErr, restored)
}

func (s *Server) reconcileWorkload(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.WorkloadHotSwitch {
		http.NotFound(w, r)
		return
	}
	var req guestapi.WorkloadReconcile
	if !decodeJSONLimit(w, r, &req, 1024) {
		return
	}
	if !req.Valid() {
		http.Error(w, "invalid workload reconciliation", 400)
		return
	}
	s.workloadMu.Lock()
	defer s.workloadMu.Unlock()
	j, err := readWorkloadJournal()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	if j.Generation > req.Generation || j.Generation == req.Generation && j.WorkloadSwitch != req.WorkloadSwitch {
		http.Error(w, "stale workload operation", 409)
		return
	}
	want := req.ActiveRevision
	if req.Commit {
		want = req.Revision
	}
	cfg, selection, v2, err := s.resolveWorkloadSelection(workloadSelectorDir)
	if err != nil || selection.Revision != want ||
		req.Commit && selection.Generation != 0 && selection.Generation != req.Generation ||
		!req.Commit && selection.Generation >= req.Generation {
		http.Error(w, "reconciliation does not match the published selector", 409)
		return
	}
	if j.Generation != req.Generation {
		// Also fences a delayed PUT that never reached this Guest.
		j = workloadJournal{WorkloadResult: guestapi.WorkloadResult{WorkloadSwitch: req.WorkloadSwitch}}
	}
	if !req.Commit && j.RollbackError != "" {
		writeJSON(w, http.StatusOK, j.WorkloadResult)
		return
	}
	s.mu.Lock()
	if s.restoring {
		s.mu.Unlock()
		http.Error(w, "restore in progress", 409)
		return
	}
	s.workloadChanging = true
	s.mu.Unlock()
	defer s.setWorkloadChanging(false)
	if req.Commit {
		err = s.commitWorkload(&j, cfg, v2)
	} else {
		cause := interruptedWorkload(&j, "workload attempt interrupted before commit")
		switch {
		case j.State == "failed" && j.Settled && s.runningRevision(want):
			// Preserve the original failure and rollback result.
		case (j.State == "" || j.Settled) && s.runningRevision(want):
			err = s.failWorkload(&j, cause, nil, false)
		case j.State == "":
			// A fresh Guest has no before-image. Use normal activation for
			// the published selection before fencing the interrupted PUT.
			recoverErr := s.restartHotWorkload(cfg, want, v2, s.selectionRequiresReady(selection, j))
			err = s.failWorkload(&j, cause, recoverErr, recoverErr == nil)
		default:
			err = s.rollbackWorkload(&j, cause, selection)
		}
	}
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, http.StatusOK, j.WorkloadResult)
}

func interruptedWorkload(j *workloadJournal, message string) error {
	if j.Error != "" {
		return errors.New(j.Error)
	}
	j.Interrupted = true
	return errors.New(message)
}

func (s *Server) commitWorkload(j *workloadJournal, cfg guestapi.Config, v2 bool) error {
	// The selector is published only after the control plane has recorded a
	// ready result. A restarted Guest may need to start that committed revision.
	if !j.Committed && j.RollbackError != "" {
		j.PreviousRollbackError = j.RollbackError
	}
	j.Committed, j.Interrupted, j.RollbackError = true, false, ""
	j.Idle = len(cfg.Command) == 0
	if j.State != "ready" || !s.runningRevision(j.Revision) {
		if err := s.restartHotWorkload(cfg, j.Revision, v2, true); err != nil {
			return s.failWorkload(j, fmt.Errorf("recover committed candidate: %w", err),
				errors.New("committed workload is unavailable"), false)
		}
	}
	j.State, j.Settled, j.Error, j.Restored = "ready", true, "", false
	j.Settings, j.PID = nil, s.hotWorkloadPID()
	return saveWorkloadJournal(*j)
}

func (s *Server) activateHotWorkload() error {
	s.mu.Lock()
	if s.restoring {
		s.mu.Unlock()
		return errors.New("restore in progress")
	}
	if s.active {
		s.mu.Unlock()
		if !s.runningRevision("") {
			return errors.New("workload has exited")
		}
		return nil
	}
	s.workloadChanging = true
	s.mu.Unlock()
	defer s.setWorkloadChanging(false)
	cfg, selection, v2, err := s.resolveWorkloadSelection(workloadSelectorDir)
	if err == nil {
		err = s.recoverHotWorkload(cfg, selection, v2)
	}
	if err != nil {
		s.mu.Lock()
		s.workloadFailed = true
		s.mu.Unlock()
	}
	return err
}

func (s *Server) recoverHotWorkload(cfg guestapi.Config, selection guestapi.WorkloadSelection, v2 bool) error {
	j, err := readWorkloadJournal()
	if err != nil {
		return err
	}
	revision := selection.Revision
	if j.Generation != 0 && revision == j.Revision &&
		(selection.Generation == j.Generation || selection.Generation == 0 && revision != j.ActiveRevision) {
		err := s.commitWorkload(&j, cfg, v2)
		if j.RollbackError != "" {
			err = errors.Join(err, errors.New(j.RollbackError))
		}
		return err
	}
	if j.RollbackError != "" {
		return errors.New(j.RollbackError)
	}
	if j.Generation != 0 && !j.Settled {
		if revision != j.ActiveRevision || selection.Generation >= j.Generation {
			return errors.New("published workload does not match pending Guest operation")
		}
		err := s.rollbackWorkload(&j, interruptedWorkload(&j, "Guest restarted before workload commit"), selection)
		if j.RollbackError != "" {
			err = errors.Join(err, errors.New(j.RollbackError))
		}
		return err
	}
	if err := s.prepareAndStartHotWorkload(cfg, revision, v2, s.selectionRequiresReady(selection, j)); err != nil {
		return errors.Join(err, s.stopHotWorkload())
	}
	return nil
}

func (s *Server) selectionRequiresReady(selection guestapi.WorkloadSelection, j workloadJournal) bool {
	// The initial pin uses the existing activation contract. Older selectors
	// without a generation may still refer to a previously committed workload.
	return selection.Generation > 0 || selection.Revision != s.cfg.HarnessRevision ||
		j.Settled && j.State == "ready" && j.Revision == selection.Revision
}

func (s *Server) restoreWorkloadHandoff(pid int) {
	j, err := readWorkloadJournal()
	if err != nil || j.RollbackError != "" {
		s.workloadFailed = true
		return
	}
	if j.Generation == 0 {
		return
	}
	// The same supervisor still owns the process. The journal takes precedence
	// if the previous Worker died before saving the handoff state.
	s.workloadChanging = !j.Settled
	switch {
	case j.State == "ready" && j.PID == pid:
		s.revision, s.active, s.monitorWorkload, s.workloadFailed = j.Revision, true, pid != 0, false
	case j.State == "failed" && j.Restored && j.PID == pid:
		s.revision, s.active, s.monitorWorkload, s.workloadFailed = j.ActiveRevision, true, pid != 0, false
	case !j.Settled:
		s.workloadFailed = true
	}
}

func (s *Server) restartHotWorkload(cfg guestapi.Config, revision string, v2, ready bool) error {
	if err := s.stopHotWorkload(); err != nil {
		return err
	}
	if err := s.prepareAndStartHotWorkload(cfg, revision, v2, ready); err != nil {
		return errors.Join(err, s.stopHotWorkload())
	}
	return nil
}

func (s *Server) prepareAndStartHotWorkload(cfg guestapi.Config, revision string, v2, ready bool) error {
	if ready {
		if !v2 {
			return errors.New("committed workload must use a v1alpha2 manifest")
		}
		changes, err := planWorkloadSettings(cfg, revision)
		if err != nil {
			return err
		}
		if err := agents.ApplySettings("/", changes, false); err != nil {
			return err
		}
		return s.startHotWorkload(cfg, revision, true)
	}
	// Initial activation retains image-owned setup and the old launch contract.
	if v2 && len(cfg.Command) == 0 {
		if err := setupSelectedRelease(s.self, cfg, filepath.Join(cfg.Env[guestapi.WorkloadReleasesEnv], "versions", revision)); err != nil {
			return err
		}
		s.setHotProcess(nil, revision)
		return nil
	}
	p, err := s.launch(cfg)
	if err == nil {
		s.setHotProcess(p, revision)
	}
	return err
}

func (s *Server) startHotWorkload(cfg guestapi.Config, revision string, ready bool) error {
	if len(cfg.Command) == 0 {
		s.setHotProcess(nil, revision)
		return nil
	}
	cfg.Env = maps.Clone(cfg.Env)
	delete(cfg.Env, guestapi.WorkloadReadyFileEnv)
	var readyFile string
	if ready {
		var err error
		readyFile, err = createWorkloadReadyFile(cfg.Agent)
		if err != nil {
			return err
		}
		defer os.RemoveAll(filepath.Dir(readyFile))
		cfg.Env[guestapi.WorkloadReadyFileEnv] = readyFile
	}
	p, err := s.launchPrepared(cfg)
	if err != nil {
		return err
	}
	s.setHotProcess(p, revision)
	return s.waitWorkloadReady(readyFile)
}

func (s *Server) waitWorkloadReady(path string) error {
	deadline := time.NewTimer(workloadReadyTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-deadline.C:
			return errors.New("workload ready timed out")
		case <-tick.C:
		}
		if !s.runningRevision("") {
			return errors.New("workload exited before readiness")
		}
		if path == "" {
			return nil // legacy Supervisor has no ready-file contract
		}
		info, err := os.Lstat(path)
		if err == nil && info.Mode().IsRegular() {
			return nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
}

func createWorkloadReadyFile(id guestapi.Identity) (string, error) {
	if err := os.MkdirAll(workloadRunDir, 0711); err != nil {
		return "", err
	}
	stale, err := filepath.Glob(filepath.Join(workloadRunDir, "ready-*"))
	if err != nil {
		return "", err
	}
	for _, path := range stale {
		if err := os.RemoveAll(path); err != nil {
			return "", err
		}
	}
	dir := filepath.Join(workloadRunDir, "ready-"+rand.Text())
	if err := os.Mkdir(dir, 0700); err != nil {
		return "", err
	}
	if err := os.Chown(dir, int(id.UID), int(id.GID)); err != nil {
		os.Remove(dir)
		return "", err
	}
	return filepath.Join(dir, "ready"), nil
}

func validWorkloadReadyFile(path string) bool {
	dir := filepath.Dir(path)
	return filepath.Base(path) == "ready" && filepath.Dir(dir) == workloadRunDir &&
		strings.HasPrefix(filepath.Base(dir), "ready-") && path == filepath.Clean(path)
}

func (s *Server) setWorkloadChanging(changing bool) {
	s.mu.Lock()
	s.workloadChanging = changing
	s.mu.Unlock()
}

func (s *Server) runningRevision(revision string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || s.workloadFailed || revision != "" && s.revision != revision {
		return false
	}
	if !s.monitorWorkload {
		return true
	}
	running, err := s.workloadAlive()
	return err == nil && running
}

func (s *Server) hotWorkloadPID() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proc != nil {
		return s.proc.Pid
	}
	return 0
}

func (s *Server) setHotProcess(p *os.Process, revision string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.proc, s.revision, s.active = p, revision, true
	s.monitorWorkload, s.workloadFailed = p != nil, false
}

func (s *Server) stopHotWorkload() error {
	if s.stopManagedWorkload != nil {
		if err := s.stopManagedWorkload(); err != nil {
			return err
		}
	} else {
		s.mu.Lock()
		p := s.proc
		s.mu.Unlock()
		if p != nil {
			if err := stopWorkload(p); err != nil {
				return err
			}
		}
	}
	s.mu.Lock()
	s.proc, s.revision, s.monitorWorkload = nil, "", false
	s.mu.Unlock()
	return nil
}
