package guest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/jingyugao/cell-box/api/agentconfig"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/agents"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

func mountedWorkload(cfg guestapi.Config) bool {
	return len(cfg.Command) == 2 && cfg.Command[0] == guestapi.Binary && cfg.Command[1] == "mounted-workload"
}

// The control plane owns both the per-Box selection and the immutable executables.
// A release-native profile can boot directly from the published default.
func (s *Server) selectedWorkload() (guestapi.Config, string, bool, error) {
	return s.selectedWorkloadAt(workloadSelectorDir)
}

const workloadSelectorDir = api.WorkloadSelectorMountPath + "/boxes"

func (s *Server) selectedWorkloadAt(selectorDir string) (guestapi.Config, string, bool, error) {
	cfg, selection, v2, err := s.resolveWorkloadSelection(selectorDir)
	return cfg, selection.Revision, v2, err
}

func (s *Server) resolveWorkloadSelection(selectorDir string) (guestapi.Config, guestapi.WorkloadSelection, bool, error) {
	cfg := s.cfg
	s.identityMu.Lock()
	id := s.boxID
	s.identityMu.Unlock()
	root := cfg.Env[guestapi.WorkloadReleasesEnv]
	var selection guestapi.WorkloadSelection
	if root == "" || id == "" {
		return cfg, selection, false, nil
	}
	if !boxIDPattern.MatchString(id) {
		return cfg, selection, false, errors.New("invalid workload Box ID")
	}
	selection.Revision = cfg.HarnessRevision
	if cfg.WorkloadHotSwitch {
		b, err := os.ReadFile(filepath.Join(selectorDir, id))
		if err != nil {
			return cfg, selection, false, fmt.Errorf("Cellbox workload selector unavailable: %w", err)
		}
		selection, err = guestapi.ParseWorkloadSelection(string(b))
		if err != nil {
			return cfg, selection, false, err
		}
	} else if selection.Revision == "" {
		b, err := os.ReadFile(filepath.Join(root, "boxes", id))
		if errors.Is(err, os.ErrNotExist) && cfg.Env[guestapi.ReleaseToolsEnv] != "" {
			b, err = os.ReadFile(filepath.Join(root, "current"))
		}
		if errors.Is(err, os.ErrNotExist) {
			if mountedWorkload(cfg) {
				return cfg, selection, false, errors.New("no mounted workload has been published")
			}
			return cfg, selection, false, nil
		}
		if err != nil {
			return cfg, selection, false, err
		}
		selection.Revision = strings.TrimSpace(string(b))
	}
	cfg, _, v2, err := s.workloadRevision(selection.Revision)
	return cfg, selection, v2, err
}

// workloadRevision resolves a specific immutable release without consulting or
// changing the control-plane selector. Callers must validate a candidate before
// stopping the currently running workload.
func (s *Server) workloadRevision(revision string) (guestapi.Config, string, bool, error) {
	cfg := s.cfg
	s.identityMu.Lock()
	id := s.boxID
	s.identityMu.Unlock()
	root := cfg.Env[guestapi.WorkloadReleasesEnv]
	if root == "" || !boxIDPattern.MatchString(id) || !guestapi.ValidReleaseDigest(revision) {
		return cfg, "", false, errors.New("invalid workload revision or Box identity")
	}
	release := filepath.Join(root, "versions", revision)
	data, err := readWorkloadManifest(root, release)
	if err != nil {
		return cfg, "", false, err
	}
	if data != nil {
		manifest, err := agentconfig.Parse(data)
		if err != nil {
			return cfg, "", false, err
		}
		if manifest.APIVersion == agentconfig.Version2 {
			cfg.Command = slices.Clone(manifest.Spec.Cmd)
			if len(cfg.Command) > 0 {
				cfg.Command[0] = filepath.Join(release, cfg.Command[0])
			}
			if cfg.Env[guestapi.PlatformReleasesEnv] != "" {
				cfg.Env = maps.Clone(cfg.Env)
				cfg.Env[guestapi.BoxIDEnv] = id
			}
			return cfg, revision, true, nil
		}
	}
	entry := filepath.Join(release, "launch")
	st, err := os.Stat(entry)
	if err != nil {
		return cfg, "", false, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0111 == 0 {
		return cfg, "", false, errors.New("workload entry is not executable")
	}
	if cfg.Env[guestapi.PlatformReleasesEnv] != "" {
		cfg.Env = maps.Clone(cfg.Env)
		cfg.Env[guestapi.BoxIDEnv] = id
	}
	cfg.Command = []string{entry}
	return cfg, revision, false, nil
}

// prepareWorkloadRevision performs the v1alpha2 preflight without changing the
// selector, process or materialized configuration.
func (s *Server) prepareWorkloadRevision(revision string) (guestapi.Config, bool, error) {
	cfg, _, v2, err := s.workloadRevision(revision)
	if err != nil {
		return cfg, false, err
	}
	if v2 {
		root := cfg.Env[guestapi.WorkloadReleasesEnv]
		release := filepath.Join(root, "versions", revision)
		data, err := readWorkloadManifest(root, release)
		if err != nil {
			return cfg, false, err
		}
		manifest, err := agentconfig.Parse(data)
		if err == nil {
			err = agents.ValidateRelease(manifest, release)
		}
		if err != nil {
			return cfg, false, err
		}
	}
	return cfg, v2, nil
}

func (s *Server) updateWorkload(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Revision string `json:"revision"`
	}
	if !decodeJSONLimit(w, r, &req, 256) {
		return
	}
	if !guestapi.ValidReleaseDigest(req.Revision) {
		http.Error(w, "invalid workload revision", 400)
		return
	}
	s.workloadMu.Lock()
	defer s.workloadMu.Unlock()
	if s.cfg.WorkloadHotSwitch {
		s.refreshHotWorkload(w, req.Revision)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg, revision, v2, err := s.selectedWorkload()
	if err != nil || revision != req.Revision {
		http.Error(w, "requested workload is not available", 422)
		return
	}
	if !s.active {
		http.Error(w, "workload has not been activated", 409)
		return
	}
	// Validate the whole v1alpha2 release before touching the running command.
	// Starting it also validates, but that is too late once the old process has
	// been stopped. Keep the second validation at materialization time.
	cfg, v2, err = s.prepareWorkloadRevision(revision)
	if err != nil {
		http.Error(w, "requested workload failed validation", 422)
		return
	}
	if v2 && len(cfg.Command) == 0 && !s.workloadFailed && !s.monitorWorkload && s.proc == nil && s.revision == revision {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if s.stopManagedWorkload != nil && (s.monitorWorkload || s.proc != nil) {
		running, err := s.workloadRunning()
		if err != nil {
			http.Error(w, "could not inspect workload", 500)
			return
		}
		if running && s.revision == revision {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err := s.stopManagedWorkload(); err != nil {
			http.Error(w, "could not stop workload", 500)
			return
		}
	} else if s.proc != nil {
		running := trackedWorkloadRunning(s.proc)
		if running && s.revision == revision {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if err := stopWorkload(s.proc); err != nil {
			http.Error(w, "could not stop workload", 500)
			return
		}
	}
	s.proc, s.revision, s.monitorWorkload = nil, "", false
	s.workloadFailed = true
	if v2 && len(cfg.Command) == 0 {
		if err := setupSelectedRelease(s.self, cfg, filepath.Join(cfg.Env[guestapi.WorkloadReleasesEnv], "versions", revision)); err != nil {
			http.Error(w, "could not prepare workload", 500)
			return
		}
		s.revision = revision
		s.workloadFailed = false
		w.WriteHeader(http.StatusNoContent)
		return
	}
	p, err := s.launch(cfg)
	if err != nil {
		http.Error(w, "could not start workload", 500)
		return
	}
	s.proc, s.revision, s.monitorWorkload = p, revision, v2
	s.workloadFailed = false
	w.WriteHeader(http.StatusNoContent)
}

// The revision-only request may reuse or restart the published selection.
func (s *Server) refreshHotWorkload(w http.ResponseWriter, want string) {
	cfg, selection, v2, err := s.resolveWorkloadSelection(workloadSelectorDir)
	revision := selection.Revision
	if err != nil || want != revision {
		http.Error(w, "requested workload is not available", 422)
		return
	}
	j, err := readWorkloadJournal()
	if err != nil || j.Generation != 0 && (!j.Settled || j.RollbackError != "") {
		http.Error(w, "workload operation requires reconciliation", 409)
		return
	}
	s.mu.Lock()
	if !s.active {
		s.mu.Unlock()
		http.Error(w, "workload has not been activated", 409)
		return
	}
	s.mu.Unlock()
	if !s.runningRevision(revision) {
		if _, _, err := s.prepareWorkloadRevision(revision); err != nil {
			http.Error(w, "requested workload failed validation", 422)
			return
		}
		s.setWorkloadChanging(true)
		defer s.setWorkloadChanging(false)
		if err := s.restartHotWorkload(cfg, revision, v2, s.selectionRequiresReady(selection, j)); err != nil {
			s.mu.Lock()
			s.workloadFailed = true
			s.mu.Unlock()
			http.Error(w, "could not restart selected workload", 500)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func releaseToolEnabled(c guestapi.Config, id string) bool {
	return c.Env[guestapi.WorkloadReleasesEnv] != "" && slices.Contains(strings.Split(c.Env[guestapi.ReleaseToolsEnv], ","), id)
}

func (s *Server) toolRelease() (root, revision string, err error) {
	if root = s.cfg.Env[guestapi.PlatformReleasesEnv]; root != "" {
		s.identityMu.Lock()
		id := s.boxID
		s.identityMu.Unlock()
		if !boxIDPattern.MatchString(id) {
			return "", "", errors.New("platform tool Box identity is unavailable")
		}
		target, err := os.Readlink(filepath.Join(root, "boxes", id))
		if err != nil {
			return "", "", err
		}
		revision := strings.TrimPrefix(target, "../versions/")
		if !guestapi.ValidReleaseDigest(revision) || target != "../versions/"+revision {
			return "", "", errors.New("invalid platform tool revision")
		}
		return root, revision, nil
	}
	if s.cfg.WorkloadHotSwitch {
		_, revision, _, err = s.selectedWorkload()
		return s.cfg.Env[guestapi.WorkloadReleasesEnv], revision, err
	}
	s.mu.Lock()
	revision = s.revision
	s.mu.Unlock()
	if revision == "" {
		_, revision, _, err = s.selectedWorkload()
	}
	return s.cfg.Env[guestapi.WorkloadReleasesEnv], revision, err
}

func (s *Server) toolExecutable(t guestapi.Tool) (string, error) {
	if releaseToolEnabled(s.cfg, t.ID) {
		root, revision, err := s.toolRelease()
		if err != nil {
			return "", err
		}
		if revision != "" {
			entry := filepath.Join(root, "versions", revision, "protected", filepath.Base(t.Executable))
			err := verifyProtectedReleaseEntry(root, entry)
			if err == nil {
				return entry, nil
			}
			if !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
			if _, e := os.Lstat(filepath.Dir(entry)); !errors.Is(e, os.ErrNotExist) {
				return "", fmt.Errorf("missing protected release tool %s: %w", t.ID, err)
			}
		}
		if mountedWorkload(s.cfg) || s.cfg.Env[guestapi.PlatformReleasesEnv] != "" {
			return "", fmt.Errorf("mounted workload requires a published protected tool: %s", t.ID)
		}
	}
	return t.Executable, checkImmutable(t.Executable, true)
}

// setupWorkload applies configuration only for the selected immutable release.
func setupWorkload(self string, cfg guestapi.Config) error {
	root := cfg.Env[guestapi.WorkloadReleasesEnv]
	legacy := cfg.Env[guestapi.WorkloadSetupEnv] == "true"
	if root != "" && len(cfg.Command) != 0 {
		rel, err := filepath.Rel(filepath.Join(root, "versions"), cfg.Command[0])
		parts := strings.Split(rel, string(filepath.Separator))
		if err == nil && len(parts) >= 2 && guestapi.ValidReleaseDigest(parts[0]) && filepath.IsLocal(rel) {
			release := filepath.Join(root, "versions", parts[0])
			data, err := readWorkloadManifest(root, release)
			if err != nil {
				return fmt.Errorf("read agent.yaml: %w", err)
			}
			if data != nil {
				m, err := agentconfig.Parse(data)
				if err != nil {
					return fmt.Errorf("parse agent.yaml: %w", err)
				}
				if m.APIVersion == agentconfig.Version2 {
					want := slices.Clone(m.Spec.Cmd)
					if len(want) > 0 {
						want[0] = filepath.Join(release, want[0])
					}
					if !slices.Equal(cfg.Command, want) {
						return errors.New("workload command does not match selected manifest")
					}
				} else if len(cfg.Command) != 1 || cfg.Command[0] != filepath.Join(release, "launch") {
					return errors.New("invalid legacy workload command")
				}
			} else if len(cfg.Command) != 1 || cfg.Command[0] != filepath.Join(release, "launch") {
				return errors.New("invalid legacy workload command")
			}
			return configureRelease(self, cfg, release, data)
		}
	}
	if legacy {
		return errors.New("workload setup requires a selected mounted release")
	}
	return nil
}

func setupSelectedRelease(self string, cfg guestapi.Config, release string) error {
	data, err := readWorkloadManifest(cfg.Env[guestapi.WorkloadReleasesEnv], release)
	if err != nil {
		return err
	}
	if data == nil {
		return errors.New("missing agent manifest")
	}
	m, err := agentconfig.Parse(data)
	if err != nil {
		return err
	}
	if m.APIVersion != agentconfig.Version2 || len(m.Spec.Cmd) != 0 {
		return errors.New("selected manifest is not idle")
	}
	return configureRelease(self, cfg, release, data)
}

func configureRelease(self string, cfg guestapi.Config, release string, data []byte) error {
	var setup func() error
	if cfg.Env[guestapi.WorkloadSetupEnv] == "true" {
		setup = func() error { return runProtectedSetup(self, cfg.Env[guestapi.WorkloadReleasesEnv], release) }
	}
	return configureSelectedWorkload(data, release, "/", setup)
}

// readWorkloadManifest returns verified bytes, or nil when the release has no manifest.
func readWorkloadManifest(root, release string) ([]byte, error) {
	entry := filepath.Join(release, "agent.yaml")
	dir, err := unix.Openat2(unix.AT_FDCWD, release, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	// NO_XDEV makes the read-only check on the manifest also apply to its
	// selected release directory. A separately mounted file cannot vouch for it.
	fd, err := unix.Openat2(dir, "agent.yaml", &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: resolveFlags,
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), entry)
	defer f.Close()
	if err := verifyReleaseFile(root, entry, f, false); err != nil {
		return nil, err
	}
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.New("agent manifest is empty")
	}
	if len(data) > maxBytes {
		return nil, errors.New("agent manifest exceeds size limit")
	}
	return data, nil
}

func configureSelectedWorkload(data []byte, release, target string, setup func() error) error {
	if data == nil {
		if setup != nil {
			if err := setup(); err != nil {
				return err
			}
		}
		if err := agents.ClearPluginSettings(target); err != nil {
			return fmt.Errorf("clear Claude plugin settings: %w", err)
		}
		return nil
	}
	manifest, err := agentconfig.Parse(data)
	if err != nil {
		return fmt.Errorf("parse agent.yaml: %w", err)
	}
	if err := agents.MaterializeAfterSetup(manifest, release, target, setup); err != nil {
		return fmt.Errorf("materialize agent.yaml: %w", err)
	}
	return nil
}

func runProtectedSetup(self, root, release string) error {
	entry := filepath.Join(release, "protected", "setup")
	if err := verifyProtectedReleaseEntry(root, entry); err != nil {
		return fmt.Errorf("verify workload setup: %w", err)
	}
	result, err := run(context.Background(), self, guestapi.Identity{}, []string{entry}, "/", "/root", nil, 4000)
	if err != nil {
		return fmt.Errorf("run workload setup: %w", err)
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("workload setup exited with status %d", result.ExitCode)
	}
	return nil
}

func verifyProtectedReleaseEntry(root, entry string) error {
	f, err := openReleaseFile(entry)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyReleaseFile(root, entry, f, true)
}

var errWritableRelease = errors.New("protected release entries require a read-only mount")

func verifyReleaseFile(root, entry string, f *os.File, executable bool) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("protected release entry must be a regular file: %s", entry)
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(f.Fd()), &fs); err != nil {
		return err
	}
	if fs.Flags&unix.ST_RDONLY == 0 {
		return errWritableRelease
	}
	for path := entry; path != filepath.Dir(root); path = filepath.Dir(path) {
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Uid != 0 || info.Mode()&(os.ModeSymlink|022) != 0 {
			return fmt.Errorf("untrusted protected release path %s", path)
		}
		if path == entry && executable && info.Mode().Perm()&0111 == 0 {
			return fmt.Errorf("protected release entry is not executable: %s", path)
		}
	}
	return nil
}
