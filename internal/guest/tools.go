package guest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

// Sources live on the admitted read-only host mount, outside checkpoint state.
// Read again before every tool call so restored guests cannot retain stale slots.
func (s *Server) loadCredentialSource(slot string) error {
	source, ok := s.cfg.CredentialSources[slot]
	if !ok {
		return nil
	}
	s.identityMu.Lock()
	boxID := s.boxID
	s.identityMu.Unlock()
	if !boxIDPattern.MatchString(boxID) {
		return errors.New("guest Box identity is not bound")
	}
	source = strings.ReplaceAll(source, "{boxId}", boxID)
	fd, err := unix.Openat2(unix.AT_FDCWD, source, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return fmt.Errorf("open credential source: %w", err)
	}
	f := os.NewFile(uintptr(fd), source)
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	owner, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0600 || owner.Uid == s.cfg.Agent.UID || fi.Size() < 1 || fi.Size() > guestapi.MaxCredentialBytes {
		return errors.New("unsafe credential source")
	}
	data, err := io.ReadAll(io.LimitReader(f, guestapi.MaxCredentialBytes+1))
	if err != nil {
		return err
	}
	defer clear(data)
	if len(data) < 1 || len(data) > guestapi.MaxCredentialBytes {
		return errors.New("invalid credential source size")
	}
	return writeCredential(debugRoot, slot, bytes.NewReader(data), s.cfg.Debug)
}

func (s *Server) loadCredentialSources() {
	for slot := range s.cfg.CredentialSources {
		if err := s.loadCredentialSource(slot); err != nil {
			// New Boxes can bind before their owner publishes configuration.
			// Only the affected tools remain unavailable; calls retry the source.
			slog.Warn("guest credential source not ready", "slot", slot, "error", err)
		}
	}
}

func writeCredential(root, slot string, body io.Reader, id guestapi.Identity) error {
	if !namePattern.MatchString(slot) {
		return errors.New("invalid credential slot")
	}
	d, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(d)
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := "." + slot + "." + hex.EncodeToString(nonce[:])
	fd, err := unix.Openat2(d, tmp, &unix.OpenHow{Flags: unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_CLOEXEC, Mode: 0600, Resolve: resolveFlags})
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), tmp)
	defer unix.Unlinkat(d, tmp, 0)
	if err := f.Chown(int(id.UID), int(id.GID)); err != nil {
		f.Close()
		return err
	}
	if _, err := copyLimited(f, body, 1<<20); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := unix.Renameat(d, tmp, d, slot); err != nil {
		return err
	}
	return unix.Fsync(d)
}

func writeCredentialBatch(root string, batch guestapi.CredentialBatch, id guestapi.Identity) error {
	if err := batch.Validate(); err != nil {
		return err
	}
	slots := make([]string, 0, len(batch.Slots))
	for slot := range batch.Slots {
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	for _, slot := range slots {
		if err := writeCredential(root, slot, bytes.NewReader(batch.Slots[slot]), id); err != nil {
			return err
		}
	}
	return nil
}

var errToolDenied = errors.New("system tool access denied")

func (s *Server) runTool(ctx context.Context, t compiledTool, req guestapi.ToolRequest) (result guestapi.ExecResult, err error) {
	timeout, err := req.Timeout()
	if err != nil {
		return guestapi.ExecResult{}, err
	}
	if _, system := s.cfg.ToolHomes[t.spec.ID]; system {
		launch, err := prepareSystemTool(s.cfg, t.spec.ID, req.Args)
		if err != nil {
			return result, err
		}
		return runWithGroups(ctx, s.self, launch.identity, nil, launch.argv, launch.home, launch.home, launch.env, timeout, time.Second)
	}
	if err := validateToolArgs(t, req.Args); err != nil {
		return result, err
	}
	executable, err := s.toolExecutable(t.spec)
	if err != nil {
		return result, err
	}
	if t.spec.WorkspaceWrite {
		workspace, statErr := os.Lstat(s.cfg.Workspace)
		if statErr != nil || !workspace.IsDir() || workspace.Mode()&os.ModeSymlink != 0 {
			return guestapi.ExecResult{}, errors.New("unsafe workspace for writable tool")
		}
		owner, ok := workspace.Sys().(*syscall.Stat_t)
		if !ok || owner.Uid != s.cfg.Agent.UID || owner.Gid != s.cfg.Agent.GID {
			return guestapi.ExecResult{}, errors.New("workspace owner differs from agent")
		}
		mode := workspace.Mode().Perm()
		// The debug identity cannot write agent-owned 0700 directories. Transfer
		// ownership only for the duration of this explicitly admitted tool.
		if s.cfg.Debug.UID != 0 {
			if err := chownWorkspaceTree(s.cfg.Workspace, s.cfg.Debug); err != nil {
				_ = chownWorkspaceTree(s.cfg.Workspace, s.cfg.Agent)
				return guestapi.ExecResult{}, err
			}
		}
		defer func() {
			err = errors.Join(err, chownWorkspaceTree(s.cfg.Workspace, s.cfg.Agent), os.Chmod(s.cfg.Workspace, mode))
		}()
	}
	env := make(map[string]string, len(t.spec.CredentialEnv))
	for key, slot := range t.spec.CredentialEnv {
		if err := s.loadCredentialSource(slot); err != nil {
			return guestapi.ExecResult{}, fmt.Errorf("credential slot %q restore: %w", slot, err)
		}
		p := filepath.Join(debugRoot, slot)
		fi, err := os.Lstat(p)
		if err != nil {
			return guestapi.ExecResult{}, fmt.Errorf("credential slot %q unavailable", slot)
		}
		if !fi.Mode().IsRegular() || fi.Mode().Perm() != 0600 {
			return guestapi.ExecResult{}, fmt.Errorf("credential slot %q unsafe", slot)
		}
		env[key] = p
	}
	argv := append([]string{executable}, t.spec.Args...)
	argv = append(argv, req.Args...)
	groups := []uint32(nil)
	if t.spec.WorkspaceRead {
		groups = []uint32{s.cfg.Agent.GID}
	}
	home := debugRoot
	if s.cfg.DebugHome != "" {
		home = s.cfg.DebugHome
	}
	workingDir := home
	if t.spec.WorkspaceRead {
		workingDir = s.cfg.Workspace
	}
	result, err = runWithGroups(ctx, s.self, s.cfg.Debug, groups, argv, workingDir, home, env, timeout, time.Second)
	return result, err
}

func validateToolArgs(t compiledTool, args []string) error {
	if t.spec.PassThroughArgs {
		if len(args) > 32 {
			return errors.New("too many tool arguments")
		}
	} else if len(args) != len(t.patterns) {
		return errors.New("tool argument count mismatch")
	}
	total := 0
	for i, a := range args {
		if len(a) > 8192 || strings.ContainsRune(a, 0) {
			return fmt.Errorf("tool argument %d rejected", i)
		}
		if t.spec.PassThroughArgs {
			total += len(a)
			if total > 8192 {
				return errors.New("tool arguments exceed 8192 bytes")
			}
		} else if !t.patterns[i].MatchString(a) {
			return fmt.Errorf("tool argument %d rejected", i)
		}
	}
	return nil
}

func chownWorkspaceTree(root string, owner guestapi.Identity) error {
	return filepath.WalkDir(root, func(path string, _ os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		return os.Lchown(path, int(owner.UID), int(owner.GID))
	})
}

func startWorkload(self string, c guestapi.Config) (*os.Process, error) {
	proc, _, err := startWorkloadWithWait(self, c)
	return proc, err
}

func startWorkloadWithWait(self string, c guestapi.Config) (*os.Process, <-chan struct{}, error) {
	if err := setupWorkload(self, c); err != nil {
		return nil, nil, err
	}
	return spawnWorkload(self, c)
}

func spawnWorkload(self string, c guestapi.Config) (*os.Process, <-chan struct{}, error) {
	cmd := exec.Command(self, append([]string{"__child"}, c.Command...)...)
	cmd.Dir = c.Workspace
	if c.CommandDir != "" {
		cmd.Dir = c.CommandDir
	}
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=/home/agent", "LANG=C.UTF-8"}
	for k, v := range c.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: c.Agent.UID, Gid: c.Agent.GID, NoSetGroups: os.Geteuid() != 0}, Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	return cmd.Process, trackWorkload(cmd), nil
}

type peerListener struct {
	*net.UnixListener
	uid uint32
}

func (l peerListener) Accept() (net.Conn, error) {
	for {
		c, err := l.AcceptUnix()
		if err != nil {
			return nil, err
		}
		var cred *unix.Ucred
		rc, err := c.SyscallConn()
		if err == nil {
			err = rc.Control(func(fd uintptr) { cred, err = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) })
		}
		if err == nil && cred != nil && cred.Uid == l.uid {
			return c, nil
		}
		c.Close()
	}
}

type localToolKey struct{}

func localToolRequest(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), localToolKey{}, true))
}

func (s *Server) startToolSocket() error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tools/{id}", func(w http.ResponseWriter, r *http.Request) { s.toolHandler(w, localToolRequest(r)) })
	return serveToolSocket(s.cfg, mux)
}

func serveToolSocket(cfg guestapi.Config, handler *http.ServeMux) error {
	agent := cfg.Agent
	// Only the UID-checked socket exposes discovery. Recheck the current
	// policy against the mounted snapshot, just as runTool does.
	handler.HandleFunc("GET /v1/tools", func(w http.ResponseWriter, r *http.Request) {
		ids := []string{}
		if cfg.ToolSubject != nil {
			_, allowed, err := guestapi.ResolveToolRoles(guestapi.ToolPolicyDir, *cfg.ToolSubject, false)
			if err != nil {
				http.Error(w, "tool policy unavailable", http.StatusServiceUnavailable)
				return
			}
			for id, h := range cfg.ToolHomes {
				if allowed.Allows(h) {
					ids = append(ids, id)
				}
			}
			sort.Strings(ids)
		}
		writeJSON(w, http.StatusOK, ids)
	})
	l, err := listenToolSocket("unix", toolSocket, agent.UID)
	if err != nil {
		return err
	}
	go func() {
		_ = (&http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}).Serve(l)
	}()
	return nil
}

func listenToolSocket(network, path string, uid uint32) (peerListener, error) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return peerListener{}, err
	}
	l, err := net.ListenUnix(network, &net.UnixAddr{Name: path, Net: network})
	if err != nil {
		return peerListener{}, err
	}
	if err := os.Chown(path, int(uid), -1); err != nil {
		l.Close()
		return peerListener{}, err
	}
	if err := os.Chmod(path, 0600); err != nil {
		l.Close()
		return peerListener{}, err
	}
	return peerListener{l, uid}, nil
}

func ListSystemTools() ([]string, error) {
	client := &http.Client{Transport: unixTransport(toolSocket), Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Get("http://unix/v1/tools")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("cannot list system tools: %s", resp.Status)
	}
	var ids []string
	if err := json.NewDecoder(resp.Body).Decode(&ids); err != nil {
		return nil, err
	}
	return ids, nil
}

// ToolClient is used only from an agent process, through the peer-credential
// checked Unix socket. It never accepts an executable path or environment.
func ToolClient(id string, args []string) (guestapi.ExecResult, error) {
	if !namePattern.MatchString(id) && !guestapi.ValidToolName(id) {
		return guestapi.ExecResult{}, errors.New("invalid tool ID")
	}
	body, err := json.Marshal(guestapi.ToolRequest{Args: args})
	if err != nil {
		return guestapi.ExecResult{}, err
	}
	client := &http.Client{Transport: unixTransport(toolSocket)}
	defer client.CloseIdleConnections()
	resp, err := client.Post("http://unix/v1/tools/"+id, "application/json", bytes.NewReader(body))
	if err != nil {
		return guestapi.ExecResult{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return guestapi.ExecResult{}, fmt.Errorf("tool request failed: %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	var result guestapi.ExecResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return result, err
	}
	return result, nil
}

// Check the mounted directory, not its contents. Credential formats and
// updates belong to the native tool. A read-only grant must be enforced by
// the mount even if directory permissions would allow the tool to write.
func validateCredentialHome(home string, h guestapi.CredentialHome) error {
	fd, err := unix.Openat2(unix.AT_FDCWD, home, &unix.OpenHow{Flags: unix.O_DIRECTORY | unix.O_RDONLY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS})
	if err != nil {
		return fmt.Errorf("credential directory unavailable: %w", err)
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Uid != h.UID || st.Gid != h.UID || st.Mode&0777 != 0700 {
		return errors.New("credential directory requires its dedicated owner and mode 0700")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return err
	}
	if (fs.Flags&unix.ST_RDONLY != 0) == h.Writable {
		return errors.New("credential directory mount mode does not match grant")
	}
	return nil
}
