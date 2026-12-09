package guest

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// A workload's unreaped group leader pins its PGID. All group signals and the
// final Wait are serialized under mu, so a retired numeric PGID is never used.
type workloadProcess struct {
	cmd          *exec.Cmd
	mu           sync.Mutex
	exited       chan struct{}
	retired      chan struct{}
	leaderExited bool
	err          error
}

var trackedWorkloads sync.Map // *os.Process -> *workloadProcess
var reaperOnce sync.Once
var reaperError error

func enableWorkloadReaper() error {
	reaperOnce.Do(func() { reaperError = unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) })
	return reaperError
}

func trackWorkload(cmd *exec.Cmd) *workloadProcess {
	w := &workloadProcess{cmd: cmd, exited: make(chan struct{}), retired: make(chan struct{})}
	trackedWorkloads.Store(cmd.Process, w)
	go w.reap()
	return w
}

func trackedWorkloadRunning(p *os.Process) bool {
	if p == nil {
		return false
	}
	v, ok := trackedWorkloads.Load(p)
	if !ok {
		return false
	}
	select {
	case <-v.(*workloadProcess).exited:
		return false
	default:
		return true
	}
}

// Read the kernel's process table to find group members and reap only zombies
// adopted from this group. In particular, never use wait(-1): other goroutines
// own exec.Cmd children (workers, tools, etc.) and must wait for them themselves.
func reapGroupChildren(pgid int, leaderExited bool) (bool, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, err
	}
	others := false
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid == pgid {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
			continue
		}
		if err != nil {
			return false, err
		}
		end := strings.LastIndexByte(string(b), ')')
		if end < 0 {
			return false, fmt.Errorf("invalid process stat for %d", pid)
		}
		fields := strings.Fields(string(b[end+1:]))
		if len(fields) < 3 {
			return false, fmt.Errorf("short process stat for %d", pid)
		}
		ppid, err1 := strconv.Atoi(fields[1])
		group, err2 := strconv.Atoi(fields[2])
		if err1 != nil || err2 != nil {
			return false, fmt.Errorf("invalid process stat for %d", pid)
		}
		if group != pgid {
			continue
		}
		if fields[0] == "Z" && ppid == os.Getpid() {
			var status unix.WaitStatus
			reaped, err := unix.Wait4(pid, &status, unix.WNOHANG, nil)
			if err != nil && !errors.Is(err, unix.ECHILD) {
				return false, err
			}
			if reaped == pid {
				continue
			}
		}
		others = true
	}
	if leaderExited && !others {
		// A group member can fork after ReadDir and exit before its stat is
		// read. Do not retire the anchor if any new process appeared while
		// walking the snapshot: the new child might belong to this group.
		after, err := os.ReadDir("/proc")
		if err != nil {
			return false, err
		}
		seen := make(map[string]struct{}, len(entries))
		for _, entry := range entries {
			seen[entry.Name()] = struct{}{}
		}
		for _, entry := range after {
			if _, err := strconv.Atoi(entry.Name()); err != nil {
				continue
			}
			if _, ok := seen[entry.Name()]; !ok {
				return true, nil
			}
		}
	}
	return others, nil
}

func (w *workloadProcess) reap() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		w.mu.Lock()
		if !w.leaderExited {
			var info unix.Siginfo
			err := unix.Waitid(unix.P_PID, w.cmd.Process.Pid, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil)
			if errors.Is(err, unix.EINTR) {
				w.mu.Unlock()
				continue
			}
			if err != nil {
				// The identity is no longer pinned; never signal it again.
				slog.Error("cannot observe workload leader", "error", err)
				w.err = fmt.Errorf("cannot observe workload leader: %w", err)
				close(w.exited)
				close(w.retired)
				w.mu.Unlock()
				return
			}
			if info.Signo != 0 {
				w.leaderExited = true
				close(w.exited)
			}
		}
		others, err := reapGroupChildren(w.cmd.Process.Pid, w.leaderExited)
		if err != nil {
			slog.Warn("cannot inspect workload process group", "error", err)
		}
		if err == nil && w.leaderExited && !others {
			// The leader remains waitable until this point, pinning the group ID.
			_ = w.cmd.Wait()
			trackedWorkloads.Delete(w.cmd.Process)
			close(w.retired)
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()
	}
}

func stopWorkload(p *os.Process) error {
	v, ok := trackedWorkloads.Load(p)
	if !ok {
		return nil
	}
	w := v.(*workloadProcess)
	for _, sig := range []unix.Signal{unix.SIGTERM, unix.SIGKILL} {
		w.mu.Lock()
		select {
		case <-w.retired:
			err := w.err
			w.mu.Unlock()
			return err
		default:
		}
		err := unix.Kill(-p.Pid, sig)
		w.mu.Unlock()
		if err != nil && !errors.Is(err, unix.ESRCH) {
			return err
		}
		select {
		case <-w.retired:
			w.mu.Lock()
			err := w.err
			w.mu.Unlock()
			return err
		case <-time.After(3 * time.Second):
		}
	}
	return errors.New("workload termination timed out")
}

// Shutdown historically sends KILL immediately; keep that behavior while
// still serializing it with retirement and never signaling an old PGID.
func killWorkload(p *os.Process) error {
	v, ok := trackedWorkloads.Load(p)
	if !ok {
		return nil
	}
	w := v.(*workloadProcess)
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.retired:
		return w.err
	default:
	}
	err := unix.Kill(-p.Pid, unix.SIGKILL)
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	return err
}
