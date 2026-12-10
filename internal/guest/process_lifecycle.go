package guest

import (
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// The command is a trusted product supervisor: it owns and waits for its
// children. Cellbox waits only for this direct child, not arbitrary descendants.
var trackedWorkloads sync.Map // *os.Process -> <-chan struct{}

func trackWorkload(cmd *exec.Cmd) <-chan struct{} {
	done := make(chan struct{})
	trackedWorkloads.Store(cmd.Process, (<-chan struct{})(done))
	go func() {
		err := cmd.Wait()
		close(done)
		trackedWorkloads.Delete(cmd.Process)
		slog.Info("workload command exited", "pid", cmd.Process.Pid, "error", err)
	}()
	return done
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
	case <-v.(<-chan struct{}):
		return false
	default:
		return true
	}
}

func stopWorkload(p *os.Process) error {
	v, ok := trackedWorkloads.Load(p)
	if !ok {
		return nil
	}
	done := v.(<-chan struct{})
	for _, sig := range []unix.Signal{unix.SIGTERM, unix.SIGKILL} {
		// Once the direct command's completion is observed, do not signal its group.
		select {
		case <-done:
			return nil
		default:
		}
		if err := unix.Kill(-p.Pid, sig); err != nil && !errors.Is(err, unix.ESRCH) {
			return err
		}
		select {
		case <-done:
			return nil
		case <-time.After(3 * time.Second):
		}
	}
	return errors.New("workload termination timed out")
}
