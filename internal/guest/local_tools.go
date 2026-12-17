// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/creack/pty"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

const localToolSocket = "/run/cellbox/cb.sock"

type localRequest struct {
	ID   string
	Args []string
	Size *pty.Winsize
}
type localResult struct {
	ExitCode int
	Error    string
}

// Attach SCM_RIGHTS to the length prefix on a Unix stream. A connection is
// one invocation. Only control messages travel through the supervisor.
func writePacket(c *net.UnixConn, value any, fds ...int) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	var rights []byte
	if len(fds) > 0 {
		rights = unix.UnixRights(fds...)
	}
	if err = c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))
	n, m, err := c.WriteMsgUnix(header[:], rights, nil)
	if err == nil && (n != len(header) || m != len(rights)) {
		return io.ErrShortWrite
	}
	if err != nil {
		return err
	}
	_, err = c.Write(data)
	return err
}

func closeDescriptors(files []*os.File) {
	for _, file := range files {
		file.Close()
	}
}

func readPacket(c *net.UnixConn, value any) ([]*os.File, error) {
	// The argument limit is 8192 bytes before JSON escaping.
	var header [4]byte
	control := make([]byte, unix.CmsgSpace(3*4))
	n, m, flags, _, err := c.ReadMsgUnix(header[:], control)
	if err != nil {
		return nil, err
	}
	messages, err := unix.ParseSocketControlMessage(control[:m])
	if err != nil {
		return nil, err
	}
	var files []*os.File
	for i := range messages {
		fds, err := unix.ParseUnixRights(&messages[i])
		if err != nil {
			closeDescriptors(files)
			return nil, err
		}
		for _, fd := range fds {
			files = append(files, os.NewFile(uintptr(fd), "cb"))
		}
	}
	if _, err := io.ReadFull(c, header[n:]); err != nil {
		closeDescriptors(files)
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if flags&(unix.MSG_CTRUNC|unix.MSG_TRUNC) != 0 || size > 64<<10 {
		err = errors.New("truncated cb message")
	} else {
		data := make([]byte, size)
		if _, err = io.ReadFull(c, data); err == nil {
			err = json.Unmarshal(data, value)
		}
	}
	if err != nil {
		closeDescriptors(files)
		return nil, err
	}
	return files, nil
}

// StartAgentTools publishes command links and a Unix socket. The Agent
// runs as a separate non-root UID without access to credential homes.
func StartAgentTools(agent guestapi.Identity, config []byte) error {
	settings, err := readAgentTools(config)
	if err != nil {
		return err
	}
	cfg := guestapi.DefaultConfig()
	cfg.Agent = agent
	cfg.ToolSubject, cfg.ToolHomes = settings.ToolSubject, settings.ToolHomes
	if os.Geteuid() != 0 || cfg.Agent.UID == 0 || cfg.Agent.GID == 0 || len(cfg.ToolHomes) == 0 {
		return errors.New("expected root supervisor, non-root agent and tool homes")
	}
	if err := cfg.ValidateToolHomes(); err != nil {
		return err
	}
	_, grants, err := guestapi.ResolveToolRoles(guestapi.ToolPolicyDir, *cfg.ToolSubject, true)
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	// A writable parent would let another UID rename or replace tool homes.
	var root unix.Stat_t
	if err := unix.Lstat(guestapi.CredentialRoot, &root); err != nil {
		return err
	}
	if root.Uid != 0 || root.Mode&unix.S_IFMT != unix.S_IFDIR || root.Mode&0022 != 0 {
		return errors.New("credential root must be a root-owned directory without group or other write access")
	}
	// Kubernetes emptyDir can start world-writable. Lock it before dropping UID.
	if err := os.Chmod("/run/cellbox", 0755); err != nil {
		return err
	}
	const bin = "/run/cellbox/bin"
	if err := os.MkdirAll(bin, 0755); err != nil {
		return err
	}
	// Remove only links created by a previous instance on this shared volume.
	entries, err := os.ReadDir(bin)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		path := bin + "/" + entry.Name()
		if target, _ := os.Readlink(path); target == self {
			if err := os.Remove(path); err != nil {
				return err
			}
		}
	}
	if err := resetHTTPBindings(); err != nil {
		return err
	}
	for id, home := range cfg.ToolHomes {
		if !grants.Allows(home) {
			return errToolDenied
		}
		if err := validateCredentialHome(guestapi.CredentialRoot+"/"+id, home); err != nil {
			return err
		}
		if rule, ok := settings.HTTPTools[id]; ok {
			if err := startHTTPTool(self, cfg, home, rule); err != nil {
				return fmt.Errorf("start HTTP tool %s: %w", id, err)
			}
			// Never allow a native launch with an HTTP credential identity.
			delete(cfg.ToolHomes, id)
			continue
		}
		if _, err := systemToolExecutable(id); err != nil {
			return err
		}
		if err := os.Symlink(self, bin+"/"+id); err != nil {
			return err
		}
	}
	return serveLocalTools(cfg, self, func() {}, func() {})
}

func serveLocalTools(cfg guestapi.Config, self string, begin, end func()) error {
	if len(cfg.ToolHomes) == 0 {
		return nil
	}
	l, err := listenToolSocket("unix", localToolSocket, cfg.Agent.UID)
	if err != nil {
		return err
	}
	go func() {
		defer l.Close()
		for {
			conn, err := l.Accept()
			if err != nil {
				slog.Error("cb accept failed", "error", err)
				return
			}
			go func(c *net.UnixConn) {
				defer c.Close()
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				var req localRequest
				files, err := readPacket(c, &req)
				if err != nil {
					return
				}
				defer closeDescriptors(files)
				_ = c.SetReadDeadline(time.Time{})
				begin()
				defer end()
				started := time.Now()
				result := localResult{}
				var status *int
				result.ExitCode, err = executeLocal(c, cfg, self, req, files)
				if err != nil {
					result.Error = err.Error()
				} else {
					status = &result.ExitCode
				}
				auditTool(cfg.ToolSubject, req.ID, "socket", started, status)
				_ = writePacket(c, result)
			}(conn.(*net.UnixConn))
		}
	}()
	return nil
}

func executeLocal(c *net.UnixConn, cfg guestapi.Config, self string, req localRequest, files []*os.File) (int, error) {
	if (req.Size == nil && len(files) != 3) || (req.Size != nil && len(files) != 0) {
		return 1, errors.New("invalid cb descriptor count")
	}
	launch, err := prepareSystemTool(cfg, req.ID, req.Args)
	if err != nil {
		return 1, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := prepareCommand(ctx, self, launch.identity, nil, launch.argv, launch.home, launch.home, launch.env, 0)
	// The Kubernetes Guest has SETUID but deliberately lacks CAP_KILL.
	// Reap a disconnected tool as its own user without broadening the Pod's privileges.
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		timeout, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		cleanup := exec.CommandContext(timeout, self, "__stop-tool", strconv.Itoa(cmd.Process.Pid))
		cleanup.Env = []string{}
		cleanup.SysProcAttr = &syscall.SysProcAttr{Credential: cmd.SysProcAttr.Credential}
		if err := cleanup.Run(); err != nil {
			slog.Error("cannot stop disconnected tool", "tool", req.ID, "error", err)
			return err
		}
		return nil
	}
	if req.Size == nil {
		cmd.Stdin, cmd.Stdout, cmd.Stderr = files[0], files[1], files[2]
		if err := cmd.Start(); err != nil {
			return 1, err
		}
		closeDescriptors(files)
	} else {
		cmd.SysProcAttr.Setpgid = false
		master, err := pty.StartWithSize(cmd, req.Size)
		if err != nil {
			return 1, err
		}
		err = writePacket(c, localResult{}, int(master.Fd()))
		master.Close()
		if err != nil {
			cancel()
			_ = cmd.Wait()
			return 1, err
		}
	}
	// No further input is expected on the control socket. Disconnect cancels
	// the process group even when the tool is not currently doing any I/O.
	go func() { _, _ = c.Read(make([]byte, 1)); cancel() }()
	err = cmd.Wait()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		if ws := exit.Sys().(syscall.WaitStatus); ws.Signaled() {
			return 128 + int(ws.Signal()), nil
		}
		return exit.ExitCode(), nil
	}
	return 0, err
}

// RunLocalTool runs in the short-lived cb process. Preserve redirections:
// allocate a new controlling PTY only for a fully interactive invocation.
func RunLocalTool(id string, args []string) (int, error) {
	if !guestapi.ValidToolName(id) {
		return 1, errors.New("invalid system tool name")
	}
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: localToolSocket, Net: "unix"})
	if err != nil {
		return 1, err
	}
	defer c.Close()
	req := localRequest{ID: id, Args: args}
	fds := []int{0, 1, 2}
	if term.IsTerminal(0) && term.IsTerminal(1) && term.IsTerminal(2) {
		req.Size, err = pty.GetsizeFull(os.Stdin)
		if err != nil {
			return 1, err
		}
		fds = nil
	}
	if err := writePacket(c, req, fds...); err != nil {
		return 1, err
	}
	var res localResult
	files, err := readPacket(c, &res)
	if err != nil {
		return 1, err
	}
	defer closeDescriptors(files)
	if res.Error != "" {
		return 1, errors.New(res.Error)
	}
	if req.Size == nil && len(files) == 0 {
		return res.ExitCode, nil
	}
	if req.Size == nil || len(files) != 1 {
		return 1, errors.New("invalid cb terminal response")
	}
	return relayTerminal(c, files[0])
}

func relayTerminal(c *net.UnixConn, master *os.File) (int, error) {
	changes := make(chan os.Signal, 1)
	signal.Notify(changes, syscall.SIGWINCH, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGINT)
	defer signal.Stop(changes)
	old, err := term.MakeRaw(0)
	if err != nil {
		return 1, err
	}
	defer term.Restore(0, old)
	_ = pty.InheritSize(os.Stdin, master)
	go func() { _, _ = io.Copy(master, os.Stdin) }()
	drained := make(chan error, 1)
	go func() { _, e := io.Copy(os.Stdout, master); drained <- e }()
	var res localResult
	done := make(chan error, 1)
	go func() { files, e := readPacket(c, &res); closeDescriptors(files); done <- e }()
	for {
		select {
		case sig := <-changes:
			if sig != syscall.SIGWINCH {
				return 128 + int(sig.(syscall.Signal)), nil
			}
			_ = pty.InheritSize(os.Stdin, master)
		case err := <-drained:
			if err != nil && !errors.Is(err, syscall.EIO) {
				return 1, fmt.Errorf("cb terminal: %w", err)
			}
			drained = nil
		case err := <-done:
			if err != nil {
				return 1, err
			}
			if res.Error != "" {
				return 1, errors.New(res.Error)
			}
			if drained != nil {
				select {
				case <-drained:
				case <-time.After(time.Second):
				}
			}
			return res.ExitCode, nil
		}
	}
}
