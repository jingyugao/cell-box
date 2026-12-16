package guest

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"
	"github.com/gorilla/websocket"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	rc "k8s.io/apimachinery/pkg/util/remotecommand"
)

type streamOptions struct {
	guestapi.ExecRequest
	stdin, stdout, stderr, tty bool
}

func parseStream(r *http.Request) (streamOptions, error) {
	var opt streamOptions
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return opt, errors.New("invalid exec query")
	}
	for key, values := range q {
		if key != "command" && len(values) != 1 {
			return opt, fmt.Errorf("duplicate %s", key)
		}
		switch key {
		case "command":
			opt.Argv = values
		case "cwd":
			opt.Cwd = values[0]
		case "timeoutMs":
			opt.TimeoutMS, err = strconv.ParseInt(values[0], 10, 64)
			if err != nil || opt.TimeoutMS < 0 || opt.TimeoutMS > 300000 {
				return opt, errors.New("timeout must be between 0 and 300000 ms")
			}
		case "stdin", "stdout", "stderr", "tty":
			v, err := strconv.ParseBool(values[0])
			if err != nil {
				return opt, fmt.Errorf("invalid %s", key)
			}
			switch key {
			case "stdin":
				opt.stdin = v
			case "stdout":
				opt.stdout = v
			case "stderr":
				opt.stderr = v
			case "tty":
				opt.tty = v
			}
		default:
			return opt, errors.New("unknown exec option")
		}
	}
	if !opt.stdin && !opt.stdout && !opt.stderr {
		return opt, errors.New("at least one stream is required")
	}
	if opt.tty && opt.stderr {
		return opt, errors.New("tty merges stderr into stdout")
	}
	if raw := r.Header.Get(guestapi.ExecEnvHeader); raw != "" {
		data, err := base64.StdEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &opt.Env) != nil {
			return opt, errors.New("invalid exec environment")
		}
	}
	return opt, validateExec(opt.Argv, opt.Env)
}

func (s *Server) execStreamHandler(w http.ResponseWriter, r *http.Request) {
	if !slices.Contains(websocket.Subprotocols(r), rc.StreamProtocolV5Name) || r.Header.Get("Origin") != "" {
		http.Error(w, "backend RemoteCommand v5 required", 400)
		return
	}
	opt, err := parseStream(r)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	s.beginCommand()
	defer s.endCommand()
	dir, err := workspaceDir(s.cfg.Workspace, opt.Cwd)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	defer dir.Close()
	if path := s.cfg.Env["PATH"]; path != "" && opt.Env["PATH"] == "" {
		if opt.Env == nil {
			opt.Env = make(map[string]string)
		}
		opt.Env["PATH"] = path
	}
	upgrader := websocket.Upgrader{Subprotocols: []string{rc.StreamProtocolV5Name}}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(1 << 20)
	var reader sync.WaitGroup
	code, err := s.runStream(r.Context(), conn, opt, dir.Name(), &reader)
	status := metav1.Status{Status: metav1.StatusSuccess}
	if err != nil {
		status = metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonInternalError, Message: err.Error()}
	} else if code != 0 {
		status = metav1.Status{Status: metav1.StatusFailure, Reason: rc.NonZeroExitCodeReason, Message: fmt.Sprintf("command exited with status %d", code),
			Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: rc.ExitCodeCauseType, Message: strconv.Itoa(code)}}}}
	}
	// client-go reads the complete status channel at WebSocket EOF.
	data, _ := json.Marshal(status)
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if conn.WriteMessage(websocket.BinaryMessage, append([]byte{rc.StreamErr}, data...)) == nil {
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	}
	// Keep reading until the peer acknowledges Close. Closing a TCP socket
	// with unread stdin can reset the connection and lose the final Status.
	_ = conn.UnderlyingConn().SetReadDeadline(time.Now().Add(time.Second))
	reader.Wait()
}

func (s *Server) runStream(parent context.Context, conn *websocket.Conn, opt streamOptions, dir string, reader *sync.WaitGroup) (int, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	if opt.TimeoutMS > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, time.Duration(opt.TimeoutMS)*time.Millisecond)
		defer stop()
	}
	cmd := prepareCommand(ctx, s.self, s.cfg.Agent, nil, opt.Argv, dir, "/home/agent", opt.Env, 0)
	var mu sync.Mutex
	var pumps sync.WaitGroup
	output := func(enabled bool, fd byte) io.Writer {
		if !enabled {
			return io.Discard
		}
		return &streamWriter{conn: conn, mu: &mu, fd: fd, cancel: cancel}
	}
	var input io.WriteCloser
	var terminal *os.File
	var drain chan error
	var err error
	if opt.tty {
		// Setsid creates the process group instead of setpgid in PTY mode.
		cmd.SysProcAttr.Setpgid = false
		terminal, err = pty.StartWithSize(cmd, &pty.Winsize{Rows: 24, Cols: 80})
		if err != nil {
			return 0, err
		}
		// A slave inherited by a descendant may remain open after cmd.Wait.
		// Use a pollable descriptor so Close unblocks both I/O goroutines.
		stream, err := pollablePTY(terminal)
		if err != nil {
			terminal.Close()
			cancel(err)
			_ = cmd.Wait()
			return 0, err
		}
		input = stream
		drain = make(chan error, 1)
		pumps.Go(func() {
			_, err := io.Copy(output(opt.stdout, rc.StreamStdOut), stream)
			// Linux returns EIO after the last slave closes.
			if errors.Is(err, syscall.EIO) {
				err = nil
			}
			drain <- err
		})
	} else {
		if opt.stdin {
			input, err = cmd.StdinPipe()
			if err != nil {
				return 0, err
			}
		}
		cmd.Stdout = output(opt.stdout, rc.StreamStdOut)
		cmd.Stderr = output(opt.stderr, rc.StreamStdErr)
		if err = cmd.Start(); err != nil {
			return 0, err
		}
	}
	// A blocked stdin must not prevent the reader from detecting disconnects.
	queue := make(chan []byte, 8)
	if opt.stdin {
		pumps.Go(func() {
			if terminal == nil {
				defer input.Close()
			}
			for {
				select {
				case <-ctx.Done():
					return
				case chunk := <-queue:
					if chunk == nil {
						return
					}
					if _, e := input.Write(chunk); e != nil {
						return
					}
				}
			}
		})
	}
	reader.Go(func() {
		err := readExecInput(ctx, conn, opt.stdin, terminal, queue)
		if terminal != nil {
			terminal.Close()
		}
		close(queue)
		cancel(err)
		for {
			if _, _, err := conn.NextReader(); err != nil {
				return
			}
		}
	})
	err = cmd.Wait()
	if terminal != nil {
		select {
		case e := <-drain:
			if e != nil {
				cancel(e)
			}
		case <-time.After(time.Second):
			cancel(errors.New("terminal output did not drain"))
		}
		input.Close()
	}
	cause := context.Cause(ctx)
	cancel(nil)
	pumps.Wait()
	if errors.Is(cause, context.DeadlineExceeded) {
		return 124, nil
	}
	if cause != nil {
		return 0, cause
	}
	if err == nil {
		return 0, nil
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return 0, err
	}
	if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal()), nil
	}
	return exit.ExitCode(), nil
}

func readExecInput(ctx context.Context, conn *websocket.Conn, stdin bool, terminal *os.File, queue chan<- []byte) error {
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil || ctx.Err() != nil {
			return context.Canceled
		}
		if kind != websocket.BinaryMessage || len(data) == 0 {
			return errors.New("expected RemoteCommand binary message")
		}
		var chunk []byte
		switch data[0] {
		case rc.StreamStdIn:
			if !stdin {
				return errors.New("stdin is closed")
			}
			chunk = data[1:]
		case rc.StreamClose:
			if len(data) != 2 || data[1] != rc.StreamStdIn {
				return errors.New("invalid stream close")
			}
			if !stdin {
				continue
			}
			stdin = false
			// Closing the PTY master would also discard stdout. Send terminal EOF.
			if terminal != nil {
				chunk = []byte{4}
			}
		case rc.StreamResize:
			var size struct{ Width, Height uint16 }
			if terminal == nil || json.Unmarshal(data[1:], &size) != nil {
				return errors.New("invalid terminal resize")
			}
			if err := pty.Setsize(terminal, &pty.Winsize{Rows: size.Height, Cols: size.Width}); err != nil {
				return err
			}
			continue
		default:
			return errors.New("invalid RemoteCommand channel")
		}
		select {
		case queue <- chunk:
		case <-time.After(5 * time.Second):
			return errors.New("stdin stalled")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Keep the original descriptor for pty.Setsize, which calls File.Fd.
func pollablePTY(master *os.File) (*os.File, error) {
	fd, err := unix.FcntlInt(master.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return os.NewFile(uintptr(fd), "pty"), nil
}

type streamWriter struct {
	conn   *websocket.Conn
	mu     *sync.Mutex
	fd     byte
	cancel context.CancelCauseFunc
}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if err := w.conn.WriteMessage(websocket.BinaryMessage, append([]byte{w.fd}, p...)); err != nil {
		w.cancel(err)
		return 0, err
	}
	return len(p), nil
}
