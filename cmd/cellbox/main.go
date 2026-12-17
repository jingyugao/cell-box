// SPDX-License-Identifier: Apache-2.0

// Command cellbox executes commands in the current project's existing sandbox.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	cb "github.com/jingyugao/cell-box/sdk/go"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	executil "k8s.io/client-go/util/exec"
)

const usage = `cellbox exec -- COMMAND [ARG ...]
cellbox mcp [--cwd ABSOLUTE_PROJECT_DIRECTORY]
Select the Box from the current directory using CELLBOX_PROJECTS_FILE.
Set CELLBOX_API_URL and CELLBOX_CLIENT_ID. Use a gateway for authentication.
Arguments appear in the stream URL. Send sensitive input through stdin.`

type project struct {
	Cwd     string
	Sandbox struct {
		Box      string
		VolumeID string
	}
}

func within(root, dir string) (string, bool) {
	rel, err := filepath.Rel(root, dir)
	return rel, err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func resolve() (project, string, error) {
	var selected project
	var subdir string
	file := os.Getenv("CELLBOX_PROJECTS_FILE")
	if !filepath.IsAbs(file) {
		return selected, "", errors.New("set CELLBOX_PROJECTS_FILE to an absolute path")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return selected, "", err
	}
	var config struct{ Projects []project }
	if json.Unmarshal(data, &config) != nil {
		return selected, "", errors.New("invalid projects configuration")
	}
	wd, err := os.Getwd()
	if err != nil {
		return selected, "", err
	}
	wd, err = filepath.EvalSymlinks(wd)
	if err != nil {
		return selected, "", err
	}
	boxes, volumes := map[string]bool{}, map[string]bool{}
	var roots []string
	for _, p := range config.Projects {
		b, v := p.Sandbox.Box, p.Sandbox.VolumeID
		if b == "" || v == "" || boxes[b] || volumes[v] || !filepath.IsAbs(p.Cwd) {
			return selected, "", errors.New("each project requires an absolute cwd, unique Box and unique volume")
		}
		boxes[b], volumes[v] = true, true
		root, err := filepath.EvalSymlinks(p.Cwd)
		if err != nil || root == "/" {
			return selected, "", errors.New("invalid project root")
		}
		for _, other := range roots {
			_, a := within(root, other)
			_, z := within(other, root)
			if a || z {
				return selected, "", errors.New("overlapping project roots")
			}
		}
		roots = append(roots, root)
		if rel, ok := within(root, wd); ok {
			selected = p
			selected.Cwd = root
			subdir = rel
		}
	}
	if selected.Cwd == "" {
		return selected, "", errors.New("current directory is outside the registered projects")
	}
	return selected, subdir, nil
}

// Verify the actual mount, not just the volume name supplied by the operator.
// The marker is removed before the command starts, including on a failed check.
func checkShared(ctx context.Context, s *cb.Sandbox, root string) (err error) {
	nonce := rand.Text()
	marker := ".cellbox-check-" + rand.Text()
	path := filepath.Join(root, marker)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("project volume is not writable: %w", err)
	}
	defer func() {
		if e := os.Remove(path); e != nil && err == nil {
			err = e
		}
	}()
	_, err = f.WriteString(nonce)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return errors.New("cannot write project volume check")
	}
	body, err := s.Files.Open(ctx, marker)
	if err != nil {
		return errors.New("Box cannot read the shared project volume")
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, int64(len(nonce)+1)))
	if err != nil || string(data) != nonce {
		return errors.New("Box and project do not share the same workspace")
	}
	return nil
}

func attach(ctx context.Context, p project) (*cb.Sandbox, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if os.Getenv("CELLBOX_CLIENT_ID") == "" {
		return nil, errors.New("missing CELLBOX_CLIENT_ID")
	}
	u, err := url.Parse(os.Getenv("CELLBOX_API_URL"))
	if err != nil || (os.Getenv("CELLBOX_CLIENT_TOKEN") != "" && u.Scheme != "https" && u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") {
		return nil, errors.New("use HTTPS for remote bearer authentication")
	}
	client, err := cb.NewClient(cb.Config{})
	if err != nil {
		return nil, err
	}
	for resumed := false; ; {
		info, err := client.GetSandbox(ctx, p.Sandbox.Box)
		if err != nil {
			return nil, err
		}
		if info.ID != p.Sandbox.Box || info.Generation == 0 || !filepath.IsAbs(info.Workspace) {
			return nil, errors.New("invalid Box identity or workspace")
		}
		matches := 0
		for _, m := range info.Mounts {
			if m.MountPath == info.Workspace {
				if m.VolumeID != p.Sandbox.VolumeID || m.ReadOnly {
					return nil, errors.New("unexpected or read-only workspace volume")
				}
				matches++
			} else if _, inside := within(info.Workspace, m.MountPath); inside {
				return nil, errors.New("nested workspace mounts are unsupported")
			}
		}
		if matches != 1 {
			return nil, errors.New("expected one dedicated workspace volume")
		}
		if info.OperationID != "" || (info.Phase != "running" && (resumed || info.Phase != "suspended")) {
			return nil, errors.New("Box unavailable or busy")
		}
		s, err := client.Connect(ctx, info.ID)
		if err != nil {
			return nil, err
		}
		if s.ID != info.ID || s.Generation != info.Generation {
			return nil, errors.New("Box generation changed")
		}
		if info.Phase == "suspended" {
			if _, err = s.Resume(ctx); err != nil {
				return nil, err
			}
			resumed = true
			continue
		}
		if err = checkShared(ctx, s, p.Cwd); err != nil {
			return nil, err
		}
		return s, nil
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "mcp" {
		switch {
		case len(args) == 1:
		case len(args) == 3 && args[1] == "--cwd" && filepath.IsAbs(args[2]):
			if err := os.Chdir(args[2]); err != nil {
				return err
			}
		default:
			return errors.New(usage)
		}
		p, _, err := resolve()
		if err != nil {
			return err
		}
		return syscall.Exec("/usr/bin/python3", []string{"python3", "-I", "-B", "/opt/opensandbox/project.py", p.Sandbox.Box}, os.Environ())
	}
	if len(args) < 3 || args[0] != "exec" || args[1] != "--" || args[2] == "" {
		return errors.New(usage)
	}
	p, cwd, err := resolve()
	if err != nil {
		return err
	}
	argv := args[2:]
	if !filepath.IsAbs(argv[0]) {
		argv = append([]string{"/usr/bin/env", "--"}, argv...)
	}
	s, err := attach(ctx, p)
	if err != nil {
		return err
	}
	return stream(ctx, s, cwd, argv, os.Stdin, os.Stdout, os.Stderr)
}

func stream(ctx context.Context, s *cb.Sandbox, cwd string, argv []string, in io.Reader, out, stderr io.Writer) error {
	target, err := s.Commands.StreamArgv(argv, cb.StreamOptions{CommandOptions: cb.CommandOptions{Cwd: cwd}, Stdin: true, Stdout: true, Stderr: true})
	if err != nil {
		return err
	}
	exec, err := remotecommand.NewWebSocketExecutor(&rest.Config{WrapTransport: target.WrapTransport}, http.MethodGet, target.URL())
	if err != nil {
		return errors.New("invalid stream target")
	}
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: in, Stdout: out, Stderr: stderr})
	var exit executil.ExitError
	if err != nil && !errors.As(err, &exit) {
		return errors.New("stream interrupted; remote outcome unknown")
	}
	return err
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--help" {
		fmt.Println(usage)
		return
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	cancel()
	if err == nil {
		return
	}
	var exit executil.ExitError
	if errors.As(err, &exit) {
		os.Exit(exit.ExitStatus())
	}
	fmt.Fprintln(os.Stderr, "cellbox:", err)
	os.Exit(125)
}
