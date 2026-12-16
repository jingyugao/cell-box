package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/jingyugao/cell-box/internal/guest"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

func main() {
	if err := mainErr(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func mainErr() error {
	if filepath.Base(os.Args[0]) == "cb" {
		if len(os.Args) < 2 {
			return errors.New("usage: cb list | cb [--] <tool> [args...]")
		}
		if os.Args[1] == "--" {
			if len(os.Args) < 3 {
				return errors.New("usage: cb -- <tool> [args...]")
			}
			return runLocal(os.Args[2], os.Args[3:])
		}
		if os.Args[1] == "list" {
			if len(os.Args) != 2 {
				return errors.New("usage: cb list")
			}
			ids, err := guest.ListSystemTools()
			if err != nil {
				return err
			}
			for _, id := range ids {
				fmt.Println(id)
			}
			return nil
		}
		return runLocal(os.Args[1], os.Args[2:])
	}
	if len(os.Args) < 2 {
		return errors.New("usage: cellbox-container-agent serve|tool|protocol-version")
	}
	switch os.Args[1] {
	case "__stop-tool":
		if len(os.Args) != 3 || os.Geteuid() == 0 {
			return errors.New("invalid tool cleanup context")
		}
		pid, err := strconv.ParseInt(os.Args[2], 10, 32)
		if err != nil || pid <= 1 {
			return errors.New("invalid tool process group")
		}
		if err := syscall.Kill(-int(pid), syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			return err
		}
		return nil
	case "__link-tool-skill":
		return guest.LinkToolSkill()
	case "protocol-version":
		_, err := fmt.Fprintln(os.Stdout, guestapi.ProtocolMarker)
		return err
	case "__worker":
		return guest.ServeWorker(os.Stdin)
	case "__child":
		return guest.RunChild(os.Args[2:])
	case "tool":
		if len(os.Args) < 3 {
			return errors.New("usage: cellbox-container-agent tool <id> [args...]")
		}
		return runTool(os.Args[2], os.Args[3:])
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		encoded := fs.String("config-base64", "", "base64 JSON guest config")
		staged := fs.Bool("staged", false, "start without workload")
		if err := fs.Parse(os.Args[2:]); err != nil {
			return err
		}
		if *encoded == "" {
			return errors.New("--config-base64 is required")
		}
		b, err := base64.StdEncoding.DecodeString(*encoded)
		if err != nil {
			return err
		}
		if len(b) > 1<<20 {
			return errors.New("guest config too large")
		}
		var c guestapi.Config
		d := json.NewDecoder(strings.NewReader(string(b)))
		d.DisallowUnknownFields()
		if err := d.Decode(&c); err != nil {
			return err
		}
		if err := guest.Bootstrap(c); err != nil {
			return err
		}
		self, err := os.Executable()
		if err != nil {
			return err
		}
		if len(c.ToolHomes) > 0 {
			if err := guest.InstallToolSkill(self, c.Agent); err != nil {
				slog.Warn("cannot install Cellbox tool skill", "error", err)
			}
		}
		if c.Env[guestapi.GuestUpdateKeyEnv] != "" {
			return guest.ServeManaged(c, self, *staged)
		}
		s, err := guest.NewServer(c, self, *staged)
		if err != nil {
			return err
		}
		defer s.Shutdown()
		return s.ListenAndServe()
	default:
		return errors.New("unknown command")
	}
}

func runTool(id string, args []string) error {
	r, err := guest.ToolClient(id, args)
	if err != nil {
		return err
	}
	_, _ = io.WriteString(os.Stdout, r.Stdout)
	_, _ = io.WriteString(os.Stderr, r.Stderr)
	if r.ExitCode != 0 {
		return fmt.Errorf("tool exited %d", r.ExitCode)
	}
	return nil
}

func runLocal(id string, args []string) error {
	code, err := guest.RunLocalTool(id, args)
	if err != nil {
		return err
	}
	os.Exit(code)
	return nil
}
