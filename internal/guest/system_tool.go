// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
)

const systemToolPath = "/usr/local/bin:/usr/bin:/bin"

// Resolve only the requested command. Neither the Agent's PATH nor its
// working directory is trusted. Preserve argv[0] for multi-call binaries.
func systemToolExecutable(name string) (string, error) {
	if !guestapi.ValidToolName(name) {
		return "", errors.New("invalid system tool name")
	}
	for _, dir := range filepath.SplitList(systemToolPath) {
		path := filepath.Join(dir, name)
		if err := checkSystemExecutable(path); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return "", err
		}
		return path, nil
	}
	return "", fmt.Errorf("system tool %q is not installed in the trusted PATH", name)
}

// npm launchers and merged /usr images commonly use symlinks. Check each
// parent before following a link, including parents of intermediate links.
func checkSystemExecutable(path string) error {
	parts := strings.Split(path, "/")
	cur := "/"
	links := 0
	for len(parts) > 0 {
		part := parts[0]
		parts = parts[1:]
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		if part == ".." {
			continue
		}
		fi, err := os.Lstat(cur)
		if err != nil {
			return err
		}
		if fi.Sys().(*syscall.Stat_t).Uid != 0 {
			return errors.New("system tool path must be root-owned")
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			links++
			if links > 40 {
				return errors.New("too many links in system tool path")
			}
			target, err := os.Readlink(cur)
			if err != nil {
				return err
			}
			cur = filepath.Dir(cur)
			if filepath.IsAbs(target) {
				cur = "/"
			}
			parts = append(strings.Split(target, "/"), parts...)
			continue
		}
		if fi.Mode().Perm()&022 != 0 {
			return errors.New("writable system tool path")
		}
		if len(parts) == 0 && fi.Mode().IsRegular() && fi.Mode().Perm()&0111 != 0 {
			return nil
		}
		if !fi.IsDir() {
			break
		}
	}
	return errors.New("system tool is not an executable file")
}

type toolLaunch struct {
	identity guestapi.Identity
	home     string
	argv     []string
	env      map[string]string
}

// Both the local descriptor transport and the HTTP API use the same policy,
// immutable executable and credential checks. Never inherit the caller's env.
func prepareSystemTool(cfg guestapi.Config, id string, args []string) (toolLaunch, error) {
	var launch toolLaunch
	h, ok := cfg.ToolHomes[id]
	if !ok || cfg.ToolSubject == nil {
		return launch, errToolDenied
	}
	_, allowed, err := guestapi.ResolveToolRoles(guestapi.ToolPolicyDir, *cfg.ToolSubject, false)
	if err != nil || !allowed.Allows(h) {
		return launch, errToolDenied
	}
	if err := validateToolArgs(compiledTool{spec: guestapi.Tool{ID: id, PassThroughArgs: true}}, args); err != nil {
		return launch, err
	}
	path, err := systemToolExecutable(id)
	if err != nil {
		return launch, err
	}
	launch.home = filepath.Join(guestapi.CredentialRoot, h.Name)
	if err := validateCredentialHome(launch.home, h); err != nil {
		return launch, err
	}
	launch.identity = guestapi.Identity{UID: h.UID, GID: h.UID}
	launch.argv = append([]string{path}, args...)
	launch.env = map[string]string{"PATH": systemToolPath, "USER": "celltool", "LOGNAME": "celltool"}
	return launch, nil
}

func auditTool(sub *guestapi.ToolSubject, id, source string, start time.Time, code *int) {
	if sub == nil || !guestapi.ValidToolName(id) {
		return
	}
	decision := "deny"
	var status any
	if code != nil {
		decision = "allow"
		status = *code
	}
	slog.Info("tool invocation", "boxId", sub.BoxID, "clientId", sub.ClientID, "roles", sub.Roles, "tool", id, "source", source, "decision", decision, "exitCode", status, "durationMs", time.Since(start).Milliseconds())
}
