// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
)

//go:embed skills/cellbox-tools/SKILL.md
var toolSkill []byte

const skillDir = "/run/cellbox/cellbox-tools"
const toolCLI = "/run/cellbox/cb"

// Publish the bundled skill outside persistent HOME. Only the Agent UID
// creates links inside HOME, which may contain files from another Box.
func InstallToolSkill(self string, id guestapi.Identity) error {
	if err := ensureDir(skillDir, 0, 0, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(skillDir, ".skill-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(toolSkill)
	if err = errors.Join(err, f.Chmod(0644), f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(skillDir, "SKILL.md")); err != nil {
		return err
	}
	if err = os.Symlink(self, toolCLI); err != nil {
		if target, e := os.Readlink(toolCLI); e != nil || target != self {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, self, "__link-tool-skill")
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: id.UID, Gid: id.GID}}
	cmd.Env = []string{"HOME=/home/agent"}
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func LinkToolSkill() error {
	if os.Geteuid() == 0 {
		return errors.New("tool skill links require the agent user")
	}
	home, err := os.OpenRoot("/home/agent")
	if err != nil {
		return err
	}
	defer home.Close()
	for link, target := range map[string]string{
		".agents/skills/cellbox-tools": skillDir,
		".claude/skills/cellbox-tools": skillDir,
		".local/bin/cb":                toolCLI,
	} {
		err := home.MkdirAll(filepath.Dir(link), 0700)
		if err == nil {
			err = home.Symlink(target, link)
		}
		if err != nil && !os.IsExist(err) {
			slog.Warn("cannot link Cellbox tool skill", "path", link, "error", err)
		}
	}
	return nil
}
