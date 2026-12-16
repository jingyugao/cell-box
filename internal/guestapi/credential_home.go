// SPDX-License-Identifier: Apache-2.0

package guestapi

import (
	"fmt"
	"regexp"
	"sort"
)

const CredentialRoot = "/run/cellbox/credentials"
const MinToolUID = 20000
const MaxToolUID = 59999

// CredentialHome is an assigned directory name, never a host path.
// Use a dedicated numeric UID and matching GID per credential.
type CredentialHome struct {
	Name     string `json:"name"`
	UID      uint32 `json:"uid"`
	Writable bool   `json:"writable,omitempty"`
}

var toolName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}$")

func ValidToolName(name string) bool { return toolName.MatchString(name) }

func (h CredentialHome) Valid() bool {
	return ValidToolName(h.Name) && h.UID >= MinToolUID && h.UID <= MaxToolUID
}

// Validate at each trust boundary. A credential tool cannot inherit the
// regular debug HOME, credential slots or agent-controlled workspace.
func (c Config) ValidateToolHomes() error {
	if len(c.ToolHomes) == 0 {
		return nil
	}
	if c.ToolSubject == nil || len(c.ToolSubject.Roles) == 0 {
		return fmt.Errorf("missing tool role binding")
	}
	if c.Debug.UID == 0 || c.Debug.GID == 0 {
		return fmt.Errorf("credential homes require non-root debug")
	}
	for _, t := range c.Tools {
		if _, exists := c.ToolHomes[t.ID]; exists {
			return fmt.Errorf("system tool %q conflicts with a configured launcher", t.ID)
		}
	}
	seen := map[uint32]bool{}
	for id, h := range c.ToolHomes {
		if !h.Valid() || id != h.Name || seen[h.UID] || h.UID == c.Agent.UID || h.UID == c.Agent.GID || h.UID == c.Debug.UID || h.UID == c.Debug.GID {
			return fmt.Errorf("invalid credential identity for tool %q", id)
		}
		seen[h.UID] = true
	}
	return nil
}

// The immutable Guest arguments are part of both runtime and warm fingerprints.
// Never accept a second, independently supplied list of host directories.
func CredentialMounts(args []string) ([]CredentialHome, error) {
	for i, arg := range args {
		if arg != "--config-base64" {
			continue
		}
		if i+1 == len(args) {
			return nil, fmt.Errorf("missing Guest configuration")
		}
		c, err := decodeInstanceConfig(args[i+1])
		if err != nil {
			return nil, err
		}
		if err = c.ValidateToolHomes(); err != nil {
			return nil, err
		}
		var homes []CredentialHome
		for _, h := range c.ToolHomes {
			homes = append(homes, h)
		}
		sort.Slice(homes, func(i, j int) bool { return homes[i].Name < homes[j].Name })
		return homes, nil
	}
	return nil, nil
}
