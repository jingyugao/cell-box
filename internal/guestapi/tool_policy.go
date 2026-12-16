// SPDX-License-Identifier: Apache-2.0

package guestapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
)

const ToolPolicyDir = "/run/cellbox/tool-policy"

// ToolSubject is pinned by the server. ClientID is a namespace, not authentication.
type ToolSubject struct {
	ClientID   string   `json:"clientId"`
	BoxID      string   `json:"boxId"`
	RevisionID string   `json:"revisionId"`
	Roles      []string `json:"roles"`
}

type toolBinding struct {
	ToolSubject
	DefaultRole string `json:"defaultRole,omitempty"`
}

type toolPolicy struct {
	ReadOnly []string `json:"readOnly,omitempty"`
	Roles    map[string]struct {
		Tools []string `json:"tools"`
	} `json:"roles"`
	Bindings []toolBinding `json:"bindings"`
}

var policyName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$")
var policyBox = regexp.MustCompile("^[a-z0-9]([-a-z0-9]{0,53}[a-z0-9])?$")

func (p toolPolicy) validate() error {
	for _, tool := range p.ReadOnly {
		if !ValidToolName(tool) {
			return fmt.Errorf("invalid read-only tool %q", tool)
		}
	}
	for id, r := range p.Roles {
		if !policyName.MatchString(id) {
			return fmt.Errorf("invalid role %q", id)
		}
		for _, tool := range r.Tools {
			if !ValidToolName(tool) {
				return fmt.Errorf("invalid tool in role %q", id)
			}
		}
	}
	seen := map[[3]string]bool{}
	for _, b := range p.Bindings {
		key := [3]string{b.ClientID, b.BoxID, b.RevisionID}
		if seen[key] || !policyName.MatchString(b.ClientID) || !policyBox.MatchString(b.BoxID) || !policyName.MatchString(b.RevisionID) ||
			(b.DefaultRole != "" && !slices.Contains(b.Roles, b.DefaultRole)) {
			return errors.New("invalid or duplicate tool role binding")
		}
		seen[key] = true
		for _, role := range b.Roles {
			if _, ok := p.Roles[role]; !ok {
				return errors.New("unknown role in tool binding")
			}
		}
	}
	return nil
}

// ToolGrants maps authorized command names to the allowed mount mode.
type ToolGrants map[string]bool

func (g ToolGrants) Allows(h CredentialHome) bool {
	writable, ok := g[h.Name]
	return ok && writable == h.Writable
}

// ResolveToolRoles reads one complete policy snapshot. Mount the directory so
// atomic replacement of policy.json is visible to already running Guests.
// Admission rejects unbound roles. Later checks ignore revoked roles and never
// apply a new default to an existing Box.
func ResolveToolRoles(dir string, subject ToolSubject, admission bool) ([]string, ToolGrants, error) {
	f, err := os.Open(filepath.Join(dir, "policy.json"))
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > 1<<20 || st.Mode().Perm()&022 != 0 {
		return nil, nil, errors.New("invalid tool policy file")
	}
	var p toolPolicy
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err := d.Decode(&p); err != nil {
		return nil, nil, err
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, nil, errors.New("trailing tool policy data")
	}
	if err := p.validate(); err != nil {
		return nil, nil, err
	}
	var binding toolBinding
	for _, b := range p.Bindings {
		if b.ClientID == subject.ClientID && b.BoxID == subject.BoxID && b.RevisionID == subject.RevisionID {
			binding = b
			break
		}
	}
	requested := subject.Roles
	if admission && requested == nil && binding.DefaultRole != "" {
		requested = []string{binding.DefaultRole}
	}
	var roles []string
	grants := ToolGrants{}
	for _, id := range requested {
		if !slices.Contains(binding.Roles, id) {
			if admission {
				return nil, nil, errors.New("tool role not granted")
			}
			continue
		}
		roles = append(roles, id)
	}
	slices.Sort(roles)
	roles = slices.Compact(roles)
	for _, id := range roles {
		for _, tool := range p.Roles[id].Tools {
			grants[tool] = !slices.Contains(p.ReadOnly, tool)
		}
	}
	return roles, grants, nil
}
