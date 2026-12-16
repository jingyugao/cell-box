// SPDX-License-Identifier: Apache-2.0

package service

import (
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"github.com/jingyugao/cell-box/internal/guestapi"
	"github.com/jingyugao/cell-box/internal/node"
)

func (s *Service) toolPolicyDir(p Profile) string {
	return filepath.Join(selectorBase(s.config, p), "tool-policy")
}

func trustedToolProfile(p Profile) bool {
	return p.Provider == "resumable-k8s-pod" && !p.AutoTrustImportedImages && slices.Contains(p.TrustedToolImages, p.Image) && p.Guest.Env[guestapi.ReleaseToolsEnv] == ""
}

func (s *Service) admitToolRoles(b *boxRecord, requested []string) error {
	p := &b.Profile
	g := &p.Guest
	if p.Provider != "resumable-k8s-pod" || requested != nil && len(requested) == 0 {
		if len(requested) > 0 {
			return apiError("FORBIDDEN", "System tools require a Kubernetes profile")
		}
		return nil
	}
	subject := guestapi.ToolSubject{ClientID: b.ClientID, BoxID: b.Box.ID, RevisionID: b.Box.RevisionID, Roles: requested}
	roles, grants, err := guestapi.ResolveToolRoles(s.toolPolicyDir(*p), subject, true)
	if os.IsNotExist(err) && len(requested) == 0 {
		return nil
	}
	if err != nil {
		return apiError("FORBIDDEN", "Tool policy unavailable or role not granted")
	}
	b.Box.Roles = roles
	if len(grants) == 0 {
		return nil
	}
	if !trustedToolProfile(*p) || g.Debug.UID == 0 || g.Debug.GID == 0 {
		return apiError("FORBIDDEN", "System tools require an explicitly trusted Kubernetes image and non-root debug")
	}
	for _, t := range g.Tools {
		if _, ok := grants[t.ID]; ok {
			return apiError("FORBIDDEN", "System tool conflicts with a configured launcher")
		}
	}
	reserved := map[uint32]bool{}
	reserve := func(c guestapi.Config) {
		for _, id := range []uint32{c.Agent.UID, c.Agent.GID, c.Debug.UID, c.Debug.GID} {
			reserved[id] = true
		}
	}
	reserve(*g)
	for _, profile := range s.config.Profiles {
		reserve(profile.Guest)
	}
	homes, err := node.PrepareToolHomes(selectorBase(s.config, *p), grants, reserved)
	if err != nil {
		slog.Error("cannot prepare tool homes", "box", b.Box.ID, "error", err)
		return apiError("RUNTIME_ERROR", "Cannot prepare system tool directories")
	}
	subject.Roles = roles
	g.ToolSubject = &subject
	g.ToolHomes = homes
	for id := range homes {
		b.Box.SystemTools = append(b.Box.SystemTools, id)
	}
	slices.Sort(b.Box.SystemTools)
	if err := g.ValidateToolHomes(); err != nil {
		return apiError("FORBIDDEN", err.Error())
	}
	b.Box.Capabilities = profileCapabilities(*p)
	return nil
}

// A resumed Box may reuse only its originally admitted mounts.
func (s *Service) checkCredentialHomes(b boxRecord) error {
	g := b.Profile.Guest
	if len(g.ToolHomes) == 0 {
		return nil
	}
	sub := g.ToolSubject
	if sub == nil || sub.ClientID != b.ClientID || sub.BoxID != b.Box.ID || sub.RevisionID != b.Box.RevisionID || !trustedToolProfile(b.Profile) {
		return apiError("FORBIDDEN", "Invalid tool binding")
	}
	_, grants, err := guestapi.ResolveToolRoles(s.toolPolicyDir(b.Profile), *sub, false)
	for _, h := range g.ToolHomes {
		if err != nil || !grants.Allows(h) {
			return apiError("FORBIDDEN", "Tool grants changed, recreate the Box")
		}
	}
	return nil
}
