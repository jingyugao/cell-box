package service

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/catalog"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

func (s *Service) finalizeImageProfile(ctx context.Context, client string, in catalog.BuildInput, result catalog.BuildResult) (catalog.FinalizedProfile, error) {
	var p Profile
	if err := json.Unmarshal(in.Profile.Snapshot, &p); err != nil {
		return catalog.FinalizedProfile{}, err
	}
	p = applyImageConfiguration(p, result.Image, result.Command, result.WorkingDir, result.Env)
	if in.HarnessRevision != "" || in.HarnessImage != "" {
		if !profileCapabilities(p).WorkloadReleases {
			return catalog.FinalizedProfile{}, errors.New("Harness requires a workload release directory mounted in the resolved profile")
		}
		revision := in.HarnessRevision
		if in.HarnessImage != "" {
			ref, err := s.harnessReference(p, in.HarnessImage)
			if err != nil {
				return catalog.FinalizedProfile{}, err
			}
			release, err := s.installHarness(ctx, client, p, ref)
			if err != nil {
				return catalog.FinalizedProfile{}, err
			}
			revision = release.HarnessRevision
		}
		p.Guest.HarnessRevision = revision
		p.Guest.WorkloadHotSwitch = p.WorkloadHotSwitch
		p.Guest.Command = []string{guestapi.Binary, "mounted-workload"}
	}
	snapshot, err := json.Marshal(p)
	return catalog.FinalizedProfile{Snapshot: snapshot, HarnessRevision: p.Guest.HarnessRevision}, err
}

func applyImageConfiguration(profile Profile, imageRef string, command []string, commandDir string, imageEnv map[string]string) Profile {
	data, err := json.Marshal(profile)
	if err != nil {
		return Profile{}
	}
	var out Profile
	if json.Unmarshal(data, &out) != nil {
		return Profile{}
	}
	out.Image = imageRef
	out.Guest.Command = append([]string(nil), command...)
	out.Guest.CommandDir = commandDir
	out.Guest.Env = maps.Clone(imageEnv)
	delete(out.Guest.Env, guestapi.WorkloadReleasesEnv)
	delete(out.Guest.Env, guestapi.PlatformReleasesEnv)
	delete(out.Guest.Env, guestapi.GuestUpdateKeyEnv)
	delete(out.Guest.Env, guestapi.ReleaseToolsEnv)
	delete(out.Guest.Env, guestapi.WorkloadSetupEnv)
	if out.Guest.Env == nil {
		out.Guest.Env = map[string]string{}
	}
	if out.AutoTrustImportedImages {
		for _, images := range []*[]string{&out.TrustedToolImages, &out.MountedToolRuntimeImages, &out.DebugHomeImages} {
			if !slices.Contains(*images, imageRef) {
				*images = append(*images, imageRef)
			}
		}
	}
	if !slices.Contains(out.TrustedToolImages, imageRef) {
		out.Guest.Tools = nil
		out.Guest.CredentialSources = nil
		out.SharedReadOnlyHostPath = ""
		out.HarnessHostPath = ""
	}
	out.DebugReadOnlyHostPath = ""
	if !profileCapabilities(out).MountedDebugHome {
		out.DebugReadWriteHostPath = ""
	}
	for key, value := range profile.Guest.Env {
		if out.SharedReadOnlyHostPath == "" && (key == guestapi.GuestUpdateKeyEnv || key == guestapi.ReleaseToolsEnv || key == guestapi.WorkloadSetupEnv) {
			continue
		}
		if out.SharedReadOnlyHostPath == "" && (value == api.SharedMountPath || strings.HasPrefix(value, api.SharedMountPath+"/")) {
			continue
		}
		out.Guest.Env[key] = value
	}
	return out
}

type imageUsage struct {
	Deletable      bool     `json:"deletable"`
	Blockers       []string `json:"blockers"`
	ManifestShared bool     `json:"manifestShared"`
}

// preparedImageIdentity returns the repository and digest that remote.Delete
// would address. Invalid or non-digest references never qualify for deletion.
