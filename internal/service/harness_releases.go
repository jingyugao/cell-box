package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"github.com/jingyugao/cell-box/internal/harness"
	"github.com/jingyugao/cell-box/internal/image"
)

const harnessReleaseKind = "harness-releases"

type harnessTemplateReference struct {
	TemplateID   string `json:"templateId"`
	TemplateName string `json:"templateName"`
	RevisionID   string `json:"revisionId"`
	Version      string `json:"version"`
	Status       string `json:"status"`
}

type harnessRelease struct {
	Image           string                     `json:"image"`
	HarnessRevision string                     `json:"harnessRevision"`
	ProfileID       string                     `json:"profileId"`
	ImportedAt      time.Time                  `json:"importedAt"`
	Templates       []harnessTemplateReference `json:"templates"`
}

func (s *Service) harnessReference(profile Profile, raw string) (name.Digest, error) {
	ref, err := image.ParseRegistryDigest(raw, s.config.ImageBuild.InsecureRegistry)
	if err != nil {
		return name.Digest{}, apiError("INVALID_REQUEST", "Harness image must use repository@sha256:digest")
	}
	if profile.HarnessRepository == "" || !profileCapabilities(profile).WorkloadReleases {
		return name.Digest{}, apiError("UNSUPPORTED_CAPABILITY", "Harness image imports are not configured on this profile")
	}
	if ref.Context().Name() != profile.HarnessRepository {
		return name.Digest{}, apiError("FORBIDDEN", "Harness image is outside the profile's trusted harnessRepository")
	}
	return ref, nil
}

func (s *Service) installHarness(ctx context.Context, client string, profile Profile, ref name.Digest) (harnessRelease, error) {
	var release harnessRelease
	relative, ok := strings.CutPrefix(profile.Guest.Env[guestapi.WorkloadReleasesEnv], api.SharedMountPath+"/")
	if !ok {
		return release, apiError("INVALID_REQUEST", "Harness release directory must be within the profile's shared mount")
	}
	shared := profile.SharedReadOnlyHostPath
	if profile.HarnessHostPath != "" {
		shared, relative = filepath.Dir(profile.HarnessHostPath), filepath.Base(profile.HarnessHostPath)
	}
	revision, err := harness.Pull(ctx, ref, s.config.ImageBuild.InsecureRegistry, shared, relative)
	if err != nil {
		return release, apiError("HARNESS_IMPORT_FAILED", err.Error())
	}
	release = harnessRelease{Image: ref.Name(), HarnessRevision: revision, ProfileID: profile.ID, ImportedAt: time.Now().UTC(), Templates: []harnessTemplateReference{}}
	key := sha256.Sum256([]byte(client + "\x00" + profile.ID + "\x00" + ref.Name()))
	id := fmt.Sprintf("%x", key)
	err = s.store.Write(ctx, func(tx *storeTx) error {
		existing, err := readRecord[harnessRelease](tx.ctx, tx.tx, harnessReleaseKind, id)
		if err == nil {
			release.ImportedAt = existing.ImportedAt
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		return tx.put(harnessReleaseKind, id, client, "", release)
	})
	return release, err
}

func (s *Service) registerHarnessReleases(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/harness-releases", s.listHarnessReleases)
	mux.HandleFunc("POST /v1/harness-releases", s.importHarnessRelease)
}

func (s *Service) importHarnessRelease(w http.ResponseWriter, r *http.Request) {
	var input struct {
		ProfileID string `json:"profileId"`
		Image     string `json:"image"`
	}
	if err := decodeLimit(w, r, &input, 4096); err != nil {
		fail(w, err)
		return
	}
	client := clientID(r)
	profile, err := s.profile(client, input.ProfileID)
	if err != nil {
		fail(w, err)
		return
	}
	ref, err := s.harnessReference(profile, input.Image)
	if err != nil {
		fail(w, err)
		return
	}
	op, err := s.prepareOperationContext(r.Context(), client, "harness-import", "", func(_ *storeTx, op *Operation) error {
		op.TargetID = ref.Name()
		return nil
	})
	if err != nil {
		fail(w, err)
		return
	}
	s.launch(op, func(ctx context.Context) (map[string]string, error) {
		release, err := s.installHarness(ctx, client, profile, ref)
		return map[string]string{"image": ref.Name(), "harnessRevision": release.HarnessRevision, "profileId": profile.ID}, err
	})
	writeJSON(w, http.StatusAccepted, op)
}

func (s *Service) listHarnessReleases(w http.ResponseWriter, r *http.Request) {
	client := clientID(r)
	profile, err := s.profile(client, r.URL.Query().Get("profileId"))
	if err != nil {
		fail(w, err)
		return
	}
	releases, err := listRecords[harnessRelease](r.Context(), s.store.db, harnessReleaseKind,
		"AND client_id=? AND json_extract(record,'$.profileId')=?", client, profile.ID)
	if err != nil {
		fail(w, err)
		return
	}
	revisions, err := s.catalog.ClientRuntimeRevisions(r.Context(), client)
	if err != nil {
		fail(w, err)
		return
	}
	references := make(map[string][]harnessTemplateReference)
	for _, record := range revisions {
		revision := record.Revision
		if revision.ProfileID == profile.ID && revision.HarnessRevision != "" {
			references[revision.HarnessRevision] = append(references[revision.HarnessRevision], harnessTemplateReference{
				TemplateID: revision.TemplateID, TemplateName: revision.TemplateName, RevisionID: revision.ID,
				Version: revision.Version, Status: revision.Status,
			})
		}
	}
	for i := range releases {
		if refs := references[releases[i].HarnessRevision]; len(refs) > 0 {
			releases[i].Templates = refs
		}
	}
	slices.SortFunc(releases, func(a, b harnessRelease) int { return b.ImportedAt.Compare(a.ImportedAt) })
	writeJSON(w, http.StatusOK, map[string]any{"profileId": profile.ID, "repository": profile.HarnessRepository, "releases": releases})
}
