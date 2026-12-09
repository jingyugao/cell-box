package service

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
)

func (s *Service) updateWorkload(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Revision         string  `json:"revision"`
		ExpectedRevision *string `json:"expectedRevision"`
		RequestID        string  `json:"requestId"`
	}
	if err := decodeOptionalLimit(w, r, &input, 4096); err != nil {
		fail(w, err)
		return
	}
	if input.ExpectedRevision != nil || input.RequestID != "" {
		s.switchWorkload(w, r, input.Revision, input.ExpectedRevision, input.RequestID)
		return
	}
	unlock := s.workloads.lock(r.PathValue("id"))
	defer unlock()
	// A running exec or an open conversation does not prevent a workload switch.
	b, release, err := s.beginIOWithPolicy(clientID(r), r.PathValue("id"), true)
	if err != nil {
		fail(w, err)
		return
	}
	defer release()
	status, err := loadWorkload(r.Context(), s.store.db, b)
	if err != nil {
		fail(w, err)
		return
	}
	if status.State == "switching" || status.State == "rolling_back" {
		fail(w, apiError("CONFLICT", "Workload operation is in progress"))
		return
	}
	if b.Profile.Guest.Env[guestapi.WorkloadReleasesEnv] == "" {
		fail(w, apiError("UNSUPPORTED_CAPABILITY", "Box profile does not configure mounted workload releases"))
		return
	}
	if pinned := b.Box.HarnessRevision; pinned != "" && pinned != input.Revision {
		fail(w, apiError("CONFLICT", "This Box pins a Harness revision. Create a Box from the target template revision to change it."))
		return
	}
	body, _ := json.Marshal(struct {
		Revision string `json:"revision"`
	}{input.Revision})
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	res, err := s.guestRequest(ctx, b, "PUT", "/v1/workload", bytes.NewReader(body))
	if err != nil {
		fail(w, err)
		return
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		fail(w, apiError("UNSUPPORTED_CAPABILITY", "This Guest does not support mounted workload upgrades"))
		return
	}
	if err := guestSuccess(res); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
