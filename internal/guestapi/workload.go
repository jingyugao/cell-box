package guestapi

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

const WorkloadReadyFileEnv = "CELLBOX_WORKLOAD_READY_FILE"
const WorkloadSwitchPath = "/v1/workload-switch"

var workloadRequestID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$`)

// WorkloadSelection is published as a digest and, for a protocol commit, its
// generation. An initial pin or a selector from an older server has no generation.
type WorkloadSelection struct {
	Revision   string
	Generation int64
}

func (s WorkloadSelection) String() string {
	if s.Generation == 0 {
		return s.Revision + "\n"
	}
	return fmt.Sprintf("%s\n%d\n", s.Revision, s.Generation)
}

func ParseWorkloadSelection(raw string) (WorkloadSelection, error) {
	revision, generation, hasGeneration := strings.Cut(strings.TrimSpace(raw), "\n")
	selection := WorkloadSelection{Revision: revision}
	if !ValidReleaseDigest(revision) {
		return selection, fmt.Errorf("invalid workload revision")
	}
	if hasGeneration {
		var err error
		selection.Generation, err = strconv.ParseInt(generation, 10, 64)
		if err != nil || selection.Generation <= 0 {
			return selection, fmt.Errorf("invalid workload selector generation")
		}
	}
	return selection, nil
}

type WorkloadSwitch struct {
	RequestID      string `json:"requestId"`
	Generation     int64  `json:"generation"`
	Revision       string `json:"revision"`
	ActiveRevision string `json:"activeRevision"`
}

func (r WorkloadSwitch) Valid() bool {
	return r.Generation > 0 && workloadRequestID.MatchString(r.RequestID) &&
		ValidReleaseDigest(r.Revision) && ValidReleaseDigest(r.ActiveRevision)
}

type WorkloadReconcile struct {
	WorkloadSwitch
	Commit bool `json:"commit"`
}

type WorkloadResult struct {
	WorkloadSwitch
	State                 string `json:"state"`
	Error                 string `json:"error,omitempty"`
	RollbackError         string `json:"rollbackError,omitempty"`
	PreviousRollbackError string `json:"previousRollbackError,omitempty"`
	Restored              bool   `json:"restored,omitempty"`
	Settled               bool   `json:"settled,omitempty"`
	Committed             bool   `json:"committed,omitempty"`
	Interrupted           bool   `json:"interrupted,omitempty"`
	Idle                  bool   `json:"idle,omitempty"`
}
