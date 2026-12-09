package guestapi

import "regexp"

const WorkloadReadyFileEnv = "CELLBOX_WORKLOAD_READY_FILE"
const WorkloadSwitchPath = "/v1/workload-switch"

var workloadRequestID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$`)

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
	State         string `json:"state"`
	Error         string `json:"error,omitempty"`
	RollbackError string `json:"rollbackError,omitempty"`
	Restored      bool   `json:"restored,omitempty"`
	Settled       bool   `json:"settled,omitempty"`
}
