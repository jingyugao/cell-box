package v1alpha1

import (
	"path"
	"regexp"
	"strings"
)

const GuestBinaryMountPath = "/opt/cellbox/bin/cellbox-container-agent"

var guestBinaryPath = regexp.MustCompile(`/guest-bootstrap/[a-f0-9]{64}/cellbox-container-agent$`)

func ValidGuestBinaryHostPath(value string) bool {
	return len(value) <= 4096 && path.IsAbs(value) && path.Clean(value) == value &&
		!strings.ContainsAny(value, "\x00\r\n") && guestBinaryPath.MatchString(value)
}

// ValidHarnessMount keeps the optional publisher tree outside the writable management tree.
func ValidHarnessMount(shared, harness string) bool {
	if harness == "" {
		return true
	}
	return shared != "" && harness != "/" && path.IsAbs(harness) && path.Clean(harness) == harness &&
		len(harness) <= 4096 && !strings.ContainsAny(harness, "\x00\r\n") &&
		harness != shared && !strings.HasPrefix(harness, shared+"/") && !strings.HasPrefix(shared, harness+"/")
}

// WorkloadSelectorMountConflict prevents another mount from hiding any part of the selector.
func WorkloadSelectorMountConflict(destination string) bool {
	return destination == WorkloadSelectorMountPath || strings.HasPrefix(destination, WorkloadSelectorMountPath+"/") || strings.HasPrefix(WorkloadSelectorMountPath, destination+"/")
}
