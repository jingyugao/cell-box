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
