// Package netns configures links in existing Linux network namespaces.
package netns

import (
	"context"
	"fmt"
	"net/netip"
	"os/exec"
	"regexp"
	"strings"
)

// IPv4Link describes a stable interface and address to reapply before restore.
// Gateway is optional. The caller owns the namespace and interface.
type IPv4Link struct {
	Namespace string
	Device    string
	Address   netip.Prefix
	Gateway   netip.Addr
}

var name = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func (l IPv4Link) Validate() error {
	if !name.MatchString(l.Namespace) || !name.MatchString(l.Device) || len(l.Device) > 15 {
		return fmt.Errorf("invalid network namespace or interface")
	}
	if !l.Address.IsValid() || !l.Address.Addr().Is4() || (l.Gateway.IsValid() && !l.Gateway.Is4()) {
		return fmt.Errorf("network interface requires an IPv4 prefix and an optional IPv4 gateway")
	}
	return nil
}

// Configure repopulates the address and route that runsc consumes when it
// initializes netstack. Repeated calls are safe on the same existing link.
func (l IPv4Link) Configure(ctx context.Context) error {
	if err := l.Validate(); err != nil {
		return err
	}
	commands := [][]string{
		{"link", "set", "lo", "up"},
		{"addr", "replace", l.Address.String(), "dev", l.Device},
		{"link", "set", l.Device, "up"},
	}
	if l.Gateway.IsValid() {
		commands = append(commands, []string{"route", "replace", "default", "via", l.Gateway.String(), "dev", l.Device})
	}
	for _, command := range commands {
		args := append([]string{"-n", l.Namespace}, command...)
		if out, err := exec.CommandContext(ctx, "ip", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("ip %s: %w: %.2000s", strings.Join(args, " "), err, out)
		}
	}
	return nil
}
