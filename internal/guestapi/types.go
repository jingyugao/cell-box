// Package guestapi defines the internal protocol to a Cellbox guest.
package guestapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"time"
)

const ExecStreamPath = "/v1/exec/stream"
const ExecEnvHeader = "X-Cellbox-Exec-Env"

const Port = 40000
const Binary = "/opt/cellbox/bin/cellbox-container-agent"
const MaxCredentialBytes = 1 << 20
const MaxCredentialBatchBytes = 2 << 20

const InstanceIDEnv = "CELLBOX_INSTANCE_ID"
const BoxIDEnv = "CELLBOX_BOX_ID"
const BoxIDHeader = "X-Cellbox-Box-ID"
const InstanceIDHeader = "X-Cellbox-Instance-ID"
const InstanceMismatchHeader = "X-Cellbox-Instance-Mismatch"

// InstanceUnboundHeader marks a 409 from a Guest that has no identity yet (a
// fresh process). The caller binds it with POST /v1/identity and retries.
const InstanceUnboundHeader = "X-Cellbox-Instance-Unbound"

// IdentityRequest binds a Guest to one Box. The Guest keeps the identity in
// memory, so a checkpoint carries it and a restored Guest answers as the same Box.
type IdentityRequest struct {
	InstanceID string `json:"instanceId"`
}

type CredentialBatch struct {
	Slots map[string][]byte `json:"slots"`
}

var credentialSlotPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,63}$`)

func (b CredentialBatch) Validate() error {
	if len(b.Slots) == 0 || len(b.Slots) > 32 {
		return fmt.Errorf("credential batch requires 1..32 slots")
	}
	total := 0
	for slot, data := range b.Slots {
		if !credentialSlotPattern.MatchString(slot) || len(data) == 0 || len(data) > MaxCredentialBytes {
			return fmt.Errorf("invalid credential slot or size")
		}
		total += len(data)
	}
	if total > MaxCredentialBatchBytes {
		return fmt.Errorf("credential batch exceeds 2 MiB")
	}
	return nil
}

type Identity struct {
	UID uint32 `json:"uid"`
	GID uint32 `json:"gid"`
}

type Tool struct {
	ID         string   `json:"id"`
	Executable string   `json:"executable"`
	Args       []string `json:"args"`
	// Each supplied argument must match its corresponding full regular expression.
	InputPatterns []string `json:"inputPatterns,omitempty"`
	// PassThroughArgs accepts a variable number of caller arguments without
	// patterns. It cannot be combined with InputPatterns.
	PassThroughArgs bool `json:"passThroughArgs,omitempty"`
	// Values are private credential slot names, not caller-selected paths.
	CredentialEnv map[string]string `json:"credentialEnv,omitempty"`
	WorkspaceRead bool              `json:"workspaceRead,omitempty"`
	// WorkspaceWrite admits a debug tool to write the agent workspace. The
	// supervisor repairs ownership before the tool result is returned.
	WorkspaceWrite bool `json:"workspaceWrite,omitempty"`
}

type Config struct {
	// ToolHomes is resolved by the server, never supplied by a Box caller.
	ToolSubject *ToolSubject              `json:"toolSubject,omitempty"`
	ToolHomes   map[string]CredentialHome `json:"toolHomes,omitempty"`

	Workspace  string            `json:"workspace"`
	Agent      Identity          `json:"agent"`
	Debug      Identity          `json:"debug"`
	DebugHome  string            `json:"debugHome,omitempty"`
	Command    []string          `json:"command,omitempty"`
	CommandDir string            `json:"commandDir,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Tools      []Tool            `json:"tools,omitempty"`
	// HarnessRevision is the initial template pin. Hot-switch profiles can select
	// a control-plane-published active revision independently.
	HarnessRevision   string `json:"harnessRevision,omitempty"`
	WorkloadHotSwitch bool   `json:"workloadHotSwitch,omitempty"`

	// CredentialSources maps slots to trusted files. {boxId} is resolved only
	// after the control plane binds this guest, including warm guests.
	CredentialSources map[string]string `json:"credentialSources,omitempty"`
}

// Decode defaults before applying supplied fields so an explicit debug UID/GID
// of zero remains root, while an omitted debug identity remains non-root.
func (c *Config) UnmarshalJSON(data []byte) error {
	type plain Config
	next := plain(DefaultConfig())
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&next); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("guest configuration must contain one JSON object")
	}
	*c = Config(next)
	return nil
}

func DefaultConfig() Config {
	return Config{Workspace: "/workspace", Agent: Identity{UID: 11000, GID: 11000}, Debug: Identity{UID: 11001, GID: 11001}}
}

type ExecRequest struct {
	Argv      []string          `json:"argv"`
	Cwd       string            `json:"cwd,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	TimeoutMS int64             `json:"timeoutMs,omitempty"`
}

type ExecResult struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exitCode"`
	Truncated bool   `json:"truncated,omitempty"`
}

type FileEntry struct {
	Name      string `json:"name"`
	Directory bool   `json:"directory"`
	Size      int64  `json:"size"`
}

type ToolRequest struct {
	Args []string `json:"args,omitempty"`
	// TimeoutMS is the caller's execution deadline. Zero leaves execution bounded by cancellation only.
	TimeoutMS int64 `json:"timeoutMs,omitempty"`
}

func (r ToolRequest) Timeout() (time.Duration, error) {
	if r.TimeoutMS < 0 || r.TimeoutMS > (1<<63-1)/int64(time.Millisecond) {
		return 0, fmt.Errorf("invalid timeoutMs")
	}
	return time.Duration(r.TimeoutMS) * time.Millisecond, nil
}
