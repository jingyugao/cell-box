// Package agentconfig defines the manifest packaged with an Agent release.
package agentconfig

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"strings"

	strictjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml/goyaml.v3"
)

type Manifest struct {
	APIVersion string   `json:"apiVersion" yaml:"apiVersion"`
	Kind       string   `json:"kind" yaml:"kind"`
	Metadata   Metadata `json:"metadata" yaml:"metadata"`
	Spec       Spec     `json:"spec" yaml:"spec"`
}

type Metadata struct {
	Name string `json:"name" yaml:"name"`
}

type Spec struct {
	Cmd    []string `json:"cmd,omitempty" yaml:"cmd,omitempty"`
	Agents Agents   `json:"agents" yaml:"agents"`
}

type Agents struct {
	Codex      *CodexConfig      `json:"codex,omitempty" yaml:"codex,omitempty"`
	ClaudeCode *ClaudeCodeConfig `json:"claudeCode,omitempty" yaml:"claudeCode,omitempty"`
}

type CodexConfig struct {
	Port  *int       `json:"port,omitempty" yaml:"port,omitempty"`
	Hooks CodexHooks `json:"hooks" yaml:"hooks"`
}

type CodexHooks struct {
	SessionStart []Hook `json:"sessionStart,omitempty" yaml:"sessionStart,omitempty"`
	Stop         []Hook `json:"stop,omitempty" yaml:"stop,omitempty"`
	SessionEnd   []Hook `json:"sessionEnd,omitempty" yaml:"sessionEnd,omitempty"`
}

const maxSessionEndTimeoutSeconds = 3

func (h *CodexHooks) UnmarshalJSON(data []byte) error {
	// SessionEnd defaults to its event-specific cap. The other events use
	// the ordinary Hook decoder and its five-second default.
	type fields CodexHooks
	var wire struct {
		fields
		SessionEnd []json.RawMessage `json:"sessionEnd"`
	}
	if err := decodeStrict(data, &wire); err != nil {
		return err
	}
	hooks := CodexHooks(wire.fields)
	if wire.SessionEnd != nil {
		hooks.SessionEnd = make([]Hook, len(wire.SessionEnd))
		for i, raw := range wire.SessionEnd {
			if err := hooks.SessionEnd[i].decode(raw, maxSessionEndTimeoutSeconds); err != nil {
				return fmt.Errorf("sessionEnd[%d]: %w", i, err)
			}
		}
	}
	*h = hooks
	return nil
}

type ClaudeCodeConfig struct {
	Port    *int            `json:"port,omitempty" yaml:"port,omitempty"`
	Hooks   ClaudeCodeHooks `json:"hooks" yaml:"hooks"`
	Plugins ClaudePlugins   `json:"plugins,omitempty" yaml:"plugins,omitempty"`
}

type ClaudeCodeHooks struct {
	PreToolUse []Hook `json:"preToolUse,omitempty" yaml:"preToolUse,omitempty"`
}

type Hook struct {
	Name           string `json:"name" yaml:"name"`
	Match          string `json:"match,omitempty" yaml:"match,omitempty"`
	Handler        string `json:"handler" yaml:"handler"`
	TimeoutSeconds int    `json:"timeoutSeconds" yaml:"timeoutSeconds"`
}

func decodeStrict(data []byte, dst any) error {
	fields, err := strictjson.UnmarshalStrict(data, dst)
	if err != nil {
		return err
	}
	return errors.Join(fields...)
}

func (h *Hook) UnmarshalJSON(data []byte) error {
	return h.decode(data, 5)
}

func (h *Hook) decode(data []byte, defaultSeconds int) error {
	// Only an omitted timeout receives the default. Explicit zero and null
	// must still fail validation.
	type fields Hook
	var raw fields
	wire := struct {
		*fields
		Timeout *int `json:"timeoutSeconds"`
	}{&raw, &defaultSeconds}
	if err := decodeStrict(data, &wire); err != nil {
		return err
	}
	if wire.Timeout == nil {
		return errors.New("timeoutSeconds must be an integer")
	}
	*h = Hook(raw)
	h.TimeoutSeconds = *wire.Timeout
	return nil
}

// Parse reads exactly one document, rejects unknown and duplicate fields, and
// returns a validated manifest with defaults applied.
func Parse(data []byte) (Manifest, error) {
	if !json.Valid(data) {
		docs := yaml.NewDecoder(bytes.NewReader(data))
		var doc any
		if err := docs.Decode(&doc); err != nil {
			return Manifest{}, fmt.Errorf("read agent manifest: %w", err)
		}
		if err := docs.Decode(new(any)); err != io.EOF {
			return Manifest{}, errors.New("expected a single agent manifest")
		}
		var err error
		data, err = json.Marshal(doc)
		if err != nil {
			return Manifest{}, err
		}
	}
	var m Manifest
	if err := decodeStrict(data, &m); err != nil {
		return Manifest{}, err
	}
	var raw struct {
		Spec struct {
			Cmd    json.RawMessage `json:"cmd"`
			Agents struct {
				Codex  map[string]json.RawMessage `json:"codex"`
				Claude map[string]json.RawMessage `json:"claudeCode"`
			} `json:"agents"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return Manifest{}, err
	}
	for _, port := range []json.RawMessage{raw.Spec.Agents.Codex["port"], raw.Spec.Agents.Claude["port"]} {
		if port != nil && (m.APIVersion == Version1 || string(port) == "null") {
			return Manifest{}, errors.New("invalid port declaration")
		}
	}
	if raw.Spec.Cmd != nil && (m.APIVersion == Version1 || string(raw.Spec.Cmd) == "null") {
		return Manifest{}, errors.New("invalid cmd declaration")
	}
	if raw.Spec.Cmd != nil {
		var args []json.RawMessage
		if err := json.Unmarshal(raw.Spec.Cmd, &args); err != nil {
			return Manifest{}, errors.New("cmd must be an array of strings")
		}
		for i, arg := range args {
			if len(arg) == 0 || arg[0] != '"' {
				return Manifest{}, fmt.Errorf("cmd[%d] must be a string", i)
			}
		}
	}
	if err := m.Validate(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

const (
	Version1         = "agents.cellbox.io/v1alpha1"
	Version2         = "agents.cellbox.io/v1alpha2"
	maxHooksPerAgent = 64
	// MaxCmdJSONBytes limits the JSON-encoded argv, including escaping.
	MaxCmdJSONBytes = 1 << 20
)

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func (m Manifest) Validate() error {
	if (m.APIVersion != Version1 && m.APIVersion != Version2) || m.Kind != "AgentConfiguration" {
		return fmt.Errorf("unsupported agent manifest %q kind %q", m.APIVersion, m.Kind)
	}
	if !namePattern.MatchString(m.Metadata.Name) {
		return fmt.Errorf("invalid metadata.name %q", m.Metadata.Name)
	}
	agents := m.Spec.Agents
	if m.APIVersion == Version1 && agents.Codex == nil && agents.ClaudeCode == nil {
		return errors.New("agent manifest requires at least one agent")
	}
	if m.APIVersion == Version1 && (m.Spec.Cmd != nil || (agents.Codex != nil && agents.Codex.Port != nil) || (agents.ClaudeCode != nil && agents.ClaudeCode.Port != nil)) {
		return errors.New("cmd and port require v1alpha2")
	}
	if len(m.Spec.Cmd) > 128 {
		return errors.New("cmd has too many arguments")
	}
	for _, arg := range m.Spec.Cmd {
		if len(arg) > 8192 || strings.ContainsRune(arg, 0) {
			return errors.New("invalid cmd argument")
		}
	}
	encoded, err := json.Marshal(m.Spec.Cmd)
	if err != nil || len(encoded) > MaxCmdJSONBytes {
		return errors.New("JSON-encoded cmd exceeds size limit")
	}
	if len(m.Spec.Cmd) > 0 && (m.Spec.Cmd[0] == "." || !fs.ValidPath(m.Spec.Cmd[0]) || strings.ContainsAny(m.Spec.Cmd[0], "\\\x00\r\n")) {
		return errors.New("cmd executable must be a relative release path")
	}
	var codexPort, claudePort *int
	if agents.Codex != nil {
		codexPort = agents.Codex.Port
	}
	if agents.ClaudeCode != nil {
		claudePort = agents.ClaudeCode.Port
	}
	for _, port := range []*int{codexPort, claudePort} {
		if port != nil && (*port < 1 || *port > 65535) {
			return errors.New("agent port must be between 1 and 65535")
		}
	}
	if codexPort != nil && claudePort != nil && *codexPort == *claudePort {
		return errors.New("agent ports must be distinct")
	}
	if agents.Codex != nil {
		h := agents.Codex.Hooks
		if len(h.SessionStart)+len(h.Stop)+len(h.SessionEnd) > maxHooksPerAgent {
			return fmt.Errorf("codex has more than %d hooks", maxHooksPerAgent)
		}
		if err := validateHooks("codex.sessionStart", h.SessionStart, 30); err != nil {
			return err
		}
		if err := validateHooks("codex.stop", h.Stop, 30); err != nil {
			return err
		}
		if err := validateHooks("codex.sessionEnd", h.SessionEnd, maxSessionEndTimeoutSeconds); err != nil {
			return err
		}
	}
	if agents.ClaudeCode != nil {
		hooks := agents.ClaudeCode.Hooks.PreToolUse
		if len(hooks) > maxHooksPerAgent {
			return fmt.Errorf("claudeCode has more than %d hooks", maxHooksPerAgent)
		}
		if err := validateHooks("claudeCode.preToolUse", hooks, 30); err != nil {
			return err
		}
		return agents.ClaudeCode.Plugins.validate()
	}
	return nil
}

func validateHooks(event string, hooks []Hook, maxSeconds int) error {
	names := make(map[string]bool, len(hooks))
	for _, h := range hooks {
		if !namePattern.MatchString(h.Name) || names[h.Name] {
			return fmt.Errorf("%s: invalid or duplicate hook name %q", event, h.Name)
		}
		names[h.Name] = true
		if h.Handler == "." || !fs.ValidPath(h.Handler) || strings.ContainsAny(h.Handler, "\\\x00\r\n") {
			return fmt.Errorf("%s.%s: invalid handler path %q", event, h.Name, h.Handler)
		}
		if h.TimeoutSeconds < 1 || h.TimeoutSeconds > maxSeconds {
			return fmt.Errorf("%s.%s: timeoutSeconds must be between 1 and %d", event, h.Name, maxSeconds)
		}
	}
	return nil
}
