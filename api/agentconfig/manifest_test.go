package agentconfig

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

const example = `apiVersion: agents.cellbox.io/v1alpha1
kind: AgentConfiguration
metadata:
  name: cocell-default
spec:
  agents:
    codex:
      hooks:
        sessionStart:
          - name: cocell-exec-link
            match: startup
            handler: hooks/link.mjs
        stop:
          - name: cocell-exec-link
            handler: hooks/link.mjs
            timeoutSeconds: 30
        sessionEnd:
          - name: cocell-exec-link
            match: other
            handler: hooks/link.mjs
            timeoutSeconds: 3
    claudeCode:
      hooks:
        preToolUse:
          - name: policy
            match: Bash|Read
            handler: hooks/policy.mjs
            timeoutSeconds: 1
`

func TestParseYAMLAndJSON(t *testing.T) {
	m, err := Parse([]byte(example))
	if err != nil {
		t.Fatal(err)
	}
	if m.APIVersion != "agents.cellbox.io/v1alpha1" || m.Kind != "AgentConfiguration" || m.Metadata.Name != "cocell-default" {
		t.Fatalf("wrong manifest identity: %+v", m)
	}
	codex, claude := m.Spec.Agents.Codex, m.Spec.Agents.ClaudeCode
	if codex == nil || claude == nil || len(codex.Hooks.SessionStart) != 1 || len(codex.Hooks.Stop) != 1 || len(codex.Hooks.SessionEnd) != 1 || len(claude.Hooks.PreToolUse) != 1 {
		t.Fatalf("wrong hook declarations: %+v, %+v", codex, claude)
	}
	wantStart := Hook{Name: "cocell-exec-link", Match: "startup", Handler: "hooks/link.mjs", TimeoutSeconds: 5}
	if codex.Hooks.SessionStart[0] != wantStart || codex.Hooks.Stop[0].TimeoutSeconds != 30 || codex.Hooks.SessionEnd[0].TimeoutSeconds != 3 || claude.Hooks.PreToolUse[0].Match != "Bash|Read" {
		t.Fatalf("wrong hook fields: %+v, %+v", codex.Hooks, claude.Hooks)
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	roundTrip, err := Parse(data)
	if err != nil || !reflect.DeepEqual(m, roundTrip) {
		t.Fatalf("JSON round trip: got %+v, %v", roundTrip, err)
	}
}

func TestParseEventTimeoutDefaults(t *testing.T) {
	const input = `apiVersion: agents.cellbox.io/v1alpha1
kind: AgentConfiguration
metadata: {name: defaults}
spec:
  agents:
    codex:
      hooks:
        sessionStart: [{name: link, handler: link.mjs}]
        stop: [{name: link, handler: link.mjs}]
        sessionEnd:
          - {name: link, handler: link.mjs}
          - {name: cleanup, handler: cleanup.mjs, timeoutSeconds: 2}
    claudeCode:
      hooks:
        preToolUse: [{name: policy, handler: policy.mjs}]
`
	jsonData, err := yaml.YAMLToJSON([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	for format, data := range map[string][]byte{"YAML": []byte(input), "JSON": jsonData} {
		t.Run(format, func(t *testing.T) {
			m, err := Parse(data)
			if err != nil {
				t.Fatal(err)
			}
			codex := m.Spec.Agents.Codex.Hooks
			for _, tc := range []struct {
				event string
				hook  Hook
				want  int
			}{
				{"sessionStart", codex.SessionStart[0], 5},
				{"stop", codex.Stop[0], 5},
				{"sessionEnd", codex.SessionEnd[0], 3},
				{"sessionEnd with explicit timeout", codex.SessionEnd[1], 2},
				{"preToolUse", m.Spec.Agents.ClaudeCode.Hooks.PreToolUse[0], 5},
			} {
				if tc.hook.TimeoutSeconds != tc.want {
					t.Errorf("%s timeoutSeconds = %d, want %d", tc.event, tc.hook.TimeoutSeconds, tc.want)
				}
			}
		})
	}
}

func TestParseRejectsInvalidManifest(t *testing.T) {
	cases := []struct{ name, before, after string }{
		{"unknown field", "  name: cocell-default", "  name: cocell-default\n  labels: {}"},
		{"unknown hook field", "match: startup", "matcher: startup"},
		{"wrong field case", "sessionStart:", "SessionStart:"},
		{"duplicate key", "match: startup", "match: startup\n            match: other"},
		{"second document", "timeoutSeconds: 1\n", "timeoutSeconds: 1\n---\nkind: Other\n"},
		{"wrong version", "v1alpha1", "v2"},
		{"wrong kind", "kind: AgentConfiguration", "kind: Box"},
		{"empty metadata name", "name: cocell-default", `name: ""`},
		{"unbounded metadata name", "name: cocell-default", "name: " + strings.Repeat("a", 1024)},
		{"empty hook name", "name: policy", `name: ""`},
		{"unbounded hook name", "name: policy", "name: " + strings.Repeat("a", 1024)},
		{"duplicate event hook", "match: startup", "handler: hooks/another.mjs\n          - name: cocell-exec-link\n            match: other"},
		{"unsupported codex event", "stop:", "preToolUse:"},
		{"unsupported claude event", "preToolUse:", "sessionStart:"},
		{"absolute handler", "hooks/link.mjs", "/hooks/link.mjs"},
		{"parent segment", "hooks/link.mjs", "hooks/../link.mjs"},
		{"dot segment", "hooks/link.mjs", "hooks/./link.mjs"},
		{"empty segment", "hooks/link.mjs", "hooks//link.mjs"},
		{"empty handler", "hooks/link.mjs", `""`},
		{"zero timeout", "timeoutSeconds: 30", "timeoutSeconds: 0"},
		{"null timeout", "timeoutSeconds: 30", "timeoutSeconds: null"},
		{"fractional timeout", "timeoutSeconds: 30", "timeoutSeconds: 1.5"},
		{"negative timeout", "timeoutSeconds: 30", "timeoutSeconds: -1"},
		{"excessive timeout", "timeoutSeconds: 30", "timeoutSeconds: 31"},
		{"excessive sessionEnd timeout", "timeoutSeconds: 3\n", "timeoutSeconds: 4\n"},
		{"explicit five-second sessionEnd", "timeoutSeconds: 3\n", "timeoutSeconds: 5\n"},
		{"zero sessionEnd timeout", "timeoutSeconds: 3\n", "timeoutSeconds: 0\n"},
		{"null sessionEnd timeout", "timeoutSeconds: 3\n", "timeoutSeconds: null\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Replace(example, tc.before, tc.after, 1)
			if _, err := Parse([]byte(data)); err == nil {
				t.Fatal("invalid manifest accepted")
			}
		})
	}
	empty := `{"apiVersion":"agents.cellbox.io/v1alpha1","kind":"AgentConfiguration","metadata":{"name":"example"},"spec":{"agents":{}}}`
	if _, err := Parse([]byte(empty)); err == nil {
		t.Fatal("manifest with no enabled agent accepted")
	}
}

func TestParseSingleJSONDocument(t *testing.T) {
	const min = `{"apiVersion":"agents.cellbox.io/v1alpha1","kind":"AgentConfiguration","metadata":{"name":"test"},"spec":{"agents":{"codex":{}}}}`
	m, err := Parse([]byte(min))
	if err != nil || m.Spec.Agents.Codex == nil || m.Spec.Agents.ClaudeCode != nil {
		t.Fatalf("single enabled section: %+v, %v", m, err)
	}
	for _, invalid := range []string{
		strings.Replace(min, `"codex":{}`, `"codex":{},"codex":{}`, 1),
		strings.Replace(min, `"codex":{}`, `"codex":{"extra":{}}`, 1),
		min + "\n" + min,
	} {
		if _, err := Parse([]byte(invalid)); err == nil {
			t.Fatalf("invalid JSON accepted: %s", invalid)
		}
	}
}

func TestClaudePluginContract(t *testing.T) {
	const entry = `{"id":"demo","marketplace":"team","path":"plugins/team/tools/demo","digest":"sha256:7091551dacf0b7169ecc9fcadf17a3e291097048bfa1e6e34fd817b83761f244","enabled":true}`
	const doc = `{"apiVersion":"agents.cellbox.io/v1alpha1","kind":"AgentConfiguration","metadata":{"name":"fixture"},"spec":{"agents":{"claudeCode":{"plugins":[ENTRY]}}}}`
	for _, enabled := range []string{"true", "false"} {
		input := strings.Replace(doc, "ENTRY", strings.Replace(entry, "true", enabled, 1), 1)
		m, err := Parse([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		out, err := json.Marshal(m)
		if err != nil || !strings.Contains(string(out), `"enabled":`+enabled) {
			t.Fatalf("lost declaration: %s, %v", out, err)
		}
	}
	for _, invalid := range []string{
		strings.Replace(entry, `"enabled":true`, `"enabled":null`, 1),
		strings.Replace(entry, `,"enabled":true`, "", 1),
		strings.Replace(entry, `"enabled":true`, `"enabled":"true"`, 1),
		strings.Replace(entry, `"enabled":true`, `"enabled":true,"enabled":false`, 1),
		strings.Replace(entry, `"enabled":true`, `"enabled":true,"url":"external"`, 1),
		strings.Replace(entry, `"id":"demo"`, `"id":"demo@team"`, 1),
		strings.ReplaceAll(entry, "team", "builtin"),
		strings.ReplaceAll(entry, "team", "claude-plugins-official"),
		strings.Replace(entry, "sha256:7", "sha256:A", 1),
		strings.Replace(entry, "sha256:", "", 1),
		strings.Replace(entry, "plugins/team/tools/demo", "/tmp/demo", 1),
		strings.Replace(entry, "plugins/team/tools/demo", "plugins/team/../other", 1),
		strings.Replace(entry, "plugins/team/tools/demo", "plugins/team/./demo", 1),
		strings.Replace(entry, "plugins/team/tools/demo", "plugins/team//demo", 1),
		strings.Replace(entry, "plugins/team/tools/demo", "plugins/elsewhere/demo", 1),
		entry + "," + entry,
		entry + "," + strings.ReplaceAll(entry, "team", "second"),
		entry + "," + strings.Replace(strings.Replace(entry, `"id":"demo"`, `"id":"child"`, 1), "tools/demo", "tools/demo/child", 1),
	} {
		if _, err := Parse([]byte(strings.Replace(doc, "ENTRY", invalid, 1))); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
	for _, invalid := range []string{
		strings.ReplaceAll(strings.Replace(doc, "ENTRY", entry, 1), "claudeCode", "codex"),
		strings.Replace(doc, "[ENTRY]", "null", 1),
	} {
		if _, err := Parse([]byte(invalid)); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}

func TestValidateHookLimitPerAgentAcrossEvents(t *testing.T) {
	m, err := Parse([]byte(example))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 61; i++ {
		hook := Hook{Name: fmt.Sprintf("stop-%d", i), Handler: "hooks/link.mjs", TimeoutSeconds: 1}
		m.Spec.Agents.Codex.Hooks.Stop = append(m.Spec.Agents.Codex.Hooks.Stop, hook)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("64 Codex hooks alongside a Claude hook: %v", err)
	}
	m.Spec.Agents.Codex.Hooks.SessionStart = append(m.Spec.Agents.Codex.Hooks.SessionStart, Hook{Name: "overflow", Handler: "hooks/link.mjs", TimeoutSeconds: 1})
	if err := m.Validate(); err == nil {
		t.Fatal("65 Codex hooks spread across events accepted")
	}
}

func TestV1alpha2CommandAndPorts(t *testing.T) {
	const base = `{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"runtime"},"spec":SPEC}`
	for _, spec := range []string{
		`{}`, `{"cmd":[]}`, `{"cmd":["bin/connector","--flag","a b"],"agents":{}}`,
		`{"agents":{"codex":{"port":1},"claudeCode":{"port":65535}}}`,
	} {
		if _, err := Parse([]byte(strings.Replace(base, "SPEC", spec, 1))); err != nil {
			t.Errorf("valid %s: %v", spec, err)
		}
	}
	for _, spec := range []string{
		`{"cmd":[""]}`, `{"cmd":["/bin/app"]}`, `{"cmd":["../app"]}`, `{"cmd":["bin/../app"]}`,
		`{"cmd":["bin//app"]}`, `{"cmd":["bin\\app"]}`, `{"cmd":["app","a\u0000b"]}`,
		`{"cmd":null}`, `{"agents":{"codex":{"port":null}}}`, `{"agents":{"codex":{"port":0}}}`,
		`{"cmd":["app",null]}`, `{"cmd":["app",42]}`, `{"cmd":["app",true]}`, `{"cmd":["app",{}]}`,
		`{"agents":{"codex":{"port":65536}}}`, `{"agents":{"claudeCode":{"port":-1}}}`,
		`{"agents":{"codex":{"port":12},"claudeCode":{"port":12}}}`,
	} {
		if _, err := Parse([]byte(strings.Replace(base, "SPEC", spec, 1))); err == nil {
			t.Errorf("accepted %s", spec)
		}
	}
	for _, cmd := range [][]string{append([]string{"app"}, make([]string, 128)...), {"app", strings.Repeat("x", 8193)}} {
		data, _ := json.Marshal(map[string]any{"apiVersion": Version2, "kind": "AgentConfiguration", "metadata": map[string]any{"name": "runtime"}, "spec": map[string]any{"cmd": cmd}})
		if _, err := Parse(data); err == nil {
			t.Error("accepted unbounded argv")
		}
	}
	for _, spec := range []string{`{}`, `{"cmd":[],"agents":{"codex":{}}}`, `{"cmd":null,"agents":{"codex":{}}}`, `{"agents":{"codex":{"port":null}}}`, `{"agents":{"codex":{"port":42}}}`} {
		data := strings.ReplaceAll(strings.Replace(base, "SPEC", spec, 1), "v1alpha2", "v1alpha1")
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("v1alpha1 accepted %s", spec)
		}
	}
}

func TestCommandArgumentsRequireStringsInYAML(t *testing.T) {
	for _, item := range []string{"null", "~", "42", "true", "{}", "[]"} {
		data := "apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata:\n  name: runtime\nspec:\n  cmd: [app, " + item + "]\n"
		if _, err := Parse([]byte(data)); err == nil {
			t.Errorf("accepted YAML argument %s", item)
		}
	}
	data := "apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata:\n  name: runtime\nspec:\n  cmd: [app, '', 'null']\n"
	if _, err := Parse([]byte(data)); err != nil {
		t.Fatalf("valid string arguments rejected: %v", err)
	}
}

func TestCmdJSONEncodedSizeLimit(t *testing.T) {
	m := Manifest{APIVersion: Version2, Kind: "AgentConfiguration", Metadata: Metadata{Name: "test"}}
	m.Spec.Cmd = []string{"app"}
	for i := 0; i < 21; i++ {
		m.Spec.Cmd = append(m.Spec.Cmd, strings.Repeat("&", 8192))
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("under limit: %v", err)
	}
	m.Spec.Cmd = append(m.Spec.Cmd, strings.Repeat("&", 8192))
	if err := m.Validate(); err == nil {
		t.Fatal("accepted JSON-expanded argv over limit")
	}
}
