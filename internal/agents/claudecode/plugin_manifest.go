package claudecode

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/Masterminds/semver/v3"
	strictjson "sigs.k8s.io/json"
)

var firstTestedLocalMarketplaceVersion = semver.MustParse("2.1.328")

func PluginRuntimeVersion(raw string) (*semver.Version, error) {
	v, err := semver.StrictNewVersion(strings.TrimSpace(raw))
	if err != nil || v.Major() != 2 || v.Prerelease() != "" || v.LessThan(firstTestedLocalMarketplaceVersion) {
		return nil, errors.New("local marketplace plugins require a stable Claude Code 2.x release >= 2.1.328")
	}
	return v, nil
}

// ValidatePluginManifest checks identity, offline compatibility and references
// to files in the verified tree. Claude interprets inline components itself.
func ValidatePluginManifest(data []byte, id string, runtime *semver.Version, exists func(string) bool) error {
	var doc map[string]any
	fields, err := strictjson.UnmarshalStrict(data, &doc, strictjson.DisallowDuplicateFields)
	if err = errors.Join(err, errors.Join(fields...)); err != nil {
		return err
	}
	if name, _ := doc["name"].(string); name != id {
		return errors.New("plugin.json name does not match agent.yaml")
	}
	if value, present := doc["dependencies"]; present {
		if deps, ok := value.([]any); !ok || len(deps) > 0 {
			return errors.New("plugin dependencies must be bundled, without marketplace installation")
		}
	}
	if value, present := doc["engines"]; present {
		engines, _ := value.(map[string]any)
		requirement, _ := engines["claude-code"].(string)
		// Commas and reversed operators are extensions to npm's range syntax.
		if requirement == "" || len(requirement) > 256 || strings.ContainsAny(requirement, ",!") || strings.Contains(requirement, "=>") || strings.Contains(requirement, "=<") || strings.Contains(requirement, "~>") {
			return errors.New("invalid engines.claude-code range")
		}
		constraint, err := semver.NewConstraint(requirement)
		if err != nil || !constraint.Check(runtime) {
			return fmt.Errorf("plugin requires Claude Code %q, release has %s", requirement, runtime)
		}
	}
	checkPath := func(value any) error {
		ref, ok := value.(string)
		if !ok || ref == "" || strings.HasPrefix(ref, "/") || strings.ContainsAny(ref, "\\:") {
			return fmt.Errorf("invalid plugin component path %q", ref)
		}
		rel := strings.TrimSuffix(strings.TrimPrefix(ref, "./"), "/")
		if ref == "./" {
			rel = "."
		}
		if !fs.ValidPath(rel) || !exists(rel) {
			return fmt.Errorf("plugin component %q is outside or missing from the pinned tree", ref)
		}
		return nil
	}
	check := func(name string, value any) error {
		values, ok := value.([]any)
		if !ok {
			values = []any{value}
		}
		for _, item := range values {
			if obj, inline := item.(map[string]any); inline {
				switch name {
				case "hooks", "mcpServers", "lspServers", "monitors":
					continue
				case "commands":
					for _, command := range obj {
						def, _ := command.(map[string]any)
						if source, ok := def["source"]; ok {
							if err := checkPath(source); err != nil {
								return err
							}
						}
					}
					continue
				}
			}
			if err := checkPath(item); err != nil {
				return err
			}
		}
		return nil
	}
	for _, key := range []string{"skills", "agents", "commands", "hooks", "mcpServers", "lspServers", "outputStyles", "workflows", "themes", "monitors", "types"} {
		if value, ok := doc[key]; ok {
			if err := check(key, value); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
		}
	}
	experimental, _ := doc["experimental"].(map[string]any)
	for _, key := range []string{"themes", "monitors", "evals"} {
		if value, ok := experimental[key]; ok {
			if err := check(key, value); err != nil {
				return fmt.Errorf("experimental.%s: %w", key, err)
			}
		}
	}
	return nil
}
