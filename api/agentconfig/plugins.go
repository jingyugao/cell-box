package agentconfig

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"strings"
	"unicode"
)

type ClaudePlugin struct {
	ID          string `json:"id" yaml:"id"`
	Marketplace string `json:"marketplace" yaml:"marketplace"`
	Path        string `json:"path" yaml:"path"`
	Digest      string `json:"digest" yaml:"digest"`
	Enabled     bool   `json:"enabled" yaml:"enabled"`
}

type ClaudePlugins []ClaudePlugin

func (p *ClaudePlugins) UnmarshalJSON(data []byte) error {
	var list []ClaudePlugin
	if err := decodeStrict(data, &list); err != nil {
		return err
	}
	if list == nil {
		return errors.New("claudeCode.plugins must be an array")
	}
	*p = list
	return nil
}

func (p *ClaudePlugin) UnmarshalJSON(data []byte) error {
	type fields ClaudePlugin
	var raw fields
	wire := struct {
		*fields
		Enabled *bool `json:"enabled"`
	}{fields: &raw}
	if err := decodeStrict(data, &wire); err != nil {
		return err
	}
	if wire.Enabled == nil {
		return errors.New("plugin.enabled must be an explicit boolean")
	}
	*p = ClaudePlugin(raw)
	p.Enabled = *wire.Enabled
	return nil
}

func (p ClaudePlugin) MarketplaceDir() string { return "plugins/" + p.Marketplace }

var pluginSlug = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
var pluginDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var firstPartyMarketplace = regexp.MustCompile(`^(claude|anthropic)(-code)?-(marketplace|plugins)|official-?(anthropic|claude)|(anthropic|claude)-?official`)

// Native origin IDs and first-party marketplace names cannot identify local directories.
func validLocalMarketplace(name string) bool {
	if len(name) > 64 || !pluginSlug.MatchString(name) {
		return false
	}
	switch name {
	case "inline", "builtin", "skills-dir", "synced", "claude-plugin-test", "constructor",
		"agent-skills", "anthropic-agent-skills", "life-sciences", "knowledge-work-plugins",
		"financial-services-plugins", "first-party-plugins", "healthcare", "claude-community",
		"claude-tag-plugins", "claude-for-legal", "claude-for-financial-services",
		"anthropic-plugin-directory", "claude-plugin-directory":
		return false
	}
	return !strings.HasPrefix(name, "claudeai-") && !firstPartyMarketplace.MatchString(name)
}

func (plugins ClaudePlugins) validate() error {
	if len(plugins) > 64 {
		return errors.New("claudeCode has more than 64 plugins")
	}
	ids, paths := map[string]bool{}, map[string]bool{}
	for _, p := range plugins {
		// Claude namespaces skills and MCP servers by the bare plugin name.
		if len(p.ID) > 64 || !pluginSlug.MatchString(p.ID) || p.ID == "constructor" || ids[p.ID] {
			return fmt.Errorf("invalid or duplicate Claude plugin id %q", p.ID)
		}
		if !validLocalMarketplace(p.Marketplace) {
			return fmt.Errorf("invalid local marketplace %q", p.Marketplace)
		}
		dir := p.MarketplaceDir() + "/"
		if !fs.ValidPath(p.Path) || len(p.Path) > 4095 || strings.ContainsAny(p.Path, "\\:") ||
			strings.IndexFunc(p.Path, unicode.IsControl) >= 0 || !strings.HasPrefix(p.Path, dir) ||
			strings.Split(strings.TrimPrefix(p.Path, dir), "/")[0] == ".claude-plugin" || paths[p.Path] {
			return fmt.Errorf("invalid or duplicate path for plugin %q: %q", p.ID, p.Path)
		}
		if !pluginDigest.MatchString(p.Digest) {
			return fmt.Errorf("plugin %q requires a sha256 digest", p.ID)
		}
		ids[p.ID], paths[p.Path] = true, true
	}
	for name := range paths {
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			if paths[parent] {
				return fmt.Errorf("overlapping plugin directories %q and %q", name, parent)
			}
		}
	}
	return nil
}
