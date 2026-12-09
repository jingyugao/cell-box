// Package claudecode maps release declarations to Claude Code managed settings.
package claudecode

import (
	"encoding/json"
	"path/filepath"

	"github.com/jingyugao/cell-box/api/agentconfig"
)

const ConfigPath = "etc/claude-code/managed-settings.json"
const PluginConfigPath = "etc/claude-code/managed-settings.d/50-cellbox-plugins.json"

func PluginSettings(plugins agentconfig.ClaudePlugins, release string) ([]byte, error) {
	if len(plugins) == 0 {
		return nil, nil
	}
	type source struct {
		Source string `json:"source"`
		Path   string `json:"path"`
	}
	type marketplace struct {
		Source     source `json:"source"`
		AutoUpdate bool   `json:"autoUpdate"`
	}
	settings := struct {
		Enabled map[string]bool        `json:"enabledPlugins"`
		Markets map[string]marketplace `json:"extraKnownMarketplaces,omitempty"`
	}{make(map[string]bool), make(map[string]marketplace)}
	for _, p := range plugins {
		settings.Enabled[p.ID+"@"+p.Marketplace] = p.Enabled
		if p.Enabled {
			settings.Markets[p.Marketplace] = marketplace{Source: source{"directory", filepath.Join(release, p.MarketplaceDir())}}
		}
	}
	data, err := json.MarshalIndent(settings, "", "  ")
	return append(data, '\n'), err
}

func Events(config agentconfig.ClaudeCodeConfig) map[string][]agentconfig.Hook {
	return map[string][]agentconfig.Hook{"PreToolUse": config.Hooks.PreToolUse}
}
