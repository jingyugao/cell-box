// Package codex maps release hooks to the Codex hooks.json format.
package codex

import "github.com/jingyugao/cell-box/api/agentconfig"

const ConfigPath = "etc/codex/hooks.json"

func Events(config agentconfig.CodexConfig) map[string][]agentconfig.Hook {
	return map[string][]agentconfig.Hook{
		"SessionStart": config.Hooks.SessionStart,
		"Stop":         config.Hooks.Stop,
		"SessionEnd":   config.Hooks.SessionEnd,
	}
}
