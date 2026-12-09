package claudecode

import "testing"

func TestPluginManifestReferencesAndEngine(t *testing.T) {
	runtime, err := PluginRuntimeVersion("2.1.328")
	if err != nil {
		t.Fatal(err)
	}
	exists := func(path string) bool { return path == "." || path == "local" }
	for _, tc := range []struct {
		fields string
		ok     bool
	}{
		{`"skills":[".","./local/"],"commands":{"sample":{"source":"./local"}}`, true},
		{`"hooks":[{"SessionStart":[]},"./local"],"mcpServers":{"fixture":{"command":"/bin/echo"}}`, true},
		{`"engines":{"claude-code":"^2.1.320 <2.2.0"}`, true},
		{`"engines":{"claude-code":">=2.1.400"}`, false},
		{`"engines":{"claude-code":"invalid"}`, false},
		{`"skills":"../external"`, false},
		{`"commands":{"fixture":{"source":"/outside"}}`, false},
		{`"hooks":"./missing"`, false},
		{`"mcpServers":["https://invalid.test/extra.mcpb"]`, false},
		{`"dependencies":["remote@elsewhere"]`, false},
	} {
		err := ValidatePluginManifest([]byte(`{"name":"demo",`+tc.fields+`}`), "demo", runtime, exists)
		if (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.fields, err)
		}
	}
}
