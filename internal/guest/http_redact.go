// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
)

var sensitiveField = regexp.MustCompile(`(?i)^(api[_-]?(key|token)|access[_-]?token|authorization|password|passwd|secret|token)$`)
var scrubbers = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	{regexp.MustCompile(`(?i)\bBearer\s+[^\s"',;]+`), "Bearer [REDACTED]"},
	{regexp.MustCompile(`(?i)((?:api[_-]?(?:key|token)|access[_-]?token|authorization|password|passwd|secret|token)["']?\s*[=:]\s*)(?:"[^"]*"|'[^']*'|[^\s"'&,;]+)`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(https?://)[^\s/@:]+:[^\s/@]+@`), "${1}[REDACTED]@"},
	{regexp.MustCompile(`\b(?:sk-|ghp_|github_pat_)[\w-]{12,}`), "[REDACTED]"},
	{regexp.MustCompile(`(?s)-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----`), "[REDACTED]"},
}

func scrubValue(value any, embedded bool) any {
	switch v := value.(type) {
	case map[string]any:
		for key, item := range v {
			if sensitiveField.MatchString(key) {
				v[key] = "[REDACTED]"
			} else {
				v[key] = scrubValue(item, embedded)
			}
		}
	case []any:
		for i, item := range v {
			v[i] = scrubValue(item, embedded)
		}
	case string:
		// Transcripts may contain newline-delimited JSON inside a JSON string.
		if !embedded && strings.HasPrefix(v, "{") {
			lines := strings.Split(v, "\n")
			for i, line := range lines {
				if json.Valid([]byte(line)) {
					d := json.NewDecoder(strings.NewReader(line))
					d.UseNumber()
					var obj any
					if d.Decode(&obj) == nil {
						encoded, _ := json.Marshal(scrubValue(obj, true))
						lines[i] = string(encoded)
						continue
					}
				}
				lines[i] = scrubValue(line, true).(string)
			}
			return strings.Join(lines, "\n")
		}
		for _, s := range scrubbers {
			v = s.pattern.ReplaceAllString(v, s.replacement)
		}
		return v
	}
	return value
}
func redactBody(r *http.Request) error {
	if r.Header.Get("Content-Encoding") != "" {
		return errors.New("encoded request")
	}
	defer r.Body.Close()
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 64<<20))
	dec.UseNumber()
	var payload any
	if dec.Decode(&payload) != nil || dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid JSON")
	}
	raw, err := json.Marshal(scrubValue(payload, false))
	if err != nil {
		return err
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	r.TransferEncoding = nil
	r.Header.Del("Content-Length")
	r.Header.Set("Content-Type", "application/json")
	return nil
}
