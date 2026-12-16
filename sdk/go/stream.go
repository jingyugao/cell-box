package cellbox

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

// StreamOptions selects the channels to negotiate. Match these to the streams
// supplied to the executor. TTY merges stderr into stdout. Zero timeout means
// no execution deadline, unlike a regular command.
type StreamOptions struct {
	CommandOptions
	Stdin, Stdout, Stderr, TTY bool
}

// StreamTarget connects a generation-pinned Box to Kubernetes RemoteCommand v5.
// Use remotecommand.NewWebSocketExecutor(&rest.Config{WrapTransport: target.WrapTransport},
// http.MethodGet, target.URL()) and StreamWithContext. Configure TLS/proxies on
// rest.Config. The SDK's HTTPClient only applies to ordinary HTTP calls.
type StreamTarget struct {
	endpoint string
	headers  http.Header
}

// URL returns the HTTP(S) upgrade endpoint for client-go.
func (t *StreamTarget) URL() string { return t.endpoint }

type streamHeaders struct {
	http.RoundTripper
	target *StreamTarget
}

func (h streamHeaders) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.String() != h.target.endpoint {
		return nil, fmt.Errorf("cellbox: unexpected stream destination")
	}
	r := req.Clone(req.Context())
	for key, values := range h.target.headers {
		r.Header.Set(key, values[0])
	}
	return h.RoundTripper.RoundTrip(r)
}

// WrapTransport applies the client namespace, optional gateway token and
// environment only to the configured exec endpoint.
func (t *StreamTarget) WrapTransport(rt http.RoundTripper) http.RoundTripper {
	return streamHeaders{rt, t}
}

// StreamArgv prepares a one-command WebSocket target. Command arguments appear
// in the URL. Pass sensitive input on stdin instead.
func (c *Commands) StreamArgv(argv []string, opts StreamOptions) (*StreamTarget, error) {
	path, err := c.commandPath(argv, opts.Timeout)
	if err != nil {
		return nil, err
	}
	if !opts.Stdin && !opts.Stdout && !opts.Stderr {
		return nil, fmt.Errorf("cellbox: at least one stream is required")
	}
	if opts.TTY && opts.Stderr {
		return nil, fmt.Errorf("cellbox: tty merges stderr into stdout")
	}
	q := url.Values{"command": argv}
	q.Set("expectedGeneration", strconv.FormatUint(c.sandbox.Generation, 10))
	q.Set("stdin", strconv.FormatBool(opts.Stdin))
	q.Set("stdout", strconv.FormatBool(opts.Stdout))
	q.Set("stderr", strconv.FormatBool(opts.Stderr))
	q.Set("tty", strconv.FormatBool(opts.TTY))
	if opts.Cwd != "" {
		q.Set("cwd", opts.Cwd)
	}
	if opts.Timeout > 0 {
		q.Set("timeoutMs", strconv.FormatInt(opts.Timeout.Milliseconds(), 10))
	}
	client := c.sandbox.client
	headers := make(http.Header)
	if client.clientID != "" {
		headers.Set("X-Cellbox-Client-ID", client.clientID)
	}
	if client.token != "" {
		headers.Set("Authorization", "Bearer "+client.token)
	}
	if len(opts.Env) > 0 {
		data, err := json.Marshal(opts.Env)
		if err != nil {
			return nil, err
		}
		headers.Set("X-Cellbox-Exec-Env", base64.StdEncoding.EncodeToString(data))
	}
	return &StreamTarget{endpoint: client.baseURL + path + "/execs/stream?" + q.Encode(), headers: headers}, nil
}
