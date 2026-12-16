package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/guestapi"
	rc "k8s.io/apimachinery/pkg/util/remotecommand"
)

// Internal product connections use their live stream as the lifecycle fence;
// no token, browser route, or grant is needed.
func (s *Service) internalService(w http.ResponseWriter, r *http.Request) {
	port, err := strconv.Atoi(r.PathValue("port"))
	if err != nil || port < 1 || port > 65535 || port == guestapi.Port {
		fail(w, apiError("INVALID_REQUEST", "Invalid service port"))
		return
	}
	b, release, err := s.beginIOWithPolicy(clientID(r), r.PathValue("id"), true)
	if err != nil {
		fail(w, err)
		return
	}
	defer release()
	if b.Box.Phase != "running" {
		fail(w, apiError("CONFLICT", "Box is not running"))
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	conn, err := s.connection(ctx, b)
	if err != nil {
		fail(w, err)
		return
	}
	prefix := "/v1/boxes/" + url.PathEscape(b.Box.ID) + "/services/" + r.PathValue("port")
	s.proxyService(w, r, ctx, conn, b.GuestIdentity, port, "/"+r.PathValue("path"), strings.TrimPrefix(r.URL.EscapedPath(), prefix))
}

func (s *Service) proxyService(w http.ResponseWriter, r *http.Request, ctx context.Context, conn boxprovider.Connection, instanceID string, port int, tail, escapedTail string) {
	target, err := url.Parse(conn.URL)
	if err != nil {
		fail(w, err)
		return
	}
	proxy := &httputil.ReverseProxy{Rewrite: func(p *httputil.ProxyRequest) {
		p.SetURL(target)
		p.Out.URL.Path = "/proxy/" + strconv.Itoa(port) + tail
		p.Out.URL.RawPath = "/proxy/" + strconv.Itoa(port) + escapedTail
		p.Out.Host = target.Host
		// Preserve application Authorization while removing proxy control headers.
		for name := range p.Out.Header {
			lower := strings.ToLower(name)
			if strings.HasPrefix(lower, "x-cellbox-") || strings.HasPrefix(lower, "x-forwarded-") || lower == "forwarded" || lower == "proxy-authorization" {
				p.Out.Header.Del(name)
			}
		}
		if instanceID != "" {
			p.Out.Header.Set(guestapi.InstanceIDHeader, instanceID)
		}
	}, Transport: streamTransport{s.http.Transport}, ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
		fail(w, apiError("UPSTREAM_UNAVAILABLE", "Box service is unavailable"))
	}}
	proxy.ServeHTTP(w, r.WithContext(ctx))
}

// Close upgraded connections when their request or service context ends.
type streamTransport struct{ base http.RoundTripper }

func (t streamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := t.base.RoundTrip(r)
	if err != nil {
		return res, err
	}
	if res.StatusCode == 101 {
		if body, ok := res.Body.(io.ReadWriteCloser); ok {
			wrapped := &cancelBody{ReadWriteCloser: body}
			wrapped.stop = context.AfterFunc(r.Context(), func() { _ = body.Close() })
			res.Body = wrapped
		}
	}
	return res, nil
}

type cancelBody struct {
	io.ReadWriteCloser
	stop func() bool
}

func (c *cancelBody) Close() error {
	if c.stop != nil {
		c.stop()
	}
	return c.ReadWriteCloser.Close()
}

// streamExec holds the same lifecycle admission as file I/O until both
// ends of the upgrade disconnect. Only the Guest handles process data.
func (s *Service) streamExec(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || !websocket.IsWebSocketUpgrade(r) || r.ContentLength != 0 {
		fail(w, apiError("INVALID_REQUEST", "WebSocket upgrade required"))
		return
	}
	if len(r.Header.Values("Origin")) != 0 {
		fail(w, apiError("FORBIDDEN", "Browser origins are not allowed"))
		return
	}
	if !slices.Contains(websocket.Subprotocols(r), rc.StreamProtocolV5Name) {
		fail(w, apiError("INVALID_REQUEST", "v5.channel.k8s.io required"))
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["expectedGeneration"]) != 1 {
		fail(w, apiError("INVALID_REQUEST", "Invalid exec query or missing expectedGeneration"))
		return
	}
	generation, err := strconv.ParseUint(q.Get("expectedGeneration"), 10, 64)
	q.Del("expectedGeneration")
	if err != nil || generation == 0 {
		fail(w, apiError("INVALID_REQUEST", "expectedGeneration must be positive"))
		return
	}
	b, release, err := s.beginIO(clientID(r), r.PathValue("id"))
	if err != nil {
		fail(w, err)
		return
	}
	defer release()
	if generation != b.Box.Generation {
		fail(w, apiError("STALE_GENERATION", "expectedGeneration must match the current box generation"))
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	conn, err := s.connection(ctx, b)
	if err != nil {
		fail(w, err)
		return
	}
	target, err := url.Parse(conn.URL)
	if err != nil {
		fail(w, err)
		return
	}
	proxy := httputil.ReverseProxy{
		Transport: streamTransport{s.http.Transport},
		Rewrite: func(p *httputil.ProxyRequest) {
			p.Out.URL = &url.URL{Scheme: target.Scheme, Host: target.Host, Path: guestapi.ExecStreamPath, RawQuery: q.Encode()}
			p.Out.Host = target.Host
			// Only forward the negotiated subprotocol and exec settings.
			p.Out.Header = make(http.Header)
			for _, name := range []string{"Connection", "Upgrade", "Sec-WebSocket-Key", "Sec-WebSocket-Version"} {
				p.Out.Header.Set(name, p.In.Header.Get(name))
			}
			p.Out.Header.Set("Sec-WebSocket-Protocol", rc.StreamProtocolV5Name)
			if env := p.In.Header.Get(guestapi.ExecEnvHeader); env != "" {
				p.Out.Header.Set(guestapi.ExecEnvHeader, env)
			}
			if b.GuestIdentity != "" {
				p.Out.Header.Set(guestapi.InstanceIDHeader, b.GuestIdentity)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			fail(w, apiError("UPSTREAM_UNAVAILABLE", "Guest exec stream is unavailable"))
		},
	}
	proxy.ServeHTTP(w, r.WithContext(ctx))
}
