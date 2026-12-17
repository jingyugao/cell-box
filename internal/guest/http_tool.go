// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/net/http/httpguts"
)

// Rules live in trusted image defaults or operator policy. A matched tool
// uses its own UID for the entire lifetime of its loopback listener.
type httpRule struct {
	Header     string   `json:"header"` // empty: Authorization: Bearer; otherwise a raw API key header
	Allow      []string `json:"allow"`  // anchored METHOD /path expressions
	RedactJSON bool     `json:"redactJSON"`
}
type httpWorker struct {
	Home    guestapi.CredentialHome
	Subject guestapi.ToolSubject
	Rule    httpRule
}
type httpSecret struct {
	URL, Key, Scope string
	// Compatibility with existing credential directories.
	Bank string `json:"bank"`
}

// Keep the Agent image's HTTP extensions out of the Box guest protocol.
type agentToolConfig struct {
	ToolSubject *guestapi.ToolSubject              `json:"toolSubject"`
	ToolHomes   map[string]guestapi.CredentialHome `json:"toolHomes"`
	HTTPTools   map[string]httpRule                `json:"httpTools"`
	Agent       guestapi.Identity                  `json:"agent"`
	Debug       guestapi.Identity                  `json:"debug"`
}

func readAgentTools(config []byte) (agentToolConfig, error) {
	var settings agentToolConfig
	data, err := os.ReadFile("/etc/cellbox/http-tools.json")
	if err == nil {
		if err = json.Unmarshal(data, &settings); err != nil {
			return settings, err
		}
	} else if !os.IsNotExist(err) {
		return settings, err
	}
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&settings); err != nil {
		return settings, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return settings, errors.New("invalid tool configuration")
	}
	return settings, nil
}

func resetHTTPBindings() error {
	const dir = "/run/cellbox/http"
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	// emptyDir survives a container restart. Drop all expired descriptors.
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".json") {
			if err = os.Remove(dir + "/" + entry.Name()); err != nil {
				return err
			}
		}
	}
	return nil
}

func startHTTPTool(self string, cfg guestapi.Config, home guestapi.CredentialHome, rule httpRule) error {
	input, err := json.Marshal(httpWorker{home, *cfg.ToolSubject, rule})
	if err != nil {
		return err
	}
	cmd := exec.Command(self, "__http-tool")
	cmd.Env = []string{}
	cmd.Dir = guestapi.CredentialRoot + "/" + home.Name
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: home.UID, Gid: home.UID}}
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer out.Close()
	if err = cmd.Start(); err != nil {
		return err
	}
	timer := time.AfterFunc(5*time.Second, func() { out.Close() })
	defer timer.Stop()
	var info json.RawMessage
	if err = json.NewDecoder(io.LimitReader(out, 4096)).Decode(&info); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return errors.New("proxy initialization failed")
	}
	go func() {
		if err := cmd.Wait(); err != nil {
			slog.Error("HTTP tool stopped", "tool", home.Name)
			os.Exit(1) // restart the supervised container with fresh credentials
		}
	}()
	file, err := os.OpenFile("/run/cellbox/http/"+home.Name+".json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0400)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err = file.Write(info); err != nil {
		return err
	}
	return file.Chown(int(cfg.Agent.UID), int(cfg.Agent.GID))
}

func (w httpWorker) secret() (httpSecret, error) {
	var s httpSecret
	f, err := os.OpenFile("config.json", os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return s, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > 65536 || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Uid != w.Home.UID {
		return s, errors.New("invalid credential file")
	}
	if json.NewDecoder(f).Decode(&s) != nil || s.Key == "" || !httpguts.ValidHeaderFieldValue(s.Key) {
		return s, errors.New("invalid HTTP credential")
	}
	if s.Scope == "" {
		s.Scope = s.Bank
	}
	return s, nil
}

func ServeHTTPTool() error {
	var w httpWorker
	if json.NewDecoder(os.Stdin).Decode(&w) != nil || !w.Home.Valid() || int(w.Home.UID) != os.Geteuid() {
		return errToolDenied
	}
	first, err := w.secret()
	if err != nil {
		return err
	}
	first.Key = ""
	target, err := url.Parse(first.URL)
	if err != nil || target.Hostname() == "" || target.User != nil || target.RawQuery != "" || target.Fragment != "" || (target.Scheme != "http" && target.Scheme != "https") {
		return errors.New("invalid HTTP upstream")
	}
	header := http.CanonicalHeaderKey(w.Rule.Header)
	if header != "" && (!httpguts.ValidHeaderFieldName(header) || header == "Host" || header == "Connection" || header == "Transfer-Encoding" || header == "Content-Length") {
		return errors.New("invalid credential header")
	}
	if len(w.Rule.Allow) == 0 {
		return errors.New("missing HTTP route grants")
	}
	patterns := strings.Join(w.Rule.Allow, "|")
	if strings.Contains(patterns, "{scope}") && !guestapi.ValidToolName(first.Scope) {
		return errors.New("invalid tool scope")
	}
	allowed, err := regexp.Compile("^(?:" + strings.ReplaceAll(patterns, "{scope}", regexp.QuoteMeta(first.Scope)) + ")$")
	if err != nil {
		return errors.New("invalid route pattern")
	}
	var random [32]byte
	if _, err = rand.Read(random[:]); err != nil {
		return err
	}
	token := base64.RawURLEncoding.EncodeToString(random[:])
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	addr := listener.Addr().String()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ResponseHeaderTimeout = 90 * time.Second
	transport.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	handler := http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var status *int
		defer func() { auditTool(&w.Subject, w.Home.Name, "http", start, status) }()
		field, want := "Authorization", "Bearer "+token
		if header != "" {
			field, want = header, token
		}
		if r.Host != addr || r.URL.IsAbs() || r.Header.Get("Origin") != "" || len(r.Header.Values(field)) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get(field)), []byte(want)) != 1 {
			rw.WriteHeader(401)
			return
		}
		_, grants, err := guestapi.ResolveToolRoles(guestapi.ToolPolicyDir, w.Subject, false)
		clean := r.URL.Path == "/" || path.Clean(r.URL.Path) == strings.TrimSuffix(r.URL.Path, "/")
		if err != nil || !grants.Allows(w.Home) || r.Method == "CONNECT" || r.Header.Get("Upgrade") != "" ||
			!clean || strings.ContainsAny(r.URL.Path, "%\\") || !allowed.MatchString(r.Method+" "+r.URL.Path) {
			rw.WriteHeader(403)
			return
		}
		secret, err := w.secret()
		if err != nil || secret.URL != first.URL || secret.Scope != first.Scope {
			rw.WriteHeader(503)
			return
		}
		if w.Rule.RedactJSON && r.Body != http.NoBody {
			if err := redactBody(r); err != nil {
				rw.WriteHeader(400)
				return
			}
		}
		proxy := httputil.ReverseProxy{
			Transport: transport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0),
			Rewrite: func(p *httputil.ProxyRequest) {
				p.SetURL(target)
				p.Out.Header.Del("Authorization")
				p.Out.Header.Del("Proxy-Authorization")
				p.Out.Header.Del("Cookie")
				p.Out.Header.Del("X-HTTP-Method-Override")
				p.Out.Header.Del("X-Method-Override")
				p.Out.Header.Del("X-Original-URL")
				p.Out.Header.Del("X-Rewrite-URL")
				p.Out.Trailer = nil
				if header == "" {
					p.Out.Header.Set("Authorization", "Bearer "+secret.Key)
				} else {
					p.Out.Header.Set(header, secret.Key)
				}
			},
			ModifyResponse: func(resp *http.Response) error {
				if resp.StatusCode >= 300 && resp.StatusCode < 400 {
					return errors.New("redirect refused")
				}
				resp.Header.Del("Set-Cookie")
				resp.Header.Del(field)
				status = &resp.StatusCode
				return nil
			},
		}
		proxy.ServeHTTP(rw, r)
	})
	if err = json.NewEncoder(os.Stdout).Encode(map[string]string{"url": "http://" + addr, "token": token, "scope": first.Scope}); err != nil {
		return err
	}
	_ = os.Stdout.Close()
	server := http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 65536}
	// tini forwards SIGTERM to the entire process group. A normal shutdown
	// must not trigger the supervisor's worker-failure path.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	context.AfterFunc(ctx, func() { _ = server.Close() })
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
