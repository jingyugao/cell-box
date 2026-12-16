package guest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jingyugao/cell-box/internal/guestapi"
)

type Server struct {
	cfg                 guestapi.Config
	self                string
	launch              func(guestapi.Config) (*os.Process, error)
	launchPrepared      func(guestapi.Config) (*os.Process, error)
	workloadMu          sync.Mutex
	workloadChanging    bool
	workloadRunning     func() (bool, error)
	stopManagedWorkload func() error
	tools               map[string]compiledTool
	staged              bool
	mu                  sync.Mutex
	active              bool
	restoring           bool
	busy                int
	revision            string
	proc                *os.Process
	monitorWorkload     bool
	workloadFailed      bool
	proxyTransport      *http.Transport
	identityMu          sync.Mutex
	identity            string
	boxID               string
}

func NewServer(c guestapi.Config, self string, staged bool) (*Server, error) {
	tools, err := validateConfig(c)
	if err != nil {
		return nil, err
	}
	if !filepath.IsAbs(self) {
		return nil, errors.New("guest executable path must be absolute")
	}
	transport := &http.Transport{Proxy: nil, MaxIdleConns: 64, MaxIdleConnsPerHost: 8, IdleConnTimeout: 30 * time.Second, ResponseHeaderTimeout: 30 * time.Second}
	return &Server{
		cfg: c, self: self, tools: tools, staged: staged, proxyTransport: transport,
		identity: c.Env[guestapi.InstanceIDEnv], boxID: c.Env[guestapi.BoxIDEnv],
		launch: func(cfg guestapi.Config) (*os.Process, error) { return startWorkload(self, cfg) },
		launchPrepared: func(cfg guestapi.Config) (*os.Process, error) {
			p, _, err := spawnWorkload(self, cfg)
			return p, err
		},
	}, nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if instanceID := s.instanceID(); instanceID != "" {
			w.Header().Set(guestapi.InstanceIDHeader, instanceID)
		}
		s.mu.Lock()
		running, err := s.workloadAlive()
		failed := s.workloadChanging || s.workloadFailed || s.monitorWorkload && (err != nil || !running)
		s.mu.Unlock()
		if failed {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "workload failed"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/identity", s.identityHandler)
	mux.HandleFunc("GET /v1/ports/listening", s.portsListeningHandler)
	mux.HandleFunc("POST /v1/exec", s.execHandler)
	mux.HandleFunc("GET "+guestapi.ExecStreamPath, s.execStreamHandler)
	mux.HandleFunc("GET /v1/files", s.fileHandler)
	mux.HandleFunc("PUT /v1/files", s.fileHandler)
	mux.HandleFunc("GET /v1/archive", s.archiveHandler)
	mux.HandleFunc("POST /v1/restore", s.restoreHandler)
	mux.HandleFunc("PUT /v1/workload", s.updateWorkload)
	mux.HandleFunc("PUT "+guestapi.WorkloadSwitchPath, s.switchWorkload)
	mux.HandleFunc("GET "+guestapi.WorkloadSwitchPath, s.getWorkloadSwitch)
	mux.HandleFunc("POST "+guestapi.WorkloadSwitchPath+"/reconcile", s.reconcileWorkload)
	mux.HandleFunc("POST /v1/activate", s.activateHandler)
	mux.HandleFunc("POST /v1/quiesce", s.quiesceHandler)
	mux.HandleFunc("POST /v1/unquiesce", s.unquiesceHandler)
	mux.HandleFunc("PUT /v1/credentials/{slot}", s.credentialHandler)
	mux.HandleFunc("PUT /v1/credentials", s.credentialBatchHandler)
	mux.HandleFunc("POST /v1/tools/{id}", s.toolHandler)
	mux.HandleFunc("/proxy/", s.proxyHandler)
	return s.checkInstanceID(mux)
}

// workloadAlive is called with s.mu held. Managed workers ask the process owner.
func (s *Server) workloadAlive() (bool, error) {
	if !s.monitorWorkload {
		return false, nil
	}
	if s.workloadRunning != nil {
		return s.workloadRunning()
	}
	return trackedWorkloadRunning(s.proc), nil
}

func (s *Server) instanceID() string {
	s.identityMu.Lock()
	defer s.identityMu.Unlock()
	return s.identity
}

// identityHandler binds the Guest to a Box once. Repeating the same ID is
// accepted; a different one is refused, so a bound Guest never changes owner.
func (s *Server) identityHandler(w http.ResponseWriter, r *http.Request) {
	var req guestapi.IdentityRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.InstanceID == "" || len(req.InstanceID) > 128 {
		http.Error(w, "invalid instance ID", http.StatusBadRequest)
		return
	}
	boxID := r.Header.Get(guestapi.BoxIDHeader)
	if boxID != "" && !boxIDPattern.MatchString(boxID) {
		http.Error(w, "invalid box ID", http.StatusBadRequest)
		return
	}
	s.identityMu.Lock()
	if (s.identity != "" && s.identity != req.InstanceID) || (s.boxID != "" && s.boxID != boxID) {
		s.identityMu.Unlock()
		w.Header().Set(guestapi.InstanceMismatchHeader, "true")
		http.Error(w, "box instance mismatch", http.StatusConflict)
		return
	}
	s.identity = req.InstanceID
	s.boxID = boxID
	s.identityMu.Unlock()
	s.loadCredentialSources()
	recoverStaged := false
	if s.staged && s.cfg.WorkloadHotSwitch {
		j, err := readWorkloadJournal()
		recoverStaged = err != nil || j.Generation != 0
	}
	if (!s.staged || recoverStaged) && s.cfg.Env[guestapi.WorkloadReleasesEnv] != "" {
		if err := s.Activate(); err != nil && !s.cfg.WorkloadHotSwitch {
			http.Error(w, "cannot start selected workload", 500)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) checkInstanceID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/identity" {
			next.ServeHTTP(w, r)
			return
		}
		want := s.instanceID()
		got := r.Header.Get(guestapi.InstanceIDHeader)
		// Keep unaffiliated health probes usable, while checking any identity
		// the caller supplies and requiring it for all other routes.
		if r.URL.Path == "/healthz" && got == "" {
			next.ServeHTTP(w, r)
			return
		}
		if want == "" && got != "" {
			w.Header().Set(guestapi.InstanceUnboundHeader, "true")
			http.Error(w, "box instance not bound", http.StatusConflict)
			return
		}
		if got != want {
			w.Header().Set(guestapi.InstanceMismatchHeader, "true")
			http.Error(w, "box instance mismatch", http.StatusConflict)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	return decodeJSONLimit(w, r, v, 1<<20)
}
func decodeJSONLimit(w http.ResponseWriter, r *http.Request, v any, limit int64) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), 400)
		return false
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		http.Error(w, "trailing JSON", 400)
		return false
	}
	return true
}

func (s *Server) execHandler(w http.ResponseWriter, r *http.Request) {
	s.beginCommand()
	defer s.endCommand()
	var req guestapi.ExecRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	dir, err := workspaceDir(s.cfg.Workspace, req.Cwd)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	defer dir.Close()
	if imagePath := s.cfg.Env["PATH"]; imagePath != "" && req.Env["PATH"] == "" {
		if req.Env == nil {
			req.Env = make(map[string]string)
		}
		req.Env["PATH"] = imagePath
	}
	result, err := run(r.Context(), s.self, s.cfg.Agent, req.Argv, dir.Name(), "/home/agent", req.Env, req.TimeoutMS)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	writeJSON(w, 200, result)
}

func (s *Server) toolHandler(w http.ResponseWriter, r *http.Request) {
	s.beginCommand()
	defer s.endCommand()
	id := r.PathValue("id")
	t, ok := s.tools[id]
	var exitCode *int
	started := time.Now()
	source := "api"
	if r.Context().Value(localToolKey{}) == true {
		source = "socket"
	}
	defer func() { auditTool(s.cfg.ToolSubject, id, source, started, exitCode) }()
	if !ok {
		http.NotFound(w, r)
		return
	}
	var req guestapi.ToolRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	result, err := s.runTool(r.Context(), t, req)
	if errors.Is(err, errToolDenied) {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	exitCode = &result.ExitCode
	writeJSON(w, 200, result)
}

func (s *Server) credentialHandler(w http.ResponseWriter, r *http.Request) {
	s.beginCommand()
	defer s.endCommand()
	slot := r.PathValue("slot")
	if !namePattern.MatchString(slot) {
		http.Error(w, "invalid slot", 400)
		return
	}
	if err := writeCredential(debugRoot, slot, http.MaxBytesReader(w, r.Body, 1<<20), s.cfg.Debug); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) credentialBatchHandler(w http.ResponseWriter, r *http.Request) {
	s.beginCommand()
	defer s.endCommand()
	var batch guestapi.CredentialBatch
	if !decodeJSONLimit(w, r, &batch, 3<<20) {
		return
	}
	defer func() {
		for _, data := range batch.Slots {
			clear(data)
		}
	}()
	if err := batch.Validate(); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := writeCredentialBatch(debugRoot, batch, s.cfg.Debug); err != nil {
		http.Error(w, "credential batch write failed", 500)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) proxyHandler(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/proxy/")
	p, sub, ok := strings.Cut(rest, "/")
	if !ok {
		p = rest
		sub = ""
	}
	escapedRest := strings.TrimPrefix(r.URL.EscapedPath(), "/proxy/")
	escapedPort, escapedSub, hasEscapedSub := strings.Cut(escapedRest, "/")
	port, err := strconv.Atoi(p)
	if err != nil || port < 1 || port > 65535 || port == guestapi.Port || p != strconv.Itoa(port) || escapedPort != p || hasEscapedSub != ok {
		http.Error(w, "invalid proxy port", 400)
		return
	}
	target := &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", p)}
	proxy := httputil.NewSingleHostReverseProxy(target)
	old := proxy.Director
	proxy.Director = func(out *http.Request) {
		out.URL.Path = "/" + sub
		out.URL.RawPath = ""
		if hasEscapedSub {
			out.URL.RawPath = "/" + escapedSub
		}
		out.RequestURI = ""
		out.Header.Del("Proxy-Authorization")
		for name := range out.Header {
			if strings.HasPrefix(strings.ToLower(name), "x-cellbox-") {
				out.Header.Del(name)
			}
		}
		out.Header.Del("Forwarded")
		out.Header.Del("X-Forwarded-For")
		out.Header.Del("X-Forwarded-Host")
		out.Header.Del("X-Forwarded-Proto")
		old(out)
		out.Host = target.Host
	}
	proxy.Transport = s.proxyTransport
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { http.Error(w, "upstream unavailable", 502) }
	proxy.ServeHTTP(w, r)
}

func (s *Server) Start() error {
	s.loadCredentialSources()
	// Warm and cold resumable guests receive their Box identity after boot.
	if s.staged || (s.cfg.Env[guestapi.WorkloadReleasesEnv] != "" && s.instanceID() == "") {
		if s.cfg.WorkloadHotSwitch {
			j, err := readWorkloadJournal()
			if err != nil || j.Generation != 0 {
				// A restarted Guest awaits Box binding before recovery.
				s.mu.Lock()
				s.workloadFailed = true
				s.mu.Unlock()
			}
		}
		return nil
	}
	err := s.Activate()
	if s.cfg.WorkloadHotSwitch {
		// Keep the recovery API reachable when the selected workload fails.
		if err != nil {
			slog.Error("cannot activate selected workload", "error", err)
		}
		return nil
	}
	return err
}

func (s *Server) activateHandler(w http.ResponseWriter, r *http.Request) {
	if err := s.Activate(); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) Activate() error {
	s.workloadMu.Lock()
	defer s.workloadMu.Unlock()
	if s.cfg.WorkloadHotSwitch {
		return s.activateHotWorkload()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active || s.restoring {
		if s.active {
			running, err := s.workloadAlive()
			if s.workloadFailed || s.monitorWorkload && (err != nil || !running) {
				return errors.New("workload has exited")
			}
			return nil
		}
		return errors.New("restore in progress")
	}
	cfg, revision, v2, err := s.selectedWorkload()
	if err != nil {
		return err
	}
	if len(cfg.Command) == 0 {
		if v2 {
			if err := setupSelectedRelease(s.self, cfg, filepath.Join(cfg.Env[guestapi.WorkloadReleasesEnv], "versions", revision)); err != nil {
				return err
			}
		}
		s.revision = revision
		s.active = true
		return nil
	}
	// StartWorkload retains the process and reports a startup failure immediately.
	p, err := s.launch(cfg)
	if err != nil {
		return err
	}
	s.proc, s.revision, s.monitorWorkload = p, revision, v2
	s.active = true
	return nil
}

func (s *Server) ListenAndServe() error {
	if err := serveLocalTools(s.cfg, s.self, s.beginCommand, s.endCommand); err != nil {
		return err
	}
	if err := s.Start(); err != nil {
		return err
	}
	if err := s.startToolSocket(); err != nil {
		return err
	}
	server := &http.Server{Addr: fmt.Sprintf("0.0.0.0:%d", guestapi.Port), Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	return server.ListenAndServe()
}

func (s *Server) Shutdown() {
	s.proxyTransport.CloseIdleConnections()
	s.workloadMu.Lock()
	defer s.workloadMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.proc != nil {
		_ = stopWorkload(s.proc)
	}
}

func (s *Server) beginCommand() {
	s.mu.Lock()
	s.busy++
	s.mu.Unlock()
}
func (s *Server) endCommand() { s.mu.Lock(); s.busy--; s.mu.Unlock() }
func (s *Server) quiesceHandler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.workloadChanging || s.busy > 0 || r.Context().Value(pendingWorkKey{}) == true {
		http.Error(w, "guest has active commands", 409)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func (s *Server) unquiesceHandler(w http.ResponseWriter, r *http.Request) {
	// Keep this endpoint for clients that still send it after restoring older
	// checkpoints. Readiness does not depend on this request.
	w.WriteHeader(http.StatusNoContent)
}
