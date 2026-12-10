package guest

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jingyugao/cell-box/api/agentconfig"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/agents"
	"github.com/jingyugao/cell-box/internal/archivelimits"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
	"sigs.k8s.io/yaml/goyaml.v3"
)

func testConfig(t *testing.T) guestapi.Config {
	t.Helper()
	c := guestapi.DefaultConfig()
	c.Workspace = t.TempDir()
	c.Agent = guestapi.Identity{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	c.Debug = guestapi.Identity{UID: c.Agent.UID + 1, GID: c.Agent.GID + 1}
	return c
}

func request(h http.Handler, method, path string, body io.Reader) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, body)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestConfigAndPaths(t *testing.T) {
	c := testConfig(t)
	c.Debug.UID = c.Agent.UID
	if _, err := validateConfig(c); err == nil {
		t.Fatal("duplicate UID accepted")
	}
	c.Debug.UID++
	c.Workspace = "/var/lib/cellbox"
	if _, err := validateConfig(c); err == nil {
		t.Fatal("workspace could include debug credentials")
	}
	c.Workspace = t.TempDir()
	c.Tools = []guestapi.Tool{{ID: "git", Executable: "/bin/sh"}}
	if _, err := validateConfig(c); err == nil {
		t.Fatal("tool outside protected directory accepted")
	}
	for _, p := range []string{"../secret", "a/../b", "/etc/passwd", "a//b", "a/./b"} {
		if _, err := cleanRelative(p, false); err == nil {
			t.Errorf("accepted %q", p)
		}
	}
	root := t.TempDir()
	if err := os.Symlink("/etc", filepath.Join(root, "outside")); err != nil {
		t.Fatal(err)
	}
	if _, err := openWorkspace(root, "outside/passwd", os.O_RDONLY, 0); err == nil {
		t.Fatal("symlink traversal accepted")
	}
	if err := ensureDir(filepath.Join(root, "outside", "new"), os.Getuid(), os.Getgid(), 0700); err == nil {
		t.Fatal("symlinked directory accepted")
	}
}

func TestExplicitRootDebugAndOmittedIdentity(t *testing.T) {
	var c guestapi.Config
	if err := json.Unmarshal([]byte(`{"workspace":"/workspace"}`), &c); err != nil {
		t.Fatal(err)
	}
	if c.Debug != guestapi.DefaultConfig().Debug {
		t.Fatal("omitted debug identity lost non-root default")
	}
	if err := json.Unmarshal([]byte(`{"workspace":"/workspace","debug":{"uid":0,"gid":0}}`), &c); err != nil {
		t.Fatal(err)
	}
	if c.Debug != (guestapi.Identity{}) {
		t.Fatal("explicit root debug identity was replaced")
	}
	if _, err := validateConfig(c); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"unknown":true}`), &c); err == nil {
		t.Fatal("unknown guest configuration field accepted")
	}
}

func TestAccountConflicts(t *testing.T) {
	id := guestapi.Identity{UID: 11000, GID: 11000}
	for _, passwd := range []string{
		"other:x:11000:11000::/home/other:/sbin/nologin\n",
		"cellbox-agent:x:11001:11000::/home/agent:/sbin/nologin\n",
		"cellbox-agent:x:11000:11000::/home/agent:/bin/sh\n",
	} {
		if _, err := checkPasswd(strings.NewReader(passwd), "cellbox-agent", id, "/home/agent"); err == nil {
			t.Errorf("accepted conflicting account %q", passwd)
		}
	}
	if _, err := checkGroup(strings.NewReader("other:x:11000:\n"), "cellbox-agent", 11000); err == nil {
		t.Fatal("accepted conflicting group ID")
	}
	if found, err := checkPasswd(strings.NewReader("cellbox-agent:x:11000:11000::/home/agent:/sbin/nologin\n"), "cellbox-agent", id, "/home/agent"); err != nil || !found {
		t.Fatalf("idempotent account failed: %v", err)
	}
}

func TestScratchAccountFileAndDirectories(t *testing.T) {
	root := t.TempDir()
	uid := uint32(os.Getuid())
	etc := filepath.Join(root, "etc")
	if err := ensureDir(etc, os.Getuid(), os.Getgid(), 0755); err != nil {
		t.Fatal(err)
	}
	f, err := openAccountFile(filepath.Join(etc, "passwd"), uid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("guest:x:11000:11000::/home/guest:/sbin/nologin\n"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(etc, "passwd"))
	if err != nil || fi.Mode().Perm() != 0644 {
		t.Fatalf("created account file: %v %v", fi, err)
	}
	if err := os.Symlink("passwd", filepath.Join(etc, "group")); err != nil {
		t.Fatal(err)
	}
	if _, err := openAccountFile(filepath.Join(etc, "group"), uid); err == nil {
		t.Fatal("symlinked account file accepted")
	}
	home := filepath.Join(root, "home", "agent")
	if err := ensureDir(home, os.Getuid(), os.Getgid(), 0750); err != nil {
		t.Fatal(err)
	}
	parent, err := os.Stat(filepath.Dir(home))
	if err != nil || parent.Mode().Perm() != 0755 {
		t.Fatalf("new parent not traversable: %v %v", parent, err)
	}
}

func TestDebugHostHomeMustBePrivate(t *testing.T) {
	home := t.TempDir()
	debug := guestapi.Identity{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	for _, mode := range []os.FileMode{0755, 0710} {
		if err := os.Chmod(home, mode); err != nil {
			t.Fatal(err)
		}
		if err := validateDebugHome(home, debug); err == nil || !strings.Contains(err.Error(), "0700") {
			t.Fatalf("mode %o accepted or unclear error: %v", mode, err)
		}
	}
	if err := os.Chmod(home, 0700); err != nil {
		t.Fatal(err)
	}
	if err := validateDebugHome(home, debug); err != nil {
		t.Fatalf("private debug home rejected: %v", err)
	}
	if err := validateDebugHome(home, guestapi.Identity{}); err != nil {
		t.Fatalf("root debug cannot use publishing-service owned home: %v", err)
	}
	if err := validateDebugHome(home, guestapi.Identity{UID: debug.UID + 1, GID: debug.GID + 1}); err == nil {
		t.Fatal("non-root debug accepted another identity's home")
	}
}

func TestCredentialWriteIsPrivateAndAtomic(t *testing.T) {
	root := t.TempDir()
	id := guestapi.Identity{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	if err := writeCredential(root, "key", strings.NewReader("first"), id); err != nil {
		t.Fatal(err)
	}
	if err := writeCredential(root, "key", strings.NewReader("second"), id); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(root, "key"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0600 {
		t.Fatalf("credential mode %o", fi.Mode().Perm())
	}
	b, err := os.ReadFile(filepath.Join(root, "key"))
	if err != nil || string(b) != "second" {
		t.Fatalf("credential content %q %v", b, err)
	}
	if err := writeCredential(root, "../key", strings.NewReader("x"), id); err == nil {
		t.Fatal("unsafe slot accepted")
	}
}

func TestCredentialBatchValidatesBeforeWritingAndSupportsLargeFiles(t *testing.T) {
	root := t.TempDir()
	id := guestapi.Identity{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	bad := guestapi.CredentialBatch{Slots: map[string][]byte{"valid": []byte("ok"), "../bad": []byte("bad")}}
	if err := writeCredentialBatch(root, bad, id); err == nil {
		t.Fatal("invalid batch accepted")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatal("invalid batch wrote credentials")
	}
	batch := guestapi.CredentialBatch{Slots: map[string][]byte{"first": bytes.Repeat([]byte("x"), 80<<10), "second": {0, 1, 255}}}
	if err := writeCredentialBatch(root, batch, id); err != nil {
		t.Fatal(err)
	}
	for name, data := range batch.Slots {
		actual, err := os.ReadFile(filepath.Join(root, name))
		if err != nil || !bytes.Equal(actual, data) {
			t.Fatalf("incorrect batch slot %s", name)
		}
		info, err := os.Stat(filepath.Join(root, name))
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatalf("unsafe batch slot %s", name)
		}
	}
}

func TestAnonymousFilesArchiveRestore(t *testing.T) {
	c := testConfig(t)
	s, err := NewServer(c, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	if got := request(h, "GET", "/healthz", nil).Code; got != 200 {
		t.Fatalf("health: %d", got)
	}
	if got := request(h, "PUT", "/v1/files?path=../bad", strings.NewReader("bad")).Code; got != 400 {
		t.Fatalf("traversal: %d", got)
	}
	if got := request(h, "PUT", "/v1/files?path=hello.txt", strings.NewReader("hello")).Code; got != 204 {
		t.Fatalf("put: %d", got)
	}
	if got := request(h, "GET", "/v1/files?path=hello.txt", nil); got.Code != 200 || got.Body.String() != "hello" {
		t.Fatalf("get: %d %q", got.Code, got.Body.String())
	}
	a := request(h, "GET", "/v1/archive", nil)
	if a.Code != 200 {
		t.Fatalf("archive: %d %s", a.Code, a.Body.String())
	}
	other := testConfig(t)
	restore, err := NewServer(other, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	if got := request(restore.Handler(), "POST", "/v1/restore", bytes.NewReader(a.Body.Bytes())).Code; got != 204 {
		t.Fatalf("restore: %d", got)
	}
	b, err := os.ReadFile(filepath.Join(other.Workspace, "hello.txt"))
	if err != nil || string(b) != "hello" {
		t.Fatalf("restored: %q %v", b, err)
	}
	if got := request(restore.Handler(), "POST", "/v1/restore", bytes.NewReader(a.Body.Bytes())).Code; got != 409 {
		t.Fatalf("nonempty restore: %d", got)
	}
}

func TestArchiveRoundTripsEntryLargerThanFileTransferLimit(t *testing.T) {
	const size = int64(64<<20) + 1
	config := testConfig(t)
	large := filepath.Join(config.Workspace, "large.bin")
	f, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("tail"), size-4); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	source, err := NewServer(config, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	captured := request(source.Handler(), "GET", "/v1/archive", nil)
	if captured.Code != http.StatusOK {
		t.Fatalf("capture: %d %s", captured.Code, captured.Body.String())
	}

	restoreConfig := testConfig(t)
	restored, err := NewServer(restoreConfig, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	response := request(restored.Handler(), "POST", "/v1/restore", bytes.NewReader(captured.Body.Bytes()))
	if response.Code != http.StatusNoContent {
		t.Fatalf("restore: %d %s", response.Code, response.Body.String())
	}
	info, err := os.Stat(filepath.Join(restoreConfig.Workspace, "large.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != size {
		t.Fatalf("restored large file size: got %d want %d", info.Size(), size)
	}
	restoredFile, err := os.Open(filepath.Join(restoreConfig.Workspace, "large.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer restoredFile.Close()
	tail := make([]byte, 4)
	if _, err := restoredFile.ReadAt(tail, size-4); err != nil || string(tail) != "tail" {
		t.Fatalf("large file was truncated or corrupted: %q %v", tail, err)
	}
}

func TestArchiveRejectsEntryOverConfiguredLimit(t *testing.T) {
	c := testConfig(t)
	f, err := os.Create(filepath.Join(c.Workspace, "oversized.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(archivelimits.MaxEntryBytes + 1); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()
	s, err := NewServer(c, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if got := recover(); got != http.ErrAbortHandler {
				t.Fatalf("oversized archive export must abort: %v", got)
			}
		}()
		request(s.Handler(), "GET", "/v1/archive", nil)
	}()
	var body bytes.Buffer
	gz := gzip.NewWriter(&body)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "oversized.bin", Mode: 0640, Typeflag: tar.TypeReg, Size: archivelimits.MaxEntryBytes + 1}); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	destination := testConfig(t)
	restore, err := NewServer(destination, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	response := request(restore.Handler(), "POST", "/v1/restore", bytes.NewReader(body.Bytes()))
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "unsupported archive entry") {
		t.Fatalf("oversized restore header must be rejected: %d %s", response.Code, response.Body.String())
	}
	if _, err := os.Stat(filepath.Join(destination.Workspace, "oversized.bin")); !os.IsNotExist(err) {
		t.Fatalf("oversized restore must not create the file: %v", err)
	}
}

func TestRestoreRejectsTraversal(t *testing.T) {
	c := testConfig(t)
	s, _ := NewServer(c, "/bin/true", true)
	var body bytes.Buffer
	gz := gzip.NewWriter(&body)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "../outside", Mode: 0644, Typeflag: tar.TypeReg, Size: 1})
	_, _ = tw.Write([]byte("x"))
	_ = tw.Close()
	_ = gz.Close()
	if got := request(s.Handler(), "POST", "/v1/restore", &body); got.Code != 400 {
		t.Fatalf("traversal restore: %d %s", got.Code, got.Body.String())
	}
}

func TestIdleCheckDoesNotGateExecAndToolArguments(t *testing.T) {
	c := testConfig(t)
	c.Tools = []guestapi.Tool{{ID: "safe", Executable: "/opt/cellbox/tools/safe", InputPatterns: []string{`[a-z]+`}}}
	s, err := NewServer(c, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	tool := s.tools["safe"]
	if _, err := s.runTool(context.Background(), tool, guestapi.ToolRequest{Args: []string{"bad;echo"}}); err == nil {
		t.Fatal("unsafe argument accepted")
	}
	s.busy = 1
	if got := request(s.Handler(), "POST", "/v1/quiesce", nil).Code; got != 409 {
		t.Fatalf("busy quiesce: %d", got)
	}
	s.busy = 0
	// During a handoff the supervisor can still have a command on the old worker.
	quiesce := httptest.NewRequest("POST", "/v1/quiesce", nil)
	quiesce.Header.Set(workerBusyHeader, "1")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, quiesce)
	if w.Code != 204 {
		t.Fatalf("public header overrode the idle check: %d", w.Code)
	}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, quiesce.WithContext(context.WithValue(quiesce.Context(), pendingWorkKey{}, true)))
	if w.Code != 409 {
		t.Fatalf("draining command was missed during handoff: %d", w.Code)
	}
	if got := request(s.Handler(), "POST", "/v1/quiesce", nil).Code; got != 204 {
		t.Fatalf("quiesce: %d", got)
	}
	if got := request(s.Handler(), "POST", "/v1/exec", strings.NewReader(`{"argv":["/bin/true"]}`)).Code; got != 200 {
		t.Fatalf("exec after idle check: %d", got)
	}
	if got := request(s.Handler(), "POST", "/v1/unquiesce", nil).Code; got != 204 {
		t.Fatalf("unquiesce: %d", got)
	}
}

func TestPortsListeningEndpoint(t *testing.T) {
	c := testConfig(t)
	s, err := NewServer(c, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_, portString, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portString)
	if err != nil {
		t.Fatal(err)
	}
	response := request(s.Handler(), "GET", fmt.Sprintf("/v1/ports/listening?ports=%d", port), nil)
	if response.Code != http.StatusOK {
		t.Fatalf("port inspection status: %d: %s", response.Code, response.Body.String())
	}
	var state listeningPorts
	if err := json.Unmarshal(response.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if len(state.Listening) != 1 || state.Listening[0] != port || len(state.Missing) != 0 {
		t.Fatalf("unexpected listening-port result: %+v", state)
	}
	for _, path := range []string{"/v1/ports/listening", "/v1/ports/listening?ports=0", "/v1/ports/listening?ports=80,80"} {
		if got := request(s.Handler(), "GET", path, nil).Code; got != http.StatusBadRequest {
			t.Errorf("invalid port query %q status: %d", path, got)
		}
	}
}

func TestPassThroughToolArguments(t *testing.T) {
	c := testConfig(t)
	c.Tools = []guestapi.Tool{{ID: "proxy", Executable: "/opt/cellbox/tools/proxy", PassThroughArgs: true}}
	tools, err := validateConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	proxy := tools["proxy"]
	for _, args := range [][]string{nil, {"status"}, {"--format", `{"path":"a b"}`, "with spaces"}, {strings.Repeat("x", 8192)}} {
		if err := validateToolArgs(proxy, args); err != nil {
			t.Fatalf("rejected valid arguments %q: %v", args, err)
		}
	}
	for _, args := range [][]string{{strings.Repeat("x", 8193)}, {strings.Repeat("x", 8192), "x"}, {"a\x00b"}, make([]string, 33)} {
		if err := validateToolArgs(proxy, args); err == nil {
			t.Fatalf("accepted invalid arguments %q", args)
		}
	}
	c.Tools[0].InputPatterns = []string{`[a-z]+`}
	if _, err := validateConfig(c); err == nil {
		t.Fatal("combined pass-through and input patterns accepted")
	}
	c.Tools[0].PassThroughArgs = false
	tools, err = validateConfig(c)
	if err != nil {
		t.Fatal(err)
	}
	legacy := tools["proxy"]
	for _, args := range [][]string{nil, {"one", "two"}} {
		if err := validateToolArgs(legacy, args); err == nil {
			t.Fatalf("accepted incorrect pattern count %q", args)
		}
	}
	if err := validateToolArgs(legacy, []string{"ok"}); err != nil {
		t.Fatalf("rejected matching legacy argument: %v", err)
	}
	if err := validateToolArgs(legacy, []string{"ok;echo"}); err == nil {
		t.Fatal("accepted nonmatching legacy argument")
	}
}

func TestIdleGuestActivation(t *testing.T) {
	c := testConfig(t)
	s, err := NewServer(c, "/bin/true", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.Activate(); err != nil {
		t.Fatal("activation must be idempotent:", err)
	}
	if !s.active {
		t.Fatal("idle guest not active")
	}
}

func TestProxyUpstreamAuthorization(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"authorization": r.Header.Get("Authorization"), "path": r.URL.Path, "escapedPath": r.URL.EscapedPath(), "method": r.Method, "remoteAddr": r.RemoteAddr})
	}))
	defer up.Close()
	_, p, _ := net.SplitHostPort(strings.TrimPrefix(up.URL, "http://"))
	c := testConfig(t)
	s, _ := NewServer(c, "/bin/true", true)
	r := httptest.NewRequest("POST", "/proxy/"+p+"/api/items?x=1", strings.NewReader("body"))
	r.Header.Set("Authorization", "Bearer app")
	r.Header.Set("X-Cellbox-Upstream-Authorization", "Bearer spoofed")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("proxy: %d %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"authorization":"Bearer app"`) || !strings.Contains(w.Body.String(), `"path":"/api/items"`) {
		t.Fatalf("proxy did not preserve target request: %s", w.Body.String())
	}
	escaped := request(s.Handler(), "GET", "/proxy/"+p+"/api%2Fitems", nil)
	if escaped.Code != 200 || !strings.Contains(escaped.Body.String(), `"escapedPath":"/api%2Fitems"`) {
		t.Fatalf("escaped path changed: %d %s", escaped.Code, escaped.Body.String())
	}
	if got := request(s.Handler(), "GET", "/proxy/40000/", nil).Code; got != 400 {
		t.Fatalf("control port forwarded: %d", got)
	}
	first := request(s.Handler(), "GET", "/proxy/"+p+"/reuse-one", nil)
	second := request(s.Handler(), "GET", "/proxy/"+p+"/reuse-two", nil)
	var a, b map[string]string
	if first.Code != 200 || second.Code != 200 || json.Unmarshal(first.Body.Bytes(), &a) != nil || json.Unmarshal(second.Body.Bytes(), &b) != nil || a["remoteAddr"] == "" || a["remoteAddr"] != b["remoteAddr"] {
		t.Fatalf("proxy did not reuse upstream connection: first=%s second=%s", first.Body.String(), second.Body.String())
	}
	s.Shutdown()
}

func TestProxyWebSocketUpgrade(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "websocket" {
			http.Error(w, "missing upgrade", 400)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unavailable", 500)
			return
		}
		c, b, err := hj.Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = b.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		_ = b.Flush()
		buf := make([]byte, 4)
		if _, err := io.ReadFull(c, buf); err == nil {
			_, _ = c.Write(buf)
		}
	}))
	defer up.Close()
	_, p, _ := net.SplitHostPort(strings.TrimPrefix(up.URL, "http://"))
	cfg := testConfig(t)
	s, _ := NewServer(cfg, "/bin/true", true)
	guest := httptest.NewServer(s.Handler())
	defer guest.Close()
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(guest.URL, "http://"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = fmt.Fprintf(conn, "GET /proxy/%s/ws HTTP/1.1\r\nHost: guest\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n", p)
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 101 {
		t.Fatalf("upgrade status %d", resp.StatusCode)
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	if _, err := io.ReadFull(br, b); err != nil || string(b) != "ping" {
		t.Fatalf("upgrade payload %q %v", b, err)
	}
}

func TestRunTimeoutAndOutput(t *testing.T) {
	if testing.Short() {
		t.Skip("builds guest executable")
	}
	bin := filepath.Join(t.TempDir(), "cellbox-container-agent")
	b := exec.Command("go", "build", "-o", bin, "github.com/jingyugao/cell-box/cmd/cellbox-container-agent")
	if out, err := b.CombinedOutput(); err != nil {
		t.Fatalf("build guest: %v: %s", err, out)
	}
	id := guestapi.Identity{UID: uint32(os.Getuid()), GID: uint32(os.Getgid())}
	ctx := context.Background()
	dir := t.TempDir()
	d, err := workspaceDir(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	r, err := run(ctx, bin, id, []string{"/bin/echo", "ok"}, d.Name(), dir, nil, 1000)
	if err != nil || r.Stdout != "ok\n" || r.ExitCode != 0 {
		t.Fatalf("exec: %+v %v", r, err)
	}
	r, err = run(ctx, bin, id, []string{"/bin/cat", "/proc/self/status"}, dir, dir, nil, 1000)
	if err != nil || !strings.Contains(r.Stdout, "NoNewPrivs:\t1") {
		t.Fatalf("no-new-privileges not set: %v", err)
	}
	start := time.Now()
	r, err = run(ctx, bin, id, []string{"/bin/sh", "-c", "sleep 5"}, dir, dir, nil, 100)
	if err != nil || r.ExitCode != 124 || time.Since(start) > 2*time.Second {
		t.Fatalf("timeout: %+v %v", r, err)
	}
	r, err = run(ctx, bin, id, []string{"/bin/sh", "-c", "head -c 1100000 /dev/zero"}, dir, dir, nil, 3000)
	if err != nil || !r.Truncated || len(r.Stdout) != maxOutput {
		t.Fatalf("bounded output: len=%d trunc=%v err=%v", len(r.Stdout), r.Truncated, err)
	}
	if _, err := exec.LookPath("setsid"); err == nil {
		start = time.Now()
		r, err = run(ctx, bin, id, []string{"/bin/sh", "-c", "setsid /bin/sh -c 'sleep 2' & exit 0"}, dir, dir, nil, 5000)
		if err != nil || r.ExitCode != 0 || !r.Truncated || time.Since(start) > 2500*time.Millisecond {
			t.Fatalf("inherited output pipes were not bounded: %+v %v elapsed=%s", r, err, time.Since(start))
		}
		start = time.Now()
		r, err = run(ctx, bin, id, []string{"/bin/sh", "-c", "setsid /bin/sh -c 'sleep 3' & sleep 5"}, dir, dir, nil, 100)
		if err != nil || r.ExitCode != 124 || !r.Truncated || time.Since(start) > 2500*time.Millisecond {
			t.Fatalf("escaped process held timed-out command open: %+v %v elapsed=%s", r, err, time.Since(start))
		}
	}
}

// A request meant for another Box must never run here, even if the address was
// reused. Only an unaffiliated health probe may omit the identity.
func TestRequestsForAnotherBoxAreRejected(t *testing.T) {
	c := testConfig(t)
	c.Env = map[string]string{guestapi.InstanceIDEnv: "guest-1"}
	s, err := NewServer(c, "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	call := func(method, path, id string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		if id != "" {
			r.Header.Set(guestapi.InstanceIDHeader, id)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := call("GET", "/healthz", ""); w.Code != 200 || w.Header().Get(guestapi.InstanceIDHeader) != "guest-1" {
		t.Fatalf("anonymous probe must work and advertise the identity: %d %v", w.Code, w.Header())
	}
	if w := call("GET", "/healthz", "guest-1"); w.Code != 200 {
		t.Fatalf("matching health check: %d", w.Code)
	}
	for _, tc := range []struct{ path, id string }{
		{"/healthz", "guest-2"},
		{"/v1/ports/listening?ports=1", ""},
		{"/v1/ports/listening?ports=1", "guest-2"},
	} {
		w := call("GET", tc.path, tc.id)
		if w.Code != http.StatusConflict || w.Header().Get(guestapi.InstanceMismatchHeader) != "true" {
			t.Fatalf("%s as %q: %d %v", tc.path, tc.id, w.Code, w.Header())
		}
	}
	if w := call("GET", "/v1/ports/listening?ports=1", "guest-1"); w.Code == http.StatusConflict {
		t.Fatalf("matching identity was rejected: %d", w.Code)
	}
}

// A fresh Guest has no identity. It must say so (so the caller can bind it),
// bind exactly once, and keep refusing every other Box afterwards.
func TestGuestIsBoundOnceThroughTheIdentityEndpoint(t *testing.T) {
	s, err := NewServer(testConfig(t), "/bin/true", true)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	call := func(method, path, id, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if id != "" {
			r.Header.Set(guestapi.InstanceIDHeader, id)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := call("GET", "/healthz", "", ""); w.Code != 200 {
		t.Fatalf("anonymous probe of an unbound Guest: %d", w.Code)
	}
	if w := call("GET", "/healthz", "guest-1", ""); w.Code != http.StatusConflict || w.Header().Get(guestapi.InstanceUnboundHeader) != "true" {
		t.Fatalf("an unbound Guest must report that it is unbound: %d %v", w.Code, w.Header())
	}
	if w := call("POST", "/v1/identity", "", `{"instanceId":"guest-1"}`); w.Code != 200 {
		t.Fatalf("bind: %d %s", w.Code, w.Body)
	}
	if w := call("POST", "/v1/identity", "", `{"instanceId":"guest-1"}`); w.Code != 200 {
		t.Fatalf("binding the same ID again must be accepted: %d", w.Code)
	}
	if w := call("POST", "/v1/identity", "", `{"instanceId":"guest-2"}`); w.Code != http.StatusConflict {
		t.Fatalf("a bound Guest changed owner: %d", w.Code)
	}
	if w := call("GET", "/healthz", "guest-1", ""); w.Code != 200 || w.Header().Get(guestapi.InstanceIDHeader) != "guest-1" {
		t.Fatalf("bound health check: %d %v", w.Code, w.Header())
	}
	if w := call("GET", "/healthz", "guest-2", ""); w.Code != http.StatusConflict || w.Header().Get(guestapi.InstanceMismatchHeader) != "true" {
		t.Fatalf("another Box's request after binding: %d %v", w.Code, w.Header())
	}
}

func TestIndependentPlatformSelection(t *testing.T) {
	root := t.TempDir()
	platform := filepath.Join(root, "platform")
	harness := filepath.Join(root, "harness-runtime")
	h := strings.Repeat("a", 64)
	p1, p2 := strings.Repeat("b", 64), strings.Repeat("c", 64)
	for _, dir := range []string{filepath.Join(platform, "boxes"), filepath.Join(harness, "boxes"), filepath.Join(harness, "versions", h)} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(harness, "versions", h, "launch"), []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(harness, "boxes", "box-one"), []byte(h), 0644); err != nil {
		t.Fatal(err)
	}
	s := &Server{boxID: "box-one", revision: h, cfg: guestapi.Config{Env: map[string]string{
		guestapi.WorkloadReleasesEnv: harness, guestapi.PlatformReleasesEnv: platform,
	}}}
	for _, version := range []string{p1, p2} {
		pin := filepath.Join(platform, "boxes", "box-one")
		if err := os.Symlink("../versions/"+version, pin+".next"); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(pin+".next", pin); err != nil {
			t.Fatal(err)
		}
		directory, revision, err := s.toolRelease()
		if err != nil || directory != platform || revision != version {
			t.Fatalf("tool selection %q %q: %v", directory, revision, err)
		}
		cfg, revision, _, err := s.selectedWorkload()
		if err != nil || revision != h || cfg.Env[guestapi.BoxIDEnv] != s.boxID {
			t.Fatalf("workload selection %q: %v", revision, err)
		}
	}
}

func TestPinnedHarnessIgnoresMutableWorkloadSelection(t *testing.T) {
	root := t.TempDir()
	pinned, other := strings.Repeat("a", 64), strings.Repeat("b", 64)
	entry := filepath.Join(root, "versions", pinned, "launch")
	if err := os.MkdirAll(filepath.Dir(entry), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entry, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "boxes"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{"current", filepath.Join("boxes", "box-one")} {
		if err := os.WriteFile(filepath.Join(root, file), []byte(other), 0644); err != nil {
			t.Fatal(err)
		}
	}
	s := &Server{boxID: "box-one", cfg: guestapi.Config{
		Command: []string{guestapi.Binary, "mounted-workload"}, HarnessRevision: pinned,
		Env: map[string]string{guestapi.WorkloadReleasesEnv: root, guestapi.ReleaseToolsEnv: "tool"},
	}}
	cfg, revision, _, err := s.selectedWorkload()
	if err != nil || revision != pinned || len(cfg.Command) != 1 || cfg.Command[0] != entry {
		t.Fatalf("pinned workload selected %q with command %v: %v", revision, cfg.Command, err)
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.selectedWorkload(); !os.IsNotExist(err) {
		t.Fatalf("missing pinned workload must fail: %v", err)
	}
}

func TestHotSwitchSelectorIgnoresLegacyAndRequiresControlPlane(t *testing.T) {
	root := t.TempDir()
	pinned, active := strings.Repeat("a", 64), strings.Repeat("b", 64)
	for _, revision := range []string{pinned, active} {
		entry := filepath.Join(root, "versions", revision, "launch")
		if err := os.MkdirAll(filepath.Dir(entry), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(entry, []byte("#!/bin/sh\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	legacy := filepath.Join(root, "boxes")
	selector := filepath.Join(root, "cellbox", "boxes")
	if err := os.MkdirAll(legacy, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacy, "box-one"), []byte(active), 0644); err != nil {
		t.Fatal(err)
	}
	s := &Server{boxID: "box-one", cfg: guestapi.Config{Command: []string{guestapi.Binary, "mounted-workload"}, HarnessRevision: pinned, WorkloadHotSwitch: true, Env: map[string]string{guestapi.WorkloadReleasesEnv: root}}}
	if _, _, _, err := s.selectedWorkloadAt(selector); err == nil {
		t.Fatal("missing control-plane selector accepted")
	}
	if err := os.MkdirAll(selector, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(selector, "box-one"), []byte(pinned), 0644); err != nil {
		t.Fatal(err)
	}
	_, revision, _, err := s.selectedWorkloadAt(selector)
	if err != nil || revision != pinned {
		t.Fatalf("legacy selector changed active %q: %v", revision, err)
	}
	if err := os.WriteFile(filepath.Join(selector, "box-one"), []byte(active), 0644); err != nil {
		t.Fatal(err)
	}
	_, revision, _, err = s.selectedWorkloadAt(selector)
	if err != nil || revision != active || s.cfg.HarnessRevision != pinned {
		t.Fatalf("selector revision %q: %v", revision, err)
	}
}

const mountedManifest = `apiVersion: agents.cellbox.io/v1alpha1
kind: AgentConfiguration
metadata: {name: mounted}
spec: {agents: {codex: {hooks: {stop: [{name: link, handler: hooks/link.mjs}]}}}}
`

const duplicateKindManifest = "kind: AgentConfiguration\n" + mountedManifest

func TestMountedWorkloadManifestGatesLaunch(t *testing.T) {
	root := t.TempDir()
	release := filepath.Join(root, "versions", strings.Repeat("b", 64))
	if err := os.MkdirAll(release, 0755); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(release, "launch")
	if err := os.WriteFile(entry, []byte("#!/bin/sh\n"), 0555); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(t)
	cfg.Env = map[string]string{guestapi.WorkloadReleasesEnv: root}
	cfg.Command = []string{entry}
	proc, err := startWorkload("/bin/true", cfg)
	if err != nil || proc == nil {
		t.Fatalf("release without agent.yaml could not launch: %v", err)
	}
	if err := os.WriteFile(filepath.Join(release, "agent.yaml"), []byte(mountedManifest), 0444); err != nil {
		t.Fatal(err)
	}
	proc, err = startWorkload("/bin/true", cfg)
	if proc != nil || !errors.Is(err, errWritableRelease) {
		t.Fatalf("valid manifest on a writable mount: process=%v error=%v", proc, err)
	}
}

// The cross-repository offline smoke test supplies a real, read-only CoCell
// release. Emit the exact Guest-generated fragment for the unprivileged Claude
// process in the next namespace. All Guest writes stay under t.TempDir().
func TestPackagedClaudePluginRelease(t *testing.T) {
	release := os.Getenv("CELLBOX_TEST_CLAUDE_PLUGIN_RELEASE")
	if release == "" {
		t.Skip("run CoCell's test_claude_plugins_native.py with the cached Harness inputs")
	}
	data, err := readWorkloadManifest(filepath.Dir(filepath.Dir(release)), release)
	if err != nil || len(data) == 0 {
		t.Fatalf("read mounted agent.yaml: %v", err)
	}
	target := t.TempDir()
	if err := os.Chmod(target, 0700); err != nil {
		t.Fatal(err)
	}
	if err := configureSelectedWorkload(data, release, target, nil); err != nil {
		t.Fatal(err)
	}
	fragment, err := os.ReadFile(filepath.Join(target, "etc/claude-code/managed-settings.d/50-cellbox-plugins.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(fragment) {
		t.Fatal("invalid native plugin settings")
	}
	t.Logf("PLUGIN_SETTINGS=%s", base64.StdEncoding.EncodeToString(fragment))
}

func TestSelectedWorkloadMergesAfterProtectedSetup(t *testing.T) {
	release, target := t.TempDir(), t.TempDir()
	for _, entry := range []string{"bin/node", "hooks/link.mjs"} {
		path := filepath.Join(release, entry)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0555); err != nil {
			t.Fatal(err)
		}
	}
	config := filepath.Join(target, "etc/codex/hooks.json")
	calls := 0
	setup := func() error {
		calls++
		if err := os.MkdirAll(filepath.Dir(config), 0755); err != nil {
			return err
		}
		return os.WriteFile(config, []byte(`{"hooks":{"Stop":[{"hooks":[{"type":"command","command":"hindsight-retain"}]}]}}`), 0644)
	}
	t.Run("malformed verified bytes stop before setup", func(t *testing.T) {
		err := configureSelectedWorkload([]byte(duplicateKindManifest), release, target, setup)
		var parseErr *yaml.TypeError
		if !errors.As(err, &parseErr) || calls != 0 {
			t.Fatalf("expected YAML parse failure before setup: calls=%d err=%v", calls, err)
		}
		if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
			t.Fatalf("malformed manifest changed target: %v, %v", entries, err)
		}
	})
	for i := 1; i <= 2; i++ {
		if err := configureSelectedWorkload([]byte(mountedManifest), release, target, setup); err != nil {
			t.Fatal(err)
		}
		var native struct {
			Hooks map[string][]struct{ Hooks []struct{ Command string } }
		}
		data, err := os.ReadFile(config)
		if err != nil || json.Unmarshal(data, &native) != nil {
			t.Fatalf("read merged hooks: %s, %v", data, err)
		}
		stop := native.Hooks["Stop"]
		if calls != i || len(stop) != 2 || len(stop[0].Hooks) != 1 || len(stop[1].Hooks) != 1 ||
			stop[0].Hooks[0].Command != "hindsight-retain" || !strings.Contains(stop[1].Hooks[0].Command, "hooks/link.mjs") {
			t.Fatalf("setup calls=%d, merged Stop hooks: %s", calls, data)
		}
	}
	missing := strings.Replace(mountedManifest, "hooks/link.mjs", "hooks/missing", 1)
	if err := configureSelectedWorkload([]byte(missing), release, target, setup); err == nil || calls != 2 {
		t.Fatalf("invalid handler allowed setup side effects: calls=%d, err=%v", calls, err)
	}
}

func TestLegacyReleaseRetiresOnlyOwnedPluginPolicy(t *testing.T) {
	target := t.TempDir()
	if err := os.Chmod(target, 0700); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(target, "etc/claude-code/managed-settings.d")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	policy := filepath.Join(dir, "50-cellbox-plugins.json")
	operator := filepath.Join(dir, "90-operator.json")
	for _, file := range []string{policy, operator} {
		if err := os.WriteFile(file, []byte("{}"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	failure := errors.New("fixture setup failed")
	if err := configureSelectedWorkload(nil, "", target, func() error { return failure }); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, err := os.Stat(policy); err != nil {
		t.Fatal("failed setup retired the previous policy")
	}
	if err := configureSelectedWorkload(nil, "", target, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(policy); !os.IsNotExist(err) {
		t.Fatalf("stale plugin policy: %v", err)
	}
	if _, err := os.Stat(operator); err != nil {
		t.Fatal(err)
	}
}

func TestGuestConfiguresReadOnlyMountedRelease(t *testing.T) {
	// Run the real "/" target and mount checks in a private, rootless Guest
	// filesystem. The parent creates and cleans up the entire fixture.
	const child = "CELLBOX_TEST_MOUNTED_MANIFEST"
	revision := strings.Repeat("d", 64)
	release := "/releases/versions/" + revision
	badRelease := "/releases/versions/" + strings.Repeat("e", 64)
	idleRelease := "/releases/versions/" + strings.Repeat("f", 64)
	cmdRelease := "/releases/versions/" + strings.Repeat("a", 64)
	idleManifest := `{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"idle"},"spec":{}}`
	cmdManifest := `{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"cmd"},"spec":{"cmd":["bin/app","a b"],"agents":{"codex":{"port":1234},"claudeCode":{"port":5678}}}}`
	if os.Getenv(child) == "" {
		scratch := t.TempDir()
		for selected, manifest := range map[string]string{release: mountedManifest, badRelease: duplicateKindManifest} {
			for file, content := range map[string]string{"agent.yaml": manifest, "hooks/link.mjs": "", "bin/node": "", "launch": ""} {
				path := filepath.Join(scratch, selected, file)
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				mode := os.FileMode(0644)
				if file == "bin/node" || file == "launch" {
					mode = 0755
				}
				if err := os.WriteFile(path, []byte(content), mode); err != nil {
					t.Fatal(err)
				}
			}
		}
		for path, content := range map[string]string{idleRelease + "/agent.yaml": idleManifest, cmdRelease + "/agent.yaml": cmdManifest, cmdRelease + "/bin/app": "#!/bin/sh\n"} {
			path = filepath.Join(scratch, path)
			if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
				t.Fatal(err)
			}
			mode := os.FileMode(0644)
			if strings.HasSuffix(path, "/bin/app") {
				mode = 0755
			}
			if err := os.WriteFile(path, []byte(content), mode); err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestGuestConfiguresReadOnlyMountedRelease$")
		cmd.Dir = scratch
		cmd.Env = append(os.Environ(), child+"=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
		}
		out, err := cmd.CombinedOutput()
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOSYS) {
			t.Skipf("private user/mount namespaces unavailable: %v", err)
		}
		if err != nil {
			t.Fatalf("private Guest: %v\n%s", err, out)
		}
		return
	}
	if err := unix.Mount("", "/", "", unix.MS_PRIVATE|unix.MS_REC, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chroot("."); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatal(err)
	}
	cfg := guestapi.Config{Command: []string{release + "/launch"}, Env: map[string]string{guestapi.WorkloadReleasesEnv: "/releases"}}
	if err := setupWorkload("", cfg); !errors.Is(err, errWritableRelease) {
		t.Fatalf("writable release passed Guest verification: %v", err)
	}
	if err := unix.Mount("/releases", "/releases", "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("", "/releases", "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		t.Fatal(err)
	}
	if err := setupWorkload("", cfg); err != nil {
		t.Fatal(err)
	}
	path := "/etc/codex/hooks.json"
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "'"+release+"/bin/node' '"+release+"/hooks/link.mjs'") {
		t.Fatalf("Guest native config: %s, %v", data, err)
	}
	for _, tc := range []struct {
		release string
		idle    bool
	}{{idleRelease, true}, {cmdRelease, false}} {
		config := guestapi.Config{Env: map[string]string{guestapi.WorkloadReleasesEnv: "/releases"}, HarnessRevision: filepath.Base(tc.release)}
		s := &Server{cfg: config, boxID: "box-1"}
		s.workloadRunning = func() (bool, error) { return true, nil }
		calls := 0
		s.launch = func(c guestapi.Config) (*os.Process, error) {
			calls++
			if err := setupWorkload("", c); err != nil {
				return nil, err
			}
			if !reflect.DeepEqual(c.Command, []string{cmdRelease + "/bin/app", "a b"}) {
				return nil, fmt.Errorf("bad argv: %q", c.Command)
			}
			return os.FindProcess(os.Getpid())
		}
		if !tc.idle {
			bad := config
			bad.Command = []string{cmdRelease + "/bin/app", "tampered"}
			if err := setupWorkload("", bad); err == nil {
				t.Fatal("accepted altered manifest argv")
			}
		}
		if err := s.Activate(); err != nil {
			t.Fatalf("activate %s: %v", tc.release, err)
		}
		if err := s.Activate(); err != nil {
			t.Fatalf("repeat activate: %v", err)
		}
		wantCalls := 1
		if tc.idle {
			wantCalls = 0
		}
		if !s.active || s.revision != filepath.Base(tc.release) || (s.proc == nil) != tc.idle || calls != wantCalls {
			t.Fatalf("wrong state: %#v calls=%d", s, calls)
		}
	}
	bad := cfg
	bad.Command = []string{badRelease + "/launch"}
	var mount unix.Statfs_t
	if err := unix.Statfs(badRelease+"/agent.yaml", &mount); err != nil || mount.Flags&unix.ST_RDONLY == 0 {
		t.Fatalf("malformed fixture must be on the read-only mount: flags=%#x err=%v", mount.Flags, err)
	}
	proc, err := startWorkload("/no-child-should-run", bad)
	var parseErr *yaml.TypeError
	if proc != nil || !errors.As(err, &parseErr) {
		t.Fatalf("malformed verified release reached launch: process=%v, error=%v", proc, err)
	}
}

func TestV2WorkloadExitIsObservable(t *testing.T) {
	cmd := exec.Command("/bin/true")
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	s := &Server{active: true, monitorWorkload: true, proc: cmd.Process}
	if err := s.Activate(); err == nil {
		t.Fatal("exited workload reported active")
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "workload failed") {
		t.Fatalf("health: %d %s", w.Code, w.Body.String())
	}
}

// This exercises real mount and credential transitions. Run as root on a
// Linux host with mount namespaces; ordinary unprivileged test runs skip it.
func TestReadOnlyReleaseActivateSwitchAndWorkerHandoff(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root for a private read-only mount and non-root Agent credentials")
	}
	const child = "CELLBOX_TEST_REAL_RELEASE_CHILD"
	const root = "/var/lib/cellbox/shared/releases"
	good, bad, idle := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	badDir, badACL := strings.Repeat("d", 64), strings.Repeat("e", 64)
	if os.Getenv(child) == "" {
		scratch := t.TempDir()
		if err := os.Chmod(scratch, 0755); err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{"bin", "workspace", "manager", "manager-hot", "etc", "proc", "dev", "selector-source/boxes", strings.TrimPrefix(api.WorkloadSelectorMountPath, "/"), strings.TrimPrefix(root, "/") + "/boxes"} {
			if err := os.MkdirAll(filepath.Join(scratch, dir), 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chmod(filepath.Join(scratch, "workspace"), 0777); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mknod(filepath.Join(scratch, "dev/null"), unix.S_IFCHR|0666, int(unix.Mkdev(1, 3))); err != nil {
			t.Fatal(err)
		}
		build := func(out string, args ...string) {
			t.Helper()
			cmd := exec.Command("go", append([]string{"build", "-o", out}, args...)...)
			cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("build fixture: %v\n%s", err, output)
			}
		}
		build(filepath.Join(scratch, "bin/guest"), "github.com/jingyugao/cell-box/cmd/cellbox-container-agent")
		source := filepath.Join(scratch, "app.go")
		program := `package main
import ("fmt"; "os"; "time")
func main() {
	if len(os.Args) == 1 {
		if err := os.WriteFile("/workspace/setup", []byte(fmt.Sprint(os.Getuid())), 0644); err != nil { panic(err) }
		return
	}
	if err := os.WriteFile("/workspace/started", []byte(fmt.Sprintf("%d:%d:%s:%s", os.Getuid(), os.Getgid(), os.Args[1], os.Getenv("CELLBOX_BOX_ID"))), 0644); err != nil { panic(err) }
	if path := os.Getenv("CELLBOX_WORKLOAD_READY_FILE"); path != "" {
		if err := os.WriteFile("/workspace/ready-env", []byte(path), 0644); err != nil { panic(err) }
		if err := os.WriteFile(path, nil, 0600); err != nil { panic(err) }
	}
	time.Sleep(time.Minute)
}`
		if err := os.WriteFile(source, []byte(program), 0644); err != nil {
			t.Fatal(err)
		}
		aclSupported := true
		for _, rev := range []string{good, bad, idle, badDir, badACL} {
			release := filepath.Join(scratch, root, "versions", rev)
			if err := os.MkdirAll(filepath.Join(release, "bin"), 0755); err != nil {
				t.Fatal(err)
			}
			cmd := `"cmd":["bin/app","a b"]`
			if rev == idle {
				cmd = `"cmd":[]`
			}
			manifest := `{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"runtime"},"spec":{` + cmd + `}}`
			if err := os.WriteFile(filepath.Join(release, "agent.yaml"), []byte(manifest), 0644); err != nil {
				t.Fatal(err)
			}
			if rev != idle {
				build(filepath.Join(release, "bin/app"), source)
				if rev == bad {
					if err := os.Chmod(filepath.Join(release, "bin/app"), 0744); err != nil {
						t.Fatal(err)
					}
				}
				if rev == badDir {
					if err := os.Chmod(filepath.Join(release, "bin"), 0700); err != nil {
						t.Fatal(err)
					}
				}
				if rev == badACL {
					acl := make([]byte, 4+5*8)
					binary.LittleEndian.PutUint32(acl, 2)
					for i, e := range []struct {
						tag, perm uint16
						id        uint32
					}{{1, 7, ^uint32(0)}, {2, 4, 11000}, {4, 5, ^uint32(0)}, {16, 5, ^uint32(0)}, {32, 5, ^uint32(0)}} {
						p := acl[4+i*8:]
						binary.LittleEndian.PutUint16(p, e.tag)
						binary.LittleEndian.PutUint16(p[2:], e.perm)
						binary.LittleEndian.PutUint32(p[4:], e.id)
					}
					if err := unix.Setxattr(filepath.Join(release, "bin"), "system.posix_acl_access", acl, 0); err != nil {
						if err != unix.ENOTSUP && err != unix.EOPNOTSUPP {
							t.Fatal(err)
						}
						aclSupported = false
						t.Logf("directory ACL unsupported: %v", err)
					}
				}
			}
		}
		goodDir := filepath.Join(scratch, root, "versions", good)
		if err := os.Mkdir(filepath.Join(goodDir, "protected"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(goodDir, "bin/app"), filepath.Join(goodDir, "protected/setup")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(scratch, "selector-source/boxes/box-1"), []byte(good), 0644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestReadOnlyReleaseActivateSwitchAndWorkerHandoff$")
		cmd.Dir = scratch
		cmd.Env = append(os.Environ(), child+"=1")
		if aclSupported {
			cmd.Env = append(cmd.Env, "CELLBOX_TEST_DIRECTORY_ACL=1")
			t.Log("directory access ACL fixture enabled")
		}
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWNS}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("private Guest: %v\n%s", err, out)
		}
		return
	}
	if err := unix.Mount("", "/", "", unix.MS_PRIVATE|unix.MS_REC, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chroot("."); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("proc", "/proc", "proc", 0, ""); err != nil {
		t.Fatal(err)
	}
	versions := root + "/versions"
	if err := unix.Mount(versions, versions, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("", versions, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("/selector-source", api.WorkloadSelectorMountPath, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("", api.WorkloadSelectorMountPath, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(api.WorkloadSelectorMountPath, "boxes/box-1"), []byte(bad), 0644); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("selector mount must be read-only: %v", err)
	}
	if err := os.WriteFile(root+"/boxes/box-1", []byte(bad), 0644); err != nil {
		t.Fatal(err)
	}
	selectorGuest := &Server{boxID: "box-1", cfg: guestapi.Config{Command: []string{guestapi.Binary, "mounted-workload"}, HarnessRevision: good, WorkloadHotSwitch: true, Env: map[string]string{guestapi.WorkloadReleasesEnv: root}}}
	if _, selected, _, err := selectorGuest.selectedWorkload(); err != nil || selected != good {
		t.Fatalf("actual Guest selector path: %q, %v", selected, err)
	}
	// Resolving a different candidate must not require publishing it first.
	if _, candidate, v2, err := selectorGuest.workloadRevision(bad); err != nil || candidate != bad || !v2 {
		t.Fatalf("explicit candidate resolution: %q, v2=%v, %v", candidate, v2, err)
	}
	if _, selected, _, err := selectorGuest.selectedWorkload(); err != nil || selected != good {
		t.Fatalf("candidate resolution changed active selector: %q, %v", selected, err)
	}
	if _, _, _, err := selectorGuest.workloadRevision("../invalid"); err == nil {
		t.Fatal("invalid explicit candidate accepted")
	}
	if _, _, err := selectorGuest.prepareWorkloadRevision(bad); err == nil {
		t.Fatal("explicit candidate preflight accepted unsafe executable")
	}
	if _, v2, err := selectorGuest.prepareWorkloadRevision(idle); err != nil || !v2 {
		t.Fatalf("explicit idle candidate preflight: v2=%v, %v", v2, err)
	}
	invalidDirs := []string{badDir}
	if os.Getenv("CELLBOX_TEST_DIRECTORY_ACL") == "1" {
		invalidDirs = append(invalidDirs, badACL)
	}
	manifest, err := agentconfig.Parse([]byte(`{"apiVersion":"agents.cellbox.io/v1alpha2","kind":"AgentConfiguration","metadata":{"name":"runtime"},"spec":{"cmd":["bin/app","a b"]}}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, rev := range invalidDirs {
		if err := agents.ValidateRelease(manifest, versions+"/"+rev); err == nil || !strings.Contains(err.Error(), "bin must be executable by all permission classes without an extended ACL") {
			t.Fatalf("unsafe directory preflight for %s: %v", rev, err)
		}
		// Confirm the kernel denies the actual Agent identity, independently of preflight.
		cmd := exec.Command(versions + "/" + rev + "/bin/app")
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 11000, Gid: 11000, NoSetGroups: true}}
		if err := cmd.Start(); !errors.Is(err, syscall.EACCES) {
			if err == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
			t.Fatalf("Agent execution for %s: expected EACCES, got %v", rev, err)
		}
	}
	selectRelease := func(rev string) {
		t.Helper()
		if err := os.WriteFile(root+"/boxes/box-1", []byte(rev), 0644); err != nil {
			t.Fatal(err)
		}
	}
	selectRelease(good)
	cfg := guestapi.DefaultConfig()
	cfg.Command = []string{guestapi.Binary, "mounted-workload"}
	cfg.Env = map[string]string{guestapi.WorkloadReleasesEnv: root, guestapi.BoxIDEnv: "box-1"}
	startManager := func(m *guestManager, control http.HandlerFunc) {
		t.Helper()
		l, err := net.Listen("unix", filepath.Join(m.directory, "control"))
		if err != nil {
			t.Fatal(err)
		}
		ctl := &http.Server{Handler: control}
		go ctl.Serve(l)
		t.Cleanup(func() {
			request(http.HandlerFunc(m.launch), "DELETE", "/process", nil)
			m.mu.Lock()
			g := m.current
			m.current = nil
			m.mu.Unlock()
			if g != nil {
				g.retire()
			}
			_ = ctl.Close()
		})
		if err := m.install(m.self, "first"); err != nil {
			t.Fatal(err)
		}
	}
	m := &guestManager{cfg: cfg, self: "/bin/guest", directory: "/manager", staged: true}
	startManager(m, m.launch)
	forward := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { m.forward(w, r, false) })
	check := func(method, path string, body io.Reader, want int) {
		t.Helper()
		got := request(forward, method, path, body)
		if got.Code != want {
			t.Fatalf("%s %s: got %d, want %d: %s", method, path, got.Code, want, got.Body)
		}
	}
	update := func(rev string, want int) {
		t.Helper()
		selectRelease(rev)
		check("PUT", "/v1/workload", strings.NewReader(`{"revision":"`+rev+`"}`), want)
	}
	check("POST", "/v1/activate", nil, 204)
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile("/workspace/started")
		if err == nil {
			if string(b) != "11000:11000:a b:box-1" {
				t.Fatalf("unexpected workload identity/argv: %q", b)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("workload did not start: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	check("GET", "/healthz", nil, 200)
	// A candidate with invalid permissions must not stop the active command.
	m.processMu.Lock()
	runningPID := m.process.Pid
	m.processMu.Unlock()
	if _, _, err := selectorGuest.prepareWorkloadRevision(bad); err == nil {
		t.Fatal("invalid unpublished candidate passed preflight")
	}
	if _, _, err := selectorGuest.prepareWorkloadRevision(idle); err != nil {
		t.Fatalf("valid unpublished candidate failed preflight: %v", err)
	}
	m.processMu.Lock()
	preparedPID := m.workloadPIDLocked()
	m.processMu.Unlock()
	if preparedPID != runningPID {
		t.Fatalf("candidate preflight changed active PID: got %d, want %d", preparedPID, runningPID)
	}
	if _, selected, _, err := selectorGuest.selectedWorkload(); err != nil || selected != good {
		t.Fatalf("candidate preflight changed active selector: %q, %v", selected, err)
	}
	for _, rev := range append([]string{bad}, invalidDirs...) {
		update(rev, 422)
		m.processMu.Lock()
		currentPID := m.workloadPIDLocked()
		m.processMu.Unlock()
		if currentPID != runningPID {
			t.Fatalf("invalid candidate %s changed active PID: got %d, want %d", rev, currentPID, runningPID)
		}
		check("GET", "/healthz", nil, 200)
	}
	m.processMu.Lock()
	pid, done := m.process.Pid, m.processDone
	m.processMu.Unlock()
	if err := unix.Kill(pid, unix.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("crashed workload was not reaped")
	}
	check("GET", "/healthz", nil, 503)
	if err := os.Remove("/workspace/started"); err != nil {
		t.Fatal(err)
	}
	for _, rev := range invalidDirs {
		selectRelease(rev)
		got := request(forward, "PUT", "/v1/workload", strings.NewReader(`{"revision":"`+rev+`"}`))
		if got.Code != 422 {
			t.Fatalf("unsafe directory release %s: %d %s", rev, got.Code, got.Body)
		}
		m.processMu.Lock()
		pid := m.workloadPIDLocked()
		m.processMu.Unlock()
		if pid != 0 {
			t.Fatalf("unsafe directory release %s started PID %d", rev, pid)
		}
		if _, err := os.Stat("/workspace/started"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unsafe directory release %s wrote startup marker: %v", rev, err)
		}
		check("GET", "/healthz", nil, 503)
	}
	update(bad, 422)
	check("GET", "/healthz", nil, 503)
	check("POST", "/v1/activate", nil, 409)
	if err := m.install(m.self, "handoff-after-failure"); err != nil {
		t.Fatal(err)
	}
	check("GET", "/healthz", nil, 503)
	check("POST", "/v1/activate", nil, 409)
	update(good, 204)
	check("GET", "/healthz", nil, 200)
	if err := os.MkdirAll("/etc/codex", 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("/etc/codex/hooks.json", []byte("invalid"), 0644); err != nil {
		t.Fatal(err)
	}
	update(idle, 500)
	check("GET", "/healthz", nil, 503)
	check("POST", "/v1/activate", nil, 409)
	if err := m.install(m.self, "handoff-after-idle-failure"); err != nil {
		t.Fatal(err)
	}
	check("GET", "/healthz", nil, 503)
	if err := os.WriteFile("/etc/codex/hooks.json", []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	update(idle, 204)
	check("GET", "/healthz", nil, 200)
	check("POST", "/v1/activate", nil, 204)

	hotCfg := cfg
	hotCfg.WorkloadHotSwitch, hotCfg.HarnessRevision = true, good
	hotCfg.Env = map[string]string{
		guestapi.WorkloadReleasesEnv: root, guestapi.PlatformReleasesEnv: platformReleases, guestapi.WorkloadSetupEnv: "true",
	}
	if err := os.Remove("/workspace/started"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	hot := &guestManager{cfg: hotCfg, self: "/bin/guest", directory: "/manager-hot"}
	var failStop atomic.Bool
	startManager(hot, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Path == "/process" && failStop.Load() {
			http.Error(w, "injected stop error", 500)
			return
		}
		hot.launch(w, r)
	})
	hotRequest := func(method, path string, body io.Reader) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, body)
		r.Header.Set(guestapi.InstanceIDHeader, "guest-for-box-1")
		if path == "/v1/identity" {
			r.Header.Set(guestapi.BoxIDHeader, "box-1")
		}
		w := httptest.NewRecorder()
		hot.forward(w, r, false)
		return w
	}
	bind := func(t *testing.T) {
		t.Helper()
		w := hotRequest("POST", "/v1/identity", strings.NewReader(`{"instanceId":"guest-for-box-1"}`))
		if w.Code != http.StatusOK {
			t.Fatalf("bind Guest: %d %s", w.Code, w.Body)
		}
	}
	hotPID := func() int {
		hot.processMu.Lock()
		defer hot.processMu.Unlock()
		return hot.workloadPIDLocked()
	}
	if hotPID() != 0 {
		t.Fatal("initial pin started before identity binding")
	}
	if !t.Run("managed initial pin uses bound Box ID and retains activation contract", func(t *testing.T) {
		bind(t)
		for deadline := time.Now().Add(3 * time.Second); ; {
			started, err := os.ReadFile("/workspace/started")
			if err == nil {
				if string(started) != "11000:11000:a b:box-1" {
					t.Fatalf("initial workload identity/argv: %q", started)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("pinned workload did not start:", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		setup, err := os.ReadFile("/workspace/setup")
		ready, _ := os.ReadFile("/workspace/ready-env")
		if err != nil || string(setup) != "0" || len(ready) != 0 {
			t.Fatalf("expected protected setup as root and no ready path, got setup=%q (%v), ready=%q", setup, err, ready)
		}
		initialPID := hotPID()
		bind(t)
		if initialPID == 0 || hotPID() != initialPID || hot.cfg.Env[guestapi.BoxIDEnv] != "" {
			t.Fatal("repeated binding replaced the workload or changed the Supervisor configuration")
		}
	}) {
		return
	}
	workloadRequest := func(method, path string, input any) guestapi.WorkloadResult {
		t.Helper()
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		w := hotRequest(method, path, bytes.NewReader(data))
		if w.Code != http.StatusOK {
			t.Fatalf("switch: %d %s", w.Code, w.Body)
		}
		var result guestapi.WorkloadResult
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	initialPID := hotPID()
	for _, file := range []string{"/workspace/setup", "/workspace/started"} {
		if err := os.Remove(file); err != nil {
			t.Fatal(err)
		}
	}
	op := guestapi.WorkloadSwitch{RequestID: "repin", Generation: 1, Revision: good, ActiveRevision: good}
	if candidate := workloadRequest("PUT", guestapi.WorkloadSwitchPath, op); candidate.State != "ready" {
		t.Fatalf("hot candidate: %+v", candidate)
	}
	selection := guestapi.WorkloadSelection{Revision: good, Generation: op.Generation}
	if err := os.WriteFile("/selector-source/boxes/box-1", []byte(selection.String()), 0644); err != nil {
		t.Fatal(err)
	}
	if committed := workloadRequest("POST", guestapi.WorkloadSwitchPath+"/reconcile", guestapi.WorkloadReconcile{WorkloadSwitch: op, Commit: true}); !committed.Committed || committed.State != "ready" {
		t.Fatalf("hot commit: %+v", committed)
	}
	started, err := os.ReadFile("/workspace/started")
	if err != nil || string(started) != "11000:11000:a b:box-1" || hotPID() == 0 || hotPID() == initialPID {
		t.Fatalf("hot workload identity/argv=%q (%v), PID=%d, initial=%d", started, err, hotPID(), initialPID)
	}
	ready, err := os.ReadFile("/workspace/ready-env")
	if err != nil || !validWorkloadReadyFile(string(ready)) {
		t.Fatalf("hot workload ready path: %q (%v)", ready, err)
	}
	if _, err := os.Stat("/workspace/setup"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("hot workload reran protected setup: %v", err)
	}
	activePID := hotPID()
	attempt := func(rev string, generation int64) guestapi.WorkloadResult {
		t.Helper()
		return workloadRequest("PUT", guestapi.WorkloadSwitchPath, guestapi.WorkloadSwitch{
			RequestID: "stop-failure", Generation: generation, Revision: rev, ActiveRevision: good,
		})
	}
	failStop.Store(true)
	if rejected := attempt(bad, 2); rejected.State != "failed" || rejected.RollbackError != "" ||
		!strings.Contains(rejected.Error, "preflight candidate") || hotPID() != activePID {
		t.Fatalf("invalid explicit candidate: %+v", rejected)
	}
	before, err := os.ReadFile("/etc/codex/hooks.json")
	if err != nil {
		t.Fatal(err)
	}
	failed := attempt(idle, 3)
	after, err := os.ReadFile("/etc/codex/hooks.json")
	if failed.State != "failed" || !strings.Contains(failed.Error, "injected stop error") ||
		failed.RollbackError == "" || failed.Restored || err != nil || !bytes.Equal(before, after) ||
		hotPID() != activePID || unix.Kill(activePID, 0) != nil {
		t.Fatalf("failure stopping old Supervisor: %+v, PID=%d, settings=%s, err=%v", failed, hotPID(), after, err)
	}
}

// Exercise a real supervisor control socket and actual worker generations. The
// handoff state is seeded to isolate process ownership from mount setup.
func TestManagedWorkloadHandoffAfterExit(t *testing.T) {
	dir, err := os.MkdirTemp("", "cb-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	bin := filepath.Join(dir, "agent")
	build := exec.Command("go", "build", "-o", bin, "github.com/jingyugao/cell-box/cmd/cellbox-container-agent")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build agent: %v\n%s", err, out)
	}
	cfg := testConfig(t)
	cfg.Command = []string{"/bin/sleep", "30"}
	m := &guestManager{cfg: cfg, self: bin, directory: dir, staged: true}
	l, err := net.Listen("unix", filepath.Join(dir, "control"))
	if err != nil {
		t.Fatal(err)
	}
	ctl := &http.Server{Handler: http.HandlerFunc(m.launch)}
	go ctl.Serve(l)
	defer ctl.Close()
	state, _ := json.Marshal(workerState{ABI: workerABI, Active: true, MonitorWorkload: true, Revision: "test"})
	if err := os.WriteFile(filepath.Join(dir, "state"), state, 0600); err != nil {
		t.Fatal(err)
	}
	argv, _ := json.Marshal(cfg.Command)
	response := request(http.HandlerFunc(m.launch), "POST", "/process", bytes.NewReader(argv))
	if response.Code != 200 {
		t.Fatalf("launch: %d %s", response.Code, response.Body)
	}
	m.processMu.Lock()
	pid, done := m.process.Pid, m.processDone
	m.processMu.Unlock()
	defer unix.Kill(-pid, unix.SIGKILL)
	defer func() {
		m.mu.Lock()
		g := m.current
		m.current = nil
		m.mu.Unlock()
		if g != nil {
			g.retire()
		}
	}()
	if err := m.install(bin, "first"); err != nil {
		t.Fatal(err)
	}
	if got := request(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { m.forward(w, r, false) }), "GET", "/healthz", nil); got.Code != 200 {
		t.Fatalf("running health: %d %s", got.Code, got.Body)
	}
	if err := m.install(bin, "handoff"); err != nil {
		t.Fatal(err)
	}
	m.processMu.Lock()
	handedPID := m.workloadPIDLocked()
	m.processMu.Unlock()
	if handedPID != pid {
		t.Fatalf("handoff replaced process: %d != %d", handedPID, pid)
	}
	if err := unix.Kill(pid, unix.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not wait for workload")
	}
	m.mu.Lock()
	dead := m.current
	m.mu.Unlock()
	if err := dead.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-dead.done
	if err := m.install(bin, "recovered"); err != nil {
		t.Fatalf("recover worker after workload exit: %v", err)
	}
	forward := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { m.forward(w, r, false) })
	if got := request(forward, "GET", "/healthz", nil); got.Code != 503 {
		t.Fatalf("exited health: %d %s", got.Code, got.Body)
	}
	if got := request(forward, "POST", "/v1/activate", nil); got.Code != 409 {
		t.Fatalf("exited activation: %d %s", got.Code, got.Body)
	}
	// Even a handed-off PID belonging to a live unrelated process must not
	// override the supervisor's recorded exit result.
	socket := filepath.Join(dir, "forged")
	input, _ := json.Marshal(workerStart{Config: cfg, Staged: true, Directory: dir, Socket: socket, WorkloadPID: os.Getpid()})
	candidate := exec.Command(bin, "__worker")
	candidate.Stdin = bytes.NewReader(input)
	if err := candidate.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = candidate.Process.Kill(); _ = candidate.Wait() }()
	client := &http.Client{Transport: unixTransport(socket), Timeout: time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := client.Get("http://worker/healthz")
		if err == nil {
			res.Body.Close()
			if res.StatusCode != 503 {
				t.Fatalf("unrelated live PID reported healthy: %d", res.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker did not start: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	m.processMu.Lock()
	running := m.workloadPIDLocked()
	m.processMu.Unlock()
	if running != 0 {
		t.Fatalf("exited process reported running: %d", running)
	}
}

func TestStopActiveSupervisorWaitsForItsChild(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child")
	cmd := exec.Command("/bin/sh", "-c", `trap 'kill -TERM "$child" 2>/dev/null; wait "$child"; exit 0' TERM; sleep 60 & child=$!; echo "$child" > "$1"; wait "$child"`, "supervisor", pidFile)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := trackWorkload(cmd)
	defer func() { _ = stopWorkload(cmd.Process) }()
	var childPID int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(pidFile); err == nil {
			childPID, _ = strconv.Atoi(strings.TrimSpace(string(data)))
			if childPID > 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("supervisor did not start its child")
	}
	manager := &guestManager{process: cmd.Process, processDone: done}
	res := request(http.HandlerFunc(manager.launch), "DELETE", "/process", nil)
	if res.Code != http.StatusNoContent {
		t.Fatalf("stop: %d %s", res.Code, res.Body)
	}
	if err := unix.Kill(childPID, 0); !errors.Is(err, unix.ESRCH) {
		t.Fatalf("supervisor did not wait for child: %v", err)
	}
}

func TestStopActiveSupervisorEscalatesToKill(t *testing.T) {
	ready := filepath.Join(t.TempDir(), "ready")
	cmd := exec.Command("/bin/sh", "-c", `trap '' TERM; echo ready > "$1"; exec /bin/sleep 60`, "supervisor", ready)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := trackWorkload(cmd)
	defer func() { _ = stopWorkload(cmd.Process) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("supervisor did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	manager := &guestManager{process: cmd.Process, processDone: done}
	started := time.Now()
	res := request(http.HandlerFunc(manager.launch), "DELETE", "/process", nil)
	if res.Code != http.StatusNoContent || time.Since(started) < 3*time.Second {
		t.Fatalf("stop did not wait before KILL: %d %s, elapsed %s", res.Code, res.Body, time.Since(started))
	}
	select {
	case <-done:
	default:
		t.Fatal("direct command was not waited for")
	}
	if manager.process != nil || cmd.ProcessState == nil || cmd.ProcessState.Success() {
		t.Fatal("stopped command state was not recorded")
	}
}

func TestExitedSupervisorCleanupDoesNotSignalOldGroup(t *testing.T) {
	old := exec.Command("/bin/true")
	old.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := old.Start(); err != nil {
		t.Fatal(err)
	}
	done := trackWorkload(old)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("command was not waited for")
	}
	other := exec.Command("/bin/sleep", "60")
	other.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Process.Kill(); _ = other.Wait() }()
	// Simulate a stale numeric PID now belonging to an unrelated process group.
	manager := &guestManager{process: &os.Process{Pid: other.Process.Pid}, processDone: done}
	res := request(http.HandlerFunc(manager.launch), "DELETE", "/process", nil)
	if res.Code != http.StatusNoContent || manager.process != nil {
		t.Fatalf("cleanup: %d %s", res.Code, res.Body)
	}
	if err := other.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("unrelated process was signaled: %v", err)
	}
}

func TestWorkerRejectsOldSupervisorBeforeHandshake(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "agent")
	build := exec.Command("go", "build", "-o", bin, "github.com/jingyugao/cell-box/cmd/cellbox-container-agent")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build agent: %v\n%s", err, out)
	}
	for _, capability := range []string{"", "cellbox-process-control-v2", "cellbox-process-control-v3"} {
		t.Run(fmt.Sprintf("capability=%q", capability), func(t *testing.T) {
			dir, err := os.MkdirTemp("", "cb-ctl-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			listener, err := net.Listen("unix", filepath.Join(dir, "control"))
			if err != nil {
				t.Fatal(err)
			}
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if capability == "" {
					http.NotFound(w, r)
					return
				}
				writeJSON(w, http.StatusOK, capability)
			})}
			go server.Serve(listener)
			defer server.Close()
			socket := filepath.Join(dir, "worker")
			input, _ := json.Marshal(workerStart{Config: testConfig(t), Directory: dir, Socket: socket})
			cmd := exec.Command(bin, "__worker")
			cmd.Stdin = bytes.NewReader(input)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "incompatible supervisor process control") {
				t.Fatalf("worker accepted old supervisor: %v %s", err, out)
			}
			if _, err := os.Stat(socket); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("worker opened handshake socket: %v", err)
			}
		})
	}
}

func TestOldWorkerHelper(t *testing.T) {
	capability := os.Getenv("CELLBOX_TEST_OLD_WORKER")
	if capability == "" {
		return
	}
	var start workerStart
	if err := json.NewDecoder(os.Stdin).Decode(&start); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("unix", start.Socket)
	if err != nil {
		t.Fatal(err)
	}
	_ = http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Cellbox-Worker-ABI", workerABI)
		if capability != "none" {
			w.Header().Set("X-Cellbox-Process-Control", capability)
		}
		w.WriteHeader(http.StatusOK)
	}))
}

func TestSupervisorRejectsOldWorkerWithoutProcessControlCapability(t *testing.T) {
	for _, capability := range []string{"none", "cellbox-process-control-v3"} {
		t.Run(capability, func(t *testing.T) {
			t.Setenv("CELLBOX_TEST_OLD_WORKER", capability)
			dir := t.TempDir()
			helper := filepath.Join(dir, "old-worker")
			contents := fmt.Sprintf("#!/bin/sh\nexec %q -test.run=^TestOldWorkerHelper$\n", os.Args[0])
			if err := os.WriteFile(helper, []byte(contents), 0700); err != nil {
				t.Fatal(err)
			}
			m := &guestManager{self: helper, directory: dir}
			if err := m.install(helper, "old"); err == nil {
				m.current.retire()
				t.Fatal("supervisor accepted old worker")
			}
			if m.current != nil {
				t.Fatal("incompatible worker became current")
			}
		})
	}
}

func TestSupervisorAcceptsManifestSizedExpandedArgv(t *testing.T) {
	m := agentconfig.Manifest{APIVersion: agentconfig.Version2, Kind: "AgentConfiguration", Metadata: agentconfig.Metadata{Name: "test"}}
	m.Spec.Cmd = []string{"app"}
	for i := 0; i < 21; i++ {
		m.Spec.Cmd = append(m.Spec.Cmd, strings.Repeat("&", 8192))
	}
	m.Spec.Cmd = append(m.Spec.Cmd, "")
	encoded, _ := json.Marshal(m.Spec.Cmd)
	m.Spec.Cmd[len(m.Spec.Cmd)-1] = strings.Repeat("&", (agentconfig.MaxCmdJSONBytes-len(encoded))/6)
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	m.Spec.Cmd[0] = "/" + strings.Repeat("&", 100) + "/app"
	body, _ := json.Marshal(m.Spec.Cmd)
	if len(body) <= agentconfig.MaxCmdJSONBytes {
		t.Fatalf("fixture did not expand past manifest limit: %d", len(body))
	}
	manager := &guestManager{self: "/nonexistent"}
	res := request(http.HandlerFunc(manager.launch), "POST", "/process", bytes.NewReader(body))
	if res.Code != 500 || !strings.Contains(res.Body.String(), "start workload") {
		t.Fatalf("valid expanded request rejected: %d %s", res.Code, res.Body)
	}
	oversized := bytes.NewBufferString("[\"")
	oversized.Write(bytes.Repeat([]byte("x"), processJSONLimit))
	oversized.WriteString("\"]")
	res = request(http.HandlerFunc(manager.launch), "POST", "/process", oversized)
	if res.Code != 400 {
		t.Fatalf("oversized request accepted: %d", res.Code)
	}
}
