package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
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

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"golang.org/x/sys/unix"
)

func TestWorkloadRealGuestSwitch(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root and mount/network namespaces")
	}
	const child = "CELLBOX_WORKLOAD_INTEGRATION_CHILD"
	if scenario := os.Getenv(child); scenario != "" {
		testWorkloadRealGuestSwitch(t, child, scenario)
		return
	}
	for _, scenario := range []string{"switch and recover", "failed committed idle"} {
		t.Run(scenario, func(t *testing.T) { testWorkloadRealGuestSwitch(t, child, scenario) })
	}
}

// A real Guest process, managed Worker and non-root Supervisor on read-only
// Release and selector mounts. The provider fixture only routes the Box to it.
func testWorkloadRealGuestSwitch(t *testing.T, child, scenario string) {
	t.Helper()
	const root = api.SharedMountPath + "/harness"
	digest := func(c string) string { return strings.Repeat(c, 64) }
	legacy, gated, normal, timeout, exit, settings, idle := digest("a"), digest("b"), digest("c"), digest("d"), digest("e"), digest("f"), digest("1")
	if os.Getenv(child) == "" {
		scratch := t.TempDir()
		for _, dir := range []string{"bin", "dev", "proc", "tmp", "etc/codex", "etc/claude-code", "workspace", "volume", "volume-source", "home/agent/.codex", api.WorkloadSelectorMountPath, root + "/versions"} {
			if err := os.MkdirAll(filepath.Join(scratch, dir), 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := unix.Mknod(filepath.Join(scratch, "dev/null"), unix.S_IFCHR|0666, int(unix.Mkdev(1, 3))); err != nil {
			t.Fatal(err)
		}
		write := func(path, data string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(scratch, path), []byte(data), 0644); err != nil {
				t.Fatal(err)
			}
		}
		build := func(out, input string) {
			t.Helper()
			cmd := exec.Command("go", "build", "-o", filepath.Join(scratch, out), input)
			cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
			if b, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("build: %v: %s", err, b)
			}
		}
		write("app.go", `package main
import ("fmt"; "net"; "os"; "time")
func main() {
	name := "legacy"
	if len(os.Args) > 1 { name = os.Args[1] }
	if _, err := os.Stat("/workspace/fail-"+name); err == nil || name == "exit" { os.Exit(2) }
	if name == "gated" {
		listener, err := net.Listen("tcp", "127.0.0.1:41001")
		if err != nil { panic(err) }
		defer listener.Close()
	}
	path := os.Getenv("CELLBOX_WORKLOAD_READY_FILE")
	if err := os.WriteFile("/workspace/running", []byte(fmt.Sprintf("%s %d %s", name, os.Getpid(), path)), 0644); err != nil { panic(err) }
	if name == "gated" {
		for { if _, err := os.Stat("/workspace/allow"); err == nil { break }; time.Sleep(10*time.Millisecond) }
	}
	if path != "" && name != "timeout" { if err := os.WriteFile(path, nil, 0600); err != nil { panic(err) } }
	time.Sleep(5*time.Minute)
}`)
		build("bin/guest", "github.com/jingyugao/cell-box/cmd/cellbox-container-agent")
		build("bin/app", filepath.Join(scratch, "app.go"))
		for rev, label := range map[string]string{legacy: "legacy", gated: "gated", normal: "normal", timeout: "timeout", exit: "exit", settings: "settings", idle: "idle"} {
			dir := filepath.Join(root, "versions", rev)
			if err := os.MkdirAll(filepath.Join(scratch, dir, "bin"), 0755); err != nil {
				t.Fatal(err)
			}
			link := func(name string) {
				t.Helper()
				if err := os.Link(filepath.Join(scratch, "bin/app"), filepath.Join(scratch, dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			if rev == legacy {
				link("launch")
				continue
			}
			header := "apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: fixture}\nspec:\n"
			spec := fmt.Sprintf("  cmd: [bin/app, %s]\n", label)
			if rev == idle {
				spec = "  cmd: []\n"
			} else {
				link("bin/app")
				link("bin/node")
				link("hook")
				spec += "  agents:\n    codex:\n      hooks:\n        stop: [{name: hook, handler: hook, timeoutSeconds: 1}]\n"
				if rev == settings {
					spec += "    claudeCode:\n      hooks:\n        preToolUse: [{name: hook, handler: hook, timeoutSeconds: 1}]\n"
				}
			}
			write(filepath.Join(dir, "agent.yaml"), header+spec)
		}
		write("etc/codex/hooks.json", "{\"unmanaged\":true}\n")
		write("etc/claude-code/managed-settings.json", "{}\n")
		write("workspace/stable", "workspace")
		write("volume-source/stable", "volume")
		write("home/agent/.codex/history.jsonl", "native history")
		cmd := exec.Command(os.Args[0], "-test.run=^TestWorkloadRealGuestSwitch$", "-test.v")
		cmd.Dir = scratch
		cmd.Env = append(os.Environ(), child+"="+scenario)
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWNS | syscall.CLONE_NEWNET}
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("Guest integration: %v\n%s", err, output)
		}
		t.Logf("%s", output)
		return
	}

	if out, err := exec.Command("ip", "link", "set", "lo", "up").CombinedOutput(); err != nil {
		t.Fatalf("loopback: %v: %s", err, out)
	}
	if err := unix.Mount("", "/", "", unix.MS_PRIVATE|unix.MS_REC, ""); err != nil {
		t.Fatal(err)
	}
	// Resolve the directory before chroot. Go may use the cached PWD afterward.
	if err := unix.Chroot("."); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", "/tmp")
	if err := unix.Mount("proc", "/proc", "proc", 0, ""); err != nil {
		t.Fatal(err)
	}
	mount := func(source, target string, readOnly bool) {
		t.Helper()
		if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
			t.Fatal(err)
		}
		if readOnly {
			if err := unix.Mount("", target, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
				t.Fatal(err)
			}
		}
	}
	mount(root+"/versions", root+"/versions", true)
	mount("/volume-source", "/volume", false)
	f, b, _, _ := workloadFixture(t)
	if err := f.service.ensureWorkloadSelector(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	mount(filepath.Join(f.config.DataDir, "workload-selectors"), api.WorkloadSelectorMountPath, true)
	selection := filepath.Join(api.WorkloadSelectorMountPath, "boxes", b.Box.ID)
	if err := os.WriteFile(selection, nil, 0644); !errors.Is(err, unix.EROFS) {
		t.Fatalf("selector mount should be read-only: %v", err)
	}
	read := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}

	cfg := guestapi.DefaultConfig()
	cfg.Command = []string{guestapi.Binary, "mounted-workload"}
	cfg.HarnessRevision, cfg.WorkloadHotSwitch = legacy, true
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Env = map[string]string{
		guestapi.WorkloadReleasesEnv: root, guestapi.GuestUpdateKeyEnv: base64.StdEncoding.EncodeToString(key),
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	guestURL := fmt.Sprintf("http://127.0.0.1:%d", guestapi.Port)
	var proc *exec.Cmd
	stopGuest := func() {
		t.Helper()
		if proc != nil {
			_ = proc.Process.Kill()
			_ = proc.Wait()
			proc = nil
		}
	}
	defer stopGuest()
	startGuest := func() {
		t.Helper()
		proc = exec.Command("/bin/guest", "serve", "--staged", "--config-base64", base64.StdEncoding.EncodeToString(raw))
		proc.Stdout, proc.Stderr = os.Stdout, os.Stderr
		if err := proc.Start(); err != nil {
			t.Fatal(err)
		}
		client := &http.Client{Timeout: time.Second}
		for deadline := time.Now().Add(7 * time.Second); ; {
			res, err := client.Get(guestURL + "/healthz")
			if err == nil {
				res.Body.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("wait for managed Guest: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		// Bind through Cellbox so fresh Guests exercise the normal recovery path.
		res, err := f.service.guestRequest(t.Context(), b, "GET", "/v1/ports/listening?ports=40000", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if err := guestSuccess(res); err != nil {
			t.Fatal(err)
		}
	}
	// The basic fixture has no Guest identity. Give its existing Box a fixed
	// identity before routing requests to the real staged Guest.
	if err := f.service.store.UpdateBox(b.Box.ID, func(b *boxRecord) error {
		b.GuestIdentity = "guest-workload-fixture"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b, err = f.service.store.BoxRecord(b.Box.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.provider.mu.Lock()
	f.provider.guestURL = guestURL
	f.provider.mu.Unlock()
	startGuest()
	if err := f.service.guestAction(t.Context(), b, "/v1/activate"); err != nil {
		t.Fatal(err)
	}
	running := func(label string) (int, string) {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); ; {
			raw, _ := os.ReadFile("/workspace/running")
			fields := strings.Split(string(raw), " ")
			if len(fields) == 3 && fields[0] == label {
				pid, err := strconv.Atoi(fields[1])
				if err == nil && unix.Kill(pid, 0) == nil {
					return pid, fields[2]
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected %s running, got %s", label, raw)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	legacyPID, readyPath := running("legacy")
	if readyPath != "" {
		t.Fatalf("legacy Supervisor received ready path %q", readyPath)
	}
	type fingerprint struct {
		dev, inode uint64
		data       string
	}
	identity := func(path string) fingerprint {
		t.Helper()
		var st unix.Stat_t
		if err := unix.Stat(path, &st); err != nil {
			t.Fatal(err)
		}
		return fingerprint{uint64(st.Dev), st.Ino, read(path)}
	}
	stable := map[string]fingerprint{}
	for _, path := range []string{"/workspace/stable", "/volume/stable", "/home/agent/.codex/history.jsonl"} {
		stable[path] = identity(path)
	}
	path := "/v1/boxes/" + b.Box.ID + "/workload"
	request := func(ctx context.Context, from, target, id string) *http.Request {
		raw, _ := json.Marshal(map[string]string{"revision": target, "expectedRevision": from, "requestId": id})
		req := httptest.NewRequestWithContext(ctx, http.MethodPut, path, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+testClientToken)
		return req
	}
	put := func(from, target, id string) workloadStatus {
		t.Helper()
		w := httptest.NewRecorder()
		f.service.Handler().ServeHTTP(w, request(t.Context(), from, target, id))
		wantStatus(t, w.Code, http.StatusAccepted, w.Body.Bytes())
		return decodeResponse[workloadStatus](t, w.Body.Bytes())
	}
	get := func(id string) workloadStatus {
		t.Helper()
		code, raw := f.call(t, "GET", path+"?requestId="+id, testClientToken, "", nil)
		wantStatus(t, code, http.StatusOK, raw)
		return decodeResponse[workloadStatus](t, raw)
	}
	assertSelected := func(want string) {
		t.Helper()
		got, err := guestapi.ParseWorkloadSelection(read(selection))
		if err != nil || got.Revision != want {
			t.Fatalf("selector %q, want %q", got, want)
		}
	}
	interrupt := func(from, target, id, method string) {
		t.Helper()
		current := f.service
		transport := current.http.Transport
		current.http.Transport = workloadRoundTripper(func(req *http.Request) (*http.Response, error) {
			if method == http.MethodPost && req.Method == method && req.URL.Path == guestapi.WorkloadSwitchPath+"/reconcile" {
				current.cancel()
				return nil, context.Canceled
			}
			res, err := transport.RoundTrip(req)
			if err == nil && method == http.MethodPut && req.Method == method && req.URL.Path == guestapi.WorkloadSwitchPath {
				// Lose the response before Cellbox records the Guest outcome.
				current.cancel()
				res.Body.Close()
				return nil, context.Canceled
			}
			return res, err
		})
		w := httptest.NewRecorder()
		current.Handler().ServeHTTP(w, request(t.Context(), from, target, id))
		if current.ctx.Err() == nil {
			t.Fatalf("fault injection missed: %d %s", w.Code, w.Body)
		}
	}
	if scenario == "failed committed idle" {
		const id = "idle-commit-recovery-failed"
		interrupt(legacy, idle, id, http.MethodPost)
		assertSelected(idle)
		pending, err := loadWorkload(t.Context(), f.service.store.db, b)
		if err != nil || !pending.CommitPending || pending.State != "switching" || pending.selection().Revision != idle {
			t.Fatalf("missing durable idle commit: %+v, %v", pending, err)
		}
		if err := os.WriteFile("/etc/codex/hooks.json", []byte("invalid"), 0644); err != nil {
			t.Fatal(err)
		}
		stopGuest()
		startGuest()
		f.reopen(t)
		failed := get(id)
		if failed.State != "failed" || failed.ActiveRevision != idle || failed.Restored || failed.RollbackError == nil ||
			failed.Error == nil || !strings.Contains(failed.Error.Message, "recover committed candidate") {
			t.Fatalf("expected persisted idle recovery failure: %+v, error=%v rollback=%v", failed, failed.Error, failed.RollbackError)
		}
		if status := f.service.WorkloadHealth(t.Context(), b.Box.ID); !status.Idle || status.Switching || status.Generation != pending.Generation {
			t.Fatalf("idle health observation after failed recovery: %+v", status)
		}
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(guestapi.Port)), time.Second)
		if err != nil {
			t.Fatalf("Guest management port stopped listening: %v", err)
		}
		conn.Close()
		health, err := f.service.guestRequest(t.Context(), b, http.MethodGet, "/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		health.Body.Close()
		if health.StatusCode != http.StatusServiceUnavailable || health.Header.Get(guestapi.InstanceIDHeader) != b.GuestIdentity {
			t.Fatalf("expected HTTP 503 from bound Guest despite listening management port: %d, identity=%q", health.StatusCode, health.Header.Get(guestapi.InstanceIDHeader))
		}
		return
	}
	assertRestored := func(result workloadStatus, want, detail string) {
		t.Helper()
		if result.State != "failed" || result.ActiveRevision != want || !result.Restored || result.Error == nil ||
			!strings.Contains(result.Error.Message, detail) || result.RollbackError != nil {
			t.Fatalf("rollback result: %+v, error=%v rollback=%v", result, result.Error, result.RollbackError)
		}
		assertSelected(want)
	}

	legacyHooks := read("/etc/codex/hooks.json")
	assertRestored(put(legacy, exit, "legacy-rollback"), legacy, "exited before readiness")
	if pid, marker := running("legacy"); pid == legacyPID || marker != "" || read("/etc/codex/hooks.json") != legacyHooks {
		t.Fatal("legacy rollback did not restore the old configuration and launch semantics")
	}

	transport := f.service.http.Transport
	f.service.http.Transport = workloadRoundTripper(func(req *http.Request) (*http.Response, error) {
		res, err := transport.RoundTrip(req)
		if err == nil && req.Method == http.MethodPut && req.URL.Path == guestapi.WorkloadSwitchPath {
			res.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return res, err
	})
	ctx, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		f.service.Handler().ServeHTTP(w, request(ctx, legacy, gated, "lost"))
		done <- w
	}()
	firstPID, firstReady := running("gated")
	conn, err := net.DialTimeout("tcp", "127.0.0.1:41001", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	assertSelected(legacy)
	if got := get("lost"); got.State != "switching" || got.ActiveRevision != legacy {
		t.Fatalf("activated before ready: %+v", got)
	}
	code, data := f.call(t, "PUT", path, testClientToken, "", map[string]string{"revision": normal, "expectedRevision": legacy, "requestId": "racing"})
	wantStatus(t, code, http.StatusConflict, data)
	code, data = f.call(t, "PUT", path, testClientToken, "", map[string]string{"revision": gated, "expectedRevision": legacy, "requestId": "lost"})
	wantStatus(t, code, http.StatusOK, data)
	disconnect()
	if err := os.WriteFile("/workspace/allow", nil, 0644); err != nil {
		t.Fatal(err)
	}
	w := <-done
	wantStatus(t, w.Code, http.StatusAccepted, w.Body.Bytes())
	f.service.http.Transport = transport
	if got := get("lost"); got.State != "ready" || got.ActiveRevision != gated {
		t.Fatalf("lost response did not reconcile: %+v", got)
	}
	assertSelected(gated)
	if pid, _ := running("gated"); pid != firstPID {
		t.Fatal("response loss caused another launch")
	}
	if _, err := os.Stat(firstReady); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate ready marker still present: %v", err)
	}

	t.Run("Guest partition after candidate starts", func(t *testing.T) {
		var offline atomic.Bool
		f.service.http.Transport = workloadRoundTripper(func(req *http.Request) (*http.Response, error) {
			if offline.Load() && strings.HasPrefix(req.URL.Path, guestapi.WorkloadSwitchPath) {
				return nil, io.ErrUnexpectedEOF
			}
			res, err := transport.RoundTrip(req)
			if err == nil && req.Method == http.MethodPut && req.URL.Path == guestapi.WorkloadSwitchPath {
				offline.Store(true)
				res.Body.Close()
				return nil, io.ErrUnexpectedEOF
			}
			return res, err
		})
		got := put(gated, normal, "partition")
		if got.State != "rolling_back" || got.ActiveRevision != gated || got.RollbackError != nil {
			t.Fatalf("candidate outcome was published before Guest recovery: %+v", got)
		}
		candidatePID, _ := running("normal")
		assertSelected(gated)
		offline.Store(false)
		for deadline := time.Now().Add(10 * time.Second); ; {
			got = get("partition")
			if got.State == "failed" {
				assertRestored(got, gated, "interrupted before commit")
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("partition recovery did not complete: %+v", got)
			}
			time.Sleep(25 * time.Millisecond)
		}
		if err := unix.Kill(candidatePID, 0); !errors.Is(err, unix.ESRCH) {
			t.Fatalf("uncommitted candidate still runs: %v", err)
		}
		running("gated")
	})
	if t.Failed() {
		return
	}
	f.reopen(t)

	oldHooks := read("/etc/codex/hooks.json")
	assertRestored(put(gated, timeout, "ready-timeout"), gated, "ready timed out")
	afterTimeoutPID, secondReady := running("gated")
	if afterTimeoutPID == firstPID || secondReady == firstReady || read("/etc/codex/hooks.json") != oldHooks {
		t.Fatal("ready timeout failed to restore old process and settings with a fresh marker")
	}
	func() {
		settingsFile, err := os.Open("/etc/claude-code/managed-settings.json")
		if err != nil {
			t.Fatal(err)
		}
		defer settingsFile.Close()
		fd := int(settingsFile.Fd())
		flags, err := unix.IoctlGetInt(fd, unix.FS_IOC_GETFLAGS)
		if err != nil {
			t.Fatal(err)
		}
		const immutable = 0x10 // Linux FS_IMMUTABLE_FL
		if err := unix.IoctlSetPointerInt(fd, unix.FS_IOC_SETFLAGS, flags|immutable); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := unix.IoctlSetPointerInt(fd, unix.FS_IOC_SETFLAGS, flags); err != nil {
				t.Error(err)
			}
		}()
		assertRestored(put(gated, settings, "settings-failure"), gated, "operation not permitted")
		if read("/etc/codex/hooks.json") != oldHooks || read("/etc/claude-code/managed-settings.json") != "{}\n" {
			t.Fatal("partial settings write was not undone")
		}
	}()

	interrupt(gated, normal, "before-commit", http.MethodPut)
	running("normal")
	assertSelected(gated)
	f.reopen(t)
	assertRestored(get("before-commit"), gated, "restarted")
	running("gated")
	if read("/etc/codex/hooks.json") != oldHooks {
		t.Fatal("control-plane restart did not restore settings")
	}

	interrupt(gated, normal, "guest-before-commit", http.MethodPut)
	running("normal")
	stopGuest()
	startGuest()
	running("gated")
	assertSelected(gated)
	f.reopen(t)
	assertRestored(get("guest-before-commit"), gated, "restarted")

	interrupt(gated, normal, "after-commit", http.MethodPost)
	assertSelected(normal)
	stored, err := loadWorkload(t.Context(), f.service.store.db, b)
	if err != nil || !stored.CommitPending || stored.State != "switching" {
		t.Fatalf("missing durable commit decision: %+v, %v", stored, err)
	}
	committedPID, _ := running("normal")
	// Simulate losing the selector publication after the SQLite decision.
	// Recovery must reconstruct the new selector from the durable decision.
	if err := f.service.publishWorkloadSelector(b, guestapi.WorkloadSelection{Revision: gated, Generation: stored.ActiveGeneration}); err != nil {
		t.Fatal(err)
	}
	f.reopen(t)
	if published, err := guestapi.ParseWorkloadSelection(read(selection)); err != nil || published != stored.selection() {
		t.Fatalf("recovered selector did not preserve the committed revision and generation: %+v, %v", published, err)
	}
	if got := get("after-commit"); got.State != "ready" || got.ActiveRevision != normal {
		t.Fatalf("committed workload recovery: %+v", got)
	}
	if pid, _ := running("normal"); pid != committedPID {
		t.Fatal("control-plane restart replaced an already-ready committed process")
	}
	stopGuest()
	startGuest()
	if pid, marker := running("normal"); pid == committedPID || marker == "" {
		t.Fatal("Guest restart did not start the committed release with a ready path")
	}
	assertSelected(normal)

	t.Run("commit wins over failed restart of old selection", func(t *testing.T) {
		interrupt(normal, gated, "commit-over-old-failure", http.MethodPost)
		if err := f.service.publishWorkloadSelector(b, guestapi.WorkloadSelection{Revision: normal}); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile("/workspace/fail-normal", nil, 0644); err != nil {
			t.Fatal(err)
		}
		defer os.Remove("/workspace/fail-normal")
		stopGuest()
		startGuest()
		pending, err := loadWorkload(t.Context(), f.service.store.db, b)
		if err != nil {
			t.Fatal(err)
		}
		status, err := f.service.lookupGuestWorkload(t.Context(), b, pending.guestOperation(), time.Second)
		if err != nil || status.RollbackError == "" {
			t.Fatalf("expected the restarted Guest to fail restoring the old Supervisor: %+v, %v", status, err)
		}
		f.reopen(t)
		if got := get("commit-over-old-failure"); got.State != "ready" || got.ActiveRevision != gated ||
			got.PreviousRollbackError == nil || got.PreviousRollbackError.Message != status.RollbackError || got.RollbackError != nil {
			t.Fatalf("the old rollback error blocked a durable commit: %+v", got)
		}
		running("gated")
	})
	if t.Failed() {
		return
	}
	if got := put(gated, normal, "after-failed-old-restart"); got.State != "ready" {
		t.Fatalf("recovered old rollback diagnostic blocked a new switch: %+v", got)
	}

	if got := put(normal, idle, "idle"); got.State != "ready" || got.ActiveRevision != idle {
		t.Fatalf("idle candidate: %+v", got)
	}
	f.reopen(t)
	if status := f.service.WorkloadHealth(t.Context(), b.Box.ID); !status.Idle || status.Switching {
		t.Fatalf("committed idle state was lost on server restart: %+v", status)
	}
	assertSelected(idle)
	if got := put(idle, normal, "from-idle"); got.State != "ready" || got.ActiveRevision != normal {
		t.Fatalf("switch from idle: %+v", got)
	}
	if status := f.service.WorkloadHealth(t.Context(), b.Box.ID); status.Idle || status.Switching {
		t.Fatalf("command workload inherited idle port expectations: %+v", status)
	}
	running("normal")
	if err := os.WriteFile("/workspace/fail-normal", nil, 0644); err != nil {
		t.Fatal(err)
	}
	interrupt(normal, exit, "rollback-failed", http.MethodPut)
	f.reopen(t)
	failed := get("rollback-failed")
	if failed.State != "failed" || failed.ActiveRevision != normal || failed.Restored ||
		failed.Error == nil || failed.RollbackError == nil ||
		!strings.Contains(failed.Error.Message, "exited before readiness") ||
		!strings.Contains(failed.RollbackError.Message, "exited before readiness") {
		t.Fatalf("expected candidate and rollback errors: %+v, error=%v rollback=%v", failed, failed.Error, failed.RollbackError)
	}
	assertSelected(normal)
	health, err := http.Get(guestURL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	health.Body.Close()
	if health.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("rollback failure reported healthy: %d", health.StatusCode)
	}
	f.reopen(t)
	if got := get("rollback-failed"); !reflect.DeepEqual(failed, got) {
		t.Fatalf("lost stored errors on another restart: %+v", got)
	}
	code, data = f.call(t, "PUT", path, testClientToken, "", map[string]string{"revision": gated, "expectedRevision": normal, "requestId": "blocked"})
	wantStatus(t, code, http.StatusConflict, data)

	for path, before := range stable {
		if after := identity(path); after != before {
			t.Fatalf("%s fingerprint changed: %+v -> %+v", path, before, after)
		}
	}
	final, err := f.service.store.BoxRecord(b.Box.ID)
	if err != nil || final.Box.ID != b.Box.ID || final.Box.HarnessRevision != b.Box.HarnessRevision ||
		final.ExecutionID != b.ExecutionID || final.GuestIdentity != b.GuestIdentity || final.Box.HomeVolumeID != b.Box.HomeVolumeID {
		t.Fatalf("workload switch replaced Box identity, volume, or template pin: %v", err)
	}
}

type workloadRoundTripper func(*http.Request) (*http.Response, error)

func (f workloadRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
