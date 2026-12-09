package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

func TestWorkloadRetriesUnknownGuestReconciliation(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%t", commit), func(t *testing.T) {
			f, b, active, target := workloadFixture(t)
			var puts atomic.Int32
			var offline atomic.Bool
			var recoveries atomic.Int32
			guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				op := guestapi.WorkloadSwitch{RequestID: "unknown", Generation: 1, Revision: target, ActiveRevision: active}
				switch {
				case r.Method == http.MethodPut && r.URL.Path == guestapi.WorkloadSwitchPath:
					puts.Add(1)
					offline.Store(true)
					if !commit {
						http.Error(w, "lost PUT response", http.StatusBadGateway)
						return
					}
					writeJSON(w, http.StatusOK, guestapi.WorkloadResult{WorkloadSwitch: op, State: "ready"})
				case offline.Load():
					http.Error(w, "Guest unreachable", http.StatusBadGateway)
				case r.Method == http.MethodPost && r.URL.Path == guestapi.WorkloadSwitchPath+"/reconcile":
					var reconcile guestapi.WorkloadReconcile
					if err := json.NewDecoder(r.Body).Decode(&reconcile); err != nil || reconcile.Commit != commit {
						t.Errorf("wrong reconciliation decision: %+v, %v", reconcile, err)
						http.Error(w, "wrong decision", http.StatusBadRequest)
						return
					}
					recoveries.Add(1)
					result := guestapi.WorkloadResult{WorkloadSwitch: op, State: "ready", Settled: true}
					if !commit {
						result.State, result.Error, result.Restored = "failed", "workload attempt interrupted before commit", true
					}
					writeJSON(w, http.StatusOK, result)
				default:
					http.NotFound(w, r)
				}
			}))
			defer guest.Close()
			f.provider.mu.Lock()
			f.provider.guestURL = guest.URL
			f.provider.mu.Unlock()
			path := "/v1/boxes/" + b.Box.ID + "/workload"
			request := map[string]string{"revision": target, "expectedRevision": active, "requestId": "unknown"}
			code, body := f.call(t, http.MethodPut, path, testClientToken, "", request)
			wantStatus(t, code, http.StatusAccepted, body)
			assertPending := func(status workloadStatus) {
				t.Helper()
				if !status.inProgress() || status.ActiveRevision != active || status.RollbackError != nil {
					t.Fatalf("unconfirmed operation is no longer pending: %+v", status)
				}
				stored, err := loadWorkload(t.Context(), f.service.store.db, b)
				if err != nil || stored.CommitPending != commit {
					t.Fatalf("lost commit decision: %+v, %v", stored, err)
				}
			}
			assertPending(decodeResponse[workloadStatus](t, body))
			f.reopen(t)
			code, body = f.call(t, http.MethodPut, path, testClientToken, "", request)
			wantStatus(t, code, http.StatusOK, body)
			assertPending(decodeResponse[workloadStatus](t, body))
			request["requestId"] = "another"
			code, body = f.call(t, http.MethodPut, path, testClientToken, "", request)
			wantStatus(t, code, http.StatusConflict, body)
			offline.Store(false)
			for deadline := time.Now().Add(12 * time.Second); ; {
				code, body = f.call(t, http.MethodGet, path+"?requestId=unknown", testClientToken, "", nil)
				wantStatus(t, code, http.StatusOK, body)
				status := decodeResponse[workloadStatus](t, body)
				if !status.inProgress() {
					if commit && (status.State != "ready" || status.ActiveRevision != target) ||
						!commit && (status.State != "failed" || status.ActiveRevision != active || !status.Restored) {
						t.Fatalf("wrong settled outcome: %+v", status)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("operation did not settle after Guest recovery: %+v", status)
				}
				time.Sleep(25 * time.Millisecond)
			}
			if puts.Load() != 1 || recoveries.Load() != 1 {
				t.Fatalf("PUT calls=%d, reconcile calls=%d", puts.Load(), recoveries.Load())
			}
		})
	}
}

func TestWorkloadRecoveryPreservesGuestCandidateAndRollbackErrors(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	op := guestapi.WorkloadSwitch{RequestID: "dual-failure", Generation: 1, Revision: target, ActiveRevision: active}
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, guestapi.WorkloadResult{
			WorkloadSwitch: op, State: "failed", Settled: true,
			Error: "start candidate: exited before readiness", RollbackError: "previous workload exited",
		})
	}))
	defer guest.Close()
	f.provider.mu.Lock()
	f.provider.guestURL = guest.URL
	f.provider.mu.Unlock()
	stored := workloadStatus{DesiredRevision: target, ActiveRevision: active, PreviousRevision: active,
		State: "switching", RequestID: op.RequestID, Generation: op.Generation}
	if err := f.service.saveWorkload(t.Context(), b, stored); err != nil {
		t.Fatal(err)
	}
	f.reopen(t)
	code, body := f.call(t, http.MethodGet, "/v1/boxes/"+b.Box.ID+"/workload?requestId="+op.RequestID, testClientToken, "", nil)
	wantStatus(t, code, http.StatusOK, body)
	got := decodeResponse[workloadStatus](t, body)
	if got.State != "failed" || got.ActiveRevision != active || got.Restored ||
		got.Error == nil || got.Error.Message != "start candidate: exited before readiness" ||
		got.RollbackError == nil || got.RollbackError.Message != "previous workload exited" {
		t.Fatalf("Guest errors were lost: %s", body)
	}
}

func workloadFixture(t *testing.T) (*coreFixture, boxRecord, string, string) {
	t.Helper()
	f := newCoreFixture(t)
	_, box := f.createBox(t, "workload-control")
	active, target := strings.Repeat("a", 64), strings.Repeat("b", 64)
	root := t.TempDir()
	rel := filepath.Join(root, "harness", "versions", target)
	if err := os.MkdirAll(rel, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rel, "agent.yaml"), []byte("apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: candidate}\nspec: {}\n"), 0444); err != nil {
		t.Fatal(err)
	}
	if err := f.service.store.UpdateBox(box.ID, func(b *boxRecord) error {
		b.Box.HarnessRevision = active
		b.Profile.Provider = "local-runsc"
		b.Profile.WorkloadHotSwitch = true
		b.Profile.SharedReadOnlyHostPath = root
		b.Profile.Guest.Env = map[string]string{guestapi.WorkloadReleasesEnv: api.SharedMountPath + "/harness"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b, err := f.service.store.BoxRecord(box.ID)
	if err != nil {
		t.Fatal(err)
	}
	return f, b, active, target
}

func TestWorkloadControlCASAndIdempotency(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	url := "/v1/boxes/" + b.Box.ID + "/workload"
	request := map[string]string{"revision": target, "expectedRevision": active, "requestId": "req-1"}
	status, body := f.call(t, "GET", url, testClientToken, "", nil)
	wantStatus(t, status, 200, body)
	if s := decodeResponse[workloadStatus](t, body); s.State != "idle" || s.ActiveRevision != active {
		t.Fatalf("initial %+v", s)
	}
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 202, body)
	result := decodeResponse[workloadStatus](t, body)
	if result.State != "failed" || result.ActiveRevision != active || result.DesiredRevision != target || result.Error == nil || result.Error.Code != "UNSUPPORTED_CAPABILITY" {
		t.Fatalf("result %+v", result)
	}
	selector, err := os.ReadFile(filepath.Join(f.config.DataDir, "workload-selectors", "boxes", b.Box.ID))
	if err != nil || string(selector) != active+"\n" {
		t.Fatalf("selector %q: %v", selector, err)
	}
	record, err := f.service.store.BoxRecord(b.Box.ID)
	if err != nil || record.Box.HarnessRevision != active || record.Profile.Guest.HarnessRevision != b.Profile.Guest.HarnessRevision {
		t.Fatal("template pin changed", err)
	}
	status, body = f.call(t, "GET", url+"?requestId=req-1", testClientToken, "", nil)
	wantStatus(t, status, 200, body)
	if got := decodeResponse[workloadStatus](t, body); got.State != "failed" || got.RequestID != "req-1" {
		t.Fatalf("GET %+v", got)
	}
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 200, body)
	request["revision"] = strings.Repeat("c", 64)
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 409, body)
	request = map[string]string{"revision": target, "expectedRevision": target, "requestId": "req-2"}
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 409, body)
	request["expectedRevision"] = active
	request["revision"] = strings.Repeat("d", 64)
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 202, body)
	f.reopen(t)
	status, body = f.call(t, "GET", url+"?requestId=req-1", testClientToken, "", nil)
	wantStatus(t, status, 200, body)
	if got := decodeResponse[workloadStatus](t, body); got.Error == nil || got.Error.Code != "UNSUPPORTED_CAPABILITY" {
		t.Fatalf("reopened %+v", got)
	}
}

func TestWorkloadRecoveryAtDurablePoints(t *testing.T) {
	for _, state := range []string{"switching-no-selector", "switching", "rolling_back", "failed", "ready"} {
		t.Run(state, func(t *testing.T) {
			f, b, active, target := workloadFixture(t)
			selected := active
			if state == "ready" {
				selected = target
			}
			persistedState := state
			if state == "switching-no-selector" {
				persistedState = "switching"
			}
			stored := workloadStatus{DesiredRevision: target, ActiveRevision: selected, PreviousRevision: active, State: persistedState, RequestID: "req"}
			if err := f.service.store.Write(context.Background(), func(tx *storeTx) error { return putWorkload(tx, b, stored) }); err != nil {
				t.Fatal(err)
			}
			// Simulate a crash after a selector rename, before its status commit.
			other := target
			if state == "ready" {
				other = active
			}
			if state != "switching-no-selector" {
				if err := f.service.publishWorkloadSelector(b, guestapi.WorkloadSelection{Revision: other}); err != nil {
					t.Fatal(err)
				}
			}
			f.reopen(t)
			status, body := f.call(t, "GET", "/v1/boxes/"+b.Box.ID+"/workload?requestId=req", testClientToken, "", nil)
			wantStatus(t, status, 200, body)
			got := decodeResponse[workloadStatus](t, body)
			if persistedState == "switching" || persistedState == "rolling_back" {
				if got.State != "failed" || got.Error == nil || got.Error.Code != "INTERRUPTED" {
					t.Fatalf("got %+v", got)
				}
			} else if got.State != state {
				t.Fatalf("got %+v", got)
			}
			data, err := os.ReadFile(filepath.Join(f.config.DataDir, "workload-selectors", "boxes", b.Box.ID))
			if err != nil || string(data) != selected+"\n" {
				t.Fatalf("selector %q %v", data, err)
			}
		})
	}
}

func TestWorkloadConcurrentIdempotencyAndSelectorAtomicity(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	url := "/v1/boxes/" + b.Box.ID + "/workload"
	var wg sync.WaitGroup
	codes := make(chan int, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _ := f.call(t, "PUT", url, testClientToken, "", map[string]string{"revision": target, "expectedRevision": active, "requestId": "same"})
			codes <- code
		}()
	}
	wg.Wait()
	close(codes)
	accepted := 0
	for code := range codes {
		if code == 202 {
			accepted++
		} else if code != 200 {
			t.Errorf("status %d", code)
		}
	}
	if accepted != 1 {
		t.Fatalf("accepted %d operations", accepted)
	}
	file := filepath.Join(f.config.DataDir, "workload-selectors", "boxes", b.Box.ID)
	selections := []guestapi.WorkloadSelection{{Revision: active}, {Revision: target, Generation: 1}}
	done := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			if err := f.service.publishWorkloadSelector(b, selections[i%len(selections)]); err != nil {
				errs <- err
				return
			}
		}
	}()
	for {
		select {
		case <-done:
			select {
			case err := <-errs:
				t.Fatal(err)
			default:
			}
			return
		default:
			data, err := os.ReadFile(file)
			if err != nil || (string(data) != selections[0].String() && string(data) != selections[1].String()) {
				t.Fatal(fmt.Sprintf("partial selector %q: %v", data, err))
			}
		}
	}
}

func TestWorkloadControlRejectsUnavailableCapabilityAndBusy(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	url := "/v1/boxes/" + b.Box.ID + "/workload"
	request := map[string]string{"revision": target, "expectedRevision": active, "requestId": "req"}
	if err := f.service.store.UpdateBox(b.Box.ID, func(b *boxRecord) error { b.Profile.WorkloadHotSwitch = false; return nil }); err != nil {
		t.Fatal(err)
	}
	status, body := f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 422, body)
	if err := f.service.store.UpdateBox(b.Box.ID, func(b *boxRecord) error { b.Profile.WorkloadHotSwitch = true; return nil }); err != nil {
		t.Fatal(err)
	}
	running := workloadStatus{DesiredRevision: target, ActiveRevision: active, PreviousRevision: active, State: "switching", RequestID: "other"}
	if err := f.service.store.Write(context.Background(), func(tx *storeTx) error { return putWorkload(tx, b, running) }); err != nil {
		t.Fatal(err)
	}
	status, body = f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 409, body)
	status, body = f.call(t, "PUT", url, testClientToken, "", map[string]string{"revision": active})
	wantStatus(t, status, 409, body)
}

func TestWorkloadDoesNotReadCandidateOnHost(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	if err := os.RemoveAll(b.Profile.SharedReadOnlyHostPath); err != nil {
		t.Fatal(err)
	}
	code, body := f.call(t, "PUT", "/v1/boxes/"+b.Box.ID+"/workload", testClientToken, "", map[string]string{"revision": target, "expectedRevision": active, "requestId": "no-host-access"})
	wantStatus(t, code, 202, body)
	got := decodeResponse[workloadStatus](t, body)
	if got.State != "failed" || got.ActiveRevision != active || got.Error == nil || got.Error.Code != "UNSUPPORTED_CAPABILITY" {
		t.Fatalf("unexpected state: %+v", got)
	}
}

func TestWorkloadRecoveryMigratesPinAndRemovesOrphans(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	legacy := filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "boxes", b.Box.ID)
	if err := os.MkdirAll(filepath.Dir(legacy), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacy, []byte(target), 0644); err != nil {
		t.Fatal(err)
	}
	oldControl := filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID)
	if err := os.MkdirAll(filepath.Dir(oldControl), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(oldControl, []byte(target), 0644); err != nil {
		t.Fatal(err)
	}
	orphan := b
	orphan.Box.ID = "orphan"
	if err := f.service.store.Write(context.Background(), func(tx *storeTx) error {
		return putWorkload(tx, orphan, workloadStatus{ActiveRevision: target, RequestID: "old"})
	}); err != nil {
		t.Fatal(err)
	}
	f.reopen(t)
	got, err := readRecord[workloadStatus](context.Background(), f.service.store.db, workloadStatusKind, b.Box.ID)
	if err != nil || got.ActiveRevision != active || got.State != "idle" {
		t.Fatalf("migrated status %+v: %v", got, err)
	}
	data, err := os.ReadFile(filepath.Join(f.config.DataDir, "workload-selectors", "boxes", b.Box.ID))
	if err != nil || string(data) != active+"\n" {
		t.Fatalf("selector %q: %v", data, err)
	}
	for _, kind := range []string{workloadStatusKind, workloadRequestKind} {
		var count int
		if err := f.service.store.db.QueryRow("SELECT count(*) FROM runtime_records WHERE kind=? AND box_id=?", kind, orphan.Box.ID).Scan(&count); err != nil || count != 0 {
			t.Fatalf("orphan %s count %d: %v", kind, count, err)
		}
	}
}

func TestWorkloadRetentionDeletesOnlyPurgedBoxHistory(t *testing.T) {
	store := newTestStore(t)
	for _, phase := range []string{"deleted", "running"} {
		b := coreBox(phase)
		b.Box.Phase = phase
		b.Box.OperationID = ""
		if err := store.Write(context.Background(), func(tx *storeTx) error {
			if err := tx.PutBox(b); err != nil {
				return err
			}
			return putWorkload(tx, b, workloadStatus{ActiveRevision: strings.Repeat("a", 64), RequestID: "request"})
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Prune(context.Background(), time.Now(), time.Hour, time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"boxes", workloadStatusKind, workloadRequestKind} {
		for _, id := range []string{"deleted", "running"} {
			var n int
			if err := store.db.QueryRow("SELECT count(*) FROM runtime_records WHERE kind=? AND box_id=?", kind, id).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if (id == "deleted" && n != 0) || (id == "running" && n != 1) {
				t.Fatalf("%s %s count=%d", kind, id, n)
			}
		}
	}
}

func TestWorkloadRetentionRollsBackHistoryWhenBoxDeleteFails(t *testing.T) {
	store := newTestStore(t)
	b := coreBox("deleted")
	b.Box.Phase, b.Box.OperationID = "deleted", ""
	if err := store.Write(context.Background(), func(tx *storeTx) error {
		if err := tx.PutBox(b); err != nil {
			return err
		}
		return putWorkload(tx, b, workloadStatus{ActiveRevision: strings.Repeat("a", 64), RequestID: "req"})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`CREATE TRIGGER fail_box_delete BEFORE DELETE ON runtime_records WHEN OLD.kind='boxes' BEGIN SELECT RAISE(ABORT, 'test rollback'); END`); err != nil {
		t.Fatal(err)
	}
	if err := store.Prune(context.Background(), time.Now(), time.Hour, time.Hour); err == nil {
		t.Fatal("expected transaction failure")
	}
	for _, kind := range []string{"boxes", workloadStatusKind, workloadRequestKind} {
		var count int
		if err := store.db.QueryRow("SELECT count(*) FROM runtime_records WHERE kind=? AND box_id=?", kind, b.Box.ID).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%s count %d: %v", kind, count, err)
		}
	}
}

func TestWorkloadControlRejectsPresentEmptyFields(t *testing.T) {
	f, b, active, _ := workloadFixture(t)
	url := "/v1/boxes/" + b.Box.ID + "/workload"
	for _, fields := range []map[string]any{
		{"requestId": ""}, {"requestId": nil}, {"expectedRevision": nil}, {"expectedRevision": ""},
		{"expectedRevision": nil, "requestId": ""}, {"expectedRevision": active}, {"requestId": "req"},
		{"expectedRevision": active, "requestId": nil}, {"expectedRevision": nil, "requestId": "req"},
	} {
		fields["revision"] = active
		code, body := f.call(t, "PUT", url, testClientToken, "", fields)
		wantStatus(t, code, 400, body)
	}
	for _, revision := range []any{nil, ""} {
		code, body := f.call(t, "PUT", url, testClientToken, "", map[string]any{"revision": revision, "expectedRevision": active, "requestId": "req"})
		wantStatus(t, code, 400, body)
	}
	code, body := f.call(t, "PUT", url, testClientToken, "", map[string]any{"expectedRevision": active, "requestId": "req"})
	wantStatus(t, code, 400, body)
	_, err := readRecord[workloadStatus](context.Background(), f.service.store.db, workloadStatusKind, b.Box.ID)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected intent: %v", err)
	}
}

func TestHotSwitchStartsWithoutReleaseOrSelectorDirectory(t *testing.T) {
	f, b, _, _ := workloadFixture(t)
	p := b.Profile
	p.Image = "example.invalid/agent@sha256:" + strings.Repeat("a", 64)
	p.SharedReadOnlyHostPath = filepath.Join(t.TempDir(), "missing")
	p.DebugReadWriteHostPath = filepath.Join(p.SharedReadOnlyHostPath, "runtime/debug-homes")
	cfg := f.config
	cfg.DataDir = t.TempDir()
	cfg.Profiles = []Profile{p}
	providers := map[string]boxprovider.Provider{"local-runsc": f.provider}
	svc, err := New(cfg, providers)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "workload-selectors")); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	svc, err = New(cfg, providers)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	for _, rw := range []string{cfg.DataDir, filepath.Join(cfg.DataDir, "workload-selectors"), filepath.Join(cfg.DataDir, "workload-selectors", "boxes")} {
		cfg.Profiles[0].DebugReadWriteHostPath = rw
		if _, err = New(cfg, providers); err == nil || !strings.Contains(err.Error(), "writable debug") {
			t.Fatalf("debug %s accepted: %v", rw, err)
		}
	}
	parent := filepath.Dir(cfg.DataDir)
	t.Chdir(parent)
	cfg.DataDir = filepath.Base(cfg.DataDir)
	cfg.Profiles[0].DebugReadWriteHostPath = filepath.Join(parent, cfg.DataDir, "workload-selectors")
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "conflicts with workload selector") {
		t.Fatalf("overlap with relative dataDir: %v", err)
	}
}

func TestKubernetesSelectorInitializesAndRecoversInNodeBase(t *testing.T) {
	f, b, active, _ := workloadFixture(t)
	p := b.Profile
	p.Provider, p.NodeName, p.Namespace = "resumable-k8s-pod", "node-one", "cellbox"
	p.Image = "example.invalid/agent@sha256:" + strings.Repeat("a", 64)
	p.SharedReadOnlyHostPath = filepath.Join(t.TempDir(), "missing")
	cfg := f.config
	cfg.DataDir, cfg.NodeBase, cfg.Profiles = t.TempDir(), t.TempDir(), []Profile{p}
	providers := map[string]boxprovider.Provider{p.Provider: f.provider}
	svc, err := New(cfg, providers)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(cfg.NodeBase, "workload-selectors")
	if _, err := os.Stat(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "workload-selectors")); !os.IsNotExist(err) {
		t.Fatalf("unexpected metadata selector directory: %v", err)
	}
	p.DebugReadWriteHostPath = filepath.Join(p.SharedReadOnlyHostPath, "runtime/debug-homes")
	p.Guest.Debug = guestapi.Identity{}
	p.Guest.Tools = []guestapi.Tool{{ID: "tool", Executable: "/opt/cellbox/tools/tool"}}
	p.MountedToolRuntimeImages = []string{p.Image}
	p.DebugHomeImages = []string{p.Image}
	if c := profileCapabilities(p); !c.MountedDebugHome || !c.WorkloadHotSwitch {
		t.Fatalf("missing capabilities: %+v", c)
	}
	b.Profile = p
	if err := svc.store.Write(context.Background(), func(tx *storeTx) error { return tx.PutBox(b) }); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	svc, err = New(cfg, providers)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, "boxes", b.Box.ID))
	if err != nil || string(data) != active+"\n" {
		t.Fatalf("recovered selector %q: %v", data, err)
	}
	if err := svc.store.UpdateBox(b.Box.ID, func(b *boxRecord) error {
		b.Profile.DebugReadWriteHostPath = filepath.Join(root, "boxes")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	if recovered, err := New(cfg, providers); err == nil {
		recovered.Close()
		t.Fatal("recovered Box with an overlapping debug path")
	} else if !strings.Contains(err.Error(), "conflicts with workload selector") {
		t.Fatalf("unexpected recovery error: %v", err)
	}
}

func TestLoadConfigUsesConfiguredNodeBaseForSelectorIsolation(t *testing.T) {
	p := Profile{
		ID: "hot", Provider: "resumable-k8s-pod", NodeName: "node-one", Namespace: "cellbox",
		Image:             "example.invalid/agent@sha256:" + strings.Repeat("a", 64),
		WorkloadHotSwitch: true, SharedReadOnlyHostPath: "/srv/shared",
		DebugReadWriteHostPath: api.WorkloadSelectorMountPath + "/boxes",
		Guest:                  guestapi.Config{Env: map[string]string{guestapi.WorkloadReleasesEnv: api.SharedMountPath + "/harness"}},
	}
	data, err := json.Marshal(Config{Profiles: []Profile{p}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(strings.NewReader(string(data)), ""); err == nil || !strings.Contains(err.Error(), "conflicts with workload selector") {
		t.Fatalf("default node base must overlap: %v", err)
	}
	if _, err := LoadConfig(strings.NewReader(string(data)), "/srv/node"); err != nil {
		t.Fatalf("custom node base is disjoint: %v", err)
	}
}

func TestHotSwitchRejectsVolumeMountsCoveringSelector(t *testing.T) {
	f, b, _, _ := workloadFixture(t)
	b.Profile.PersistentHome = true
	for _, destination := range []string{"/var/lib/cellbox", api.WorkloadSelectorMountPath, api.WorkloadSelectorMountPath + "/boxes"} {
		err := f.service.store.Write(context.Background(), func(tx *storeTx) error {
			return f.service.admitBoxMounts(tx, &b, []Mount{{VolumeID: "volume-one", MountPath: destination}}, "")
		})
		if err == nil || !strings.Contains(err.Error(), "overlaps the workload selector") {
			t.Fatalf("mount %q: %v", destination, err)
		}
	}
}

func TestWorkloadControlRejectsSelectorOverlapBeforeIntent(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	if err := f.service.store.UpdateBox(b.Box.ID, func(b *boxRecord) error {
		b.Profile.DebugReadWriteHostPath = filepath.Join(f.config.DataDir, "workload-selectors", "boxes")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	const requestID = "overlap"
	code, body := f.call(t, "PUT", "/v1/boxes/"+b.Box.ID+"/workload", testClientToken, "", map[string]string{"revision": target, "expectedRevision": active, "requestId": requestID})
	wantStatus(t, code, 422, body)
	_, err := readRecord[workloadStatus](context.Background(), f.service.store.db, workloadRequestKind, workloadRequestKey(b.Box.ID, requestID))
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unexpected intent: %v", err)
	}
}
