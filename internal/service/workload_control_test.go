package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/guestapi"
)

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
	if result.State != "failed" || result.ActiveRevision != active || result.DesiredRevision != target || result.Error == nil || result.Error.Code != "GUEST_READY_UNAVAILABLE" {
		t.Fatalf("result %+v", result)
	}
	selector, err := os.ReadFile(filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID))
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
	wantStatus(t, status, 400, body)
	f.reopen(t)
	status, body = f.call(t, "GET", url+"?requestId=req-1", testClientToken, "", nil)
	wantStatus(t, status, 200, body)
	if got := decodeResponse[workloadStatus](t, body); got.Error == nil || got.Error.Code != "GUEST_READY_UNAVAILABLE" {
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
				if err := publishWorkloadSelector(b, other); err != nil {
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
			data, err := os.ReadFile(filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID))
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
	file := filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID)
	done := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			rev := active
			if i%2 == 0 {
				rev = target
			}
			if err := publishWorkloadSelector(b, rev); err != nil {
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
			if err != nil || (string(data) != active+"\n" && string(data) != target+"\n") {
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

func TestWorkloadCandidateValidationPrecedesIntent(t *testing.T) {
	f, b, active, target := workloadFixture(t)
	url := "/v1/boxes/" + b.Box.ID + "/workload"
	manifest := filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "versions", target, "agent.yaml")
	request := map[string]string{"revision": target, "expectedRevision": active, "requestId": "invalid"}
	for _, data := range []string{
		"apiVersion: agents.cellbox.io/v1alpha1\nkind: AgentConfiguration\nmetadata: {name: legacy}\nspec: {agents: {codex: {}}}\n",
		"apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: candidate}\nspec: {cmd: [bin/missing]}\n",
	} {
		if err := os.Chmod(manifest, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifest, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
		status, body := f.call(t, "PUT", url, testClientToken, "", request)
		wantStatus(t, status, 400, body)
		status, body = f.call(t, "GET", url+"?requestId=invalid", testClientToken, "", nil)
		wantStatus(t, status, 404, body)
		if _, err := os.Stat(filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID)); !os.IsNotExist(err) {
			t.Fatalf("candidate changed selector: %v", err)
		}
	}
	// Host publication files may be owner-writable: the Guest's mount is read-only.
	if err := os.WriteFile(manifest, []byte("apiVersion: agents.cellbox.io/v1alpha2\nkind: AgentConfiguration\nmetadata: {name: candidate}\nspec: {}\n"), 0644); err != nil {
		t.Fatal(err)
	}
	status, body := f.call(t, "PUT", url, testClientToken, "", request)
	wantStatus(t, status, 202, body)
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
	data, err := os.ReadFile(filepath.Join(b.Profile.SharedReadOnlyHostPath, ".cellbox-workload", "boxes", b.Box.ID))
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

func TestWorkloadHostAccessValidation(t *testing.T) {
	_, b, _, _ := workloadFixture(t)
	if err := validateWorkloadAccess(b.Profile); err != nil {
		t.Fatal(err)
	}
	b.Profile.HarnessHostPath = filepath.Join(t.TempDir(), "missing")
	if err := validateWorkloadAccess(b.Profile); err == nil {
		t.Fatal("missing release path accepted")
	}
	b.Profile.SharedReadOnlyHostPath = filepath.Join(t.TempDir(), "missing")
	if err := validateWorkloadAccess(b.Profile); err == nil {
		t.Fatal("missing selector path accepted")
	}
}

func TestHotSwitchProfileRequiresAccessiblePathsAtStartup(t *testing.T) {
	f, b, _, _ := workloadFixture(t)
	p := b.Profile
	p.Image = "example.invalid/agent@sha256:" + strings.Repeat("a", 64)
	cfg := f.config
	cfg.DataDir = t.TempDir()
	cfg.Profiles = []Profile{p}
	providers := map[string]boxprovider.Provider{"local-runsc": f.provider}
	svc, err := New(cfg, providers)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Profiles[0].SharedReadOnlyHostPath = filepath.Join(t.TempDir(), "missing")
	_, err = New(cfg, providers)
	if err == nil || !strings.Contains(err.Error(), "workloadHotSwitch host paths inaccessible") {
		t.Fatalf("unexpected startup result: %v", err)
	}
}

func TestWorkloadHostAccessRequiresHelmDeclaredMounts(t *testing.T) {
	_, b, _, _ := workloadFixture(t)
	t.Setenv("CELLBOX_WORKLOAD_HOST_PATHS", "[]")
	if err := validateWorkloadAccess(b.Profile); err == nil {
		t.Fatal("undeclared path accepted")
	}
	t.Setenv("CELLBOX_WORKLOAD_HOST_PATHS", "[")
	if err := validateWorkloadAccess(b.Profile); err == nil {
		t.Fatal("invalid mount list accepted")
	}
	data, err := json.Marshal([]string{b.Profile.SharedReadOnlyHostPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CELLBOX_WORKLOAD_HOST_PATHS", string(data))
	if err := validateWorkloadAccess(b.Profile); err != nil {
		t.Fatal(err)
	}
	b.Profile.HarnessHostPath = b.Profile.SharedReadOnlyHostPath + "/harness"
	if err := validateWorkloadAccess(b.Profile); err == nil {
		t.Fatal("undeclared separate harness path accepted")
	}
}
