package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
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
	selector, err := os.ReadFile(filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "boxes", b.Box.ID))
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
			data, err := os.ReadFile(filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "boxes", b.Box.ID))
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
	file := filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "boxes", b.Box.ID)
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
		if _, err := os.Stat(filepath.Join(b.Profile.SharedReadOnlyHostPath, "harness", "boxes", b.Box.ID)); !os.IsNotExist(err) {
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
