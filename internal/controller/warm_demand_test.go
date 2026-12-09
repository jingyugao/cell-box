// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"
	"time"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func checkpointed(node, image, snapshot, phase, home string) api.ResumablePod {
	return api.ResumablePod{
		Spec:   api.Spec{NodeName: node, HomeVolumeUID: home, Container: core.Container{Name: "cellbox", Image: image}},
		Status: api.Status{Phase: phase, Snapshot: snapshot, Since: meta.Now()},
	}
}

func TestWarmDemandExpiresAt72HoursEvenDuringRetention(t *testing.T) {
	now := time.Now()
	box := checkpointed("n1", "img-a", "s1", "Suspended", "")
	box.Status.Since = meta.NewTime(now.Add(-71*time.Hour - 59*time.Minute))
	hash := warmFingerprint(&box)
	pool := &WarmPool{}
	live, excluded := checkpointedProfiles([]api.ResumablePod{box}, "n1", now)
	if got := pool.retainDemand(live, excluded, now); got[hash] == nil {
		t.Error("a 71h59m checkpoint should request a warm slot")
	}
	expiry := now.Add(time.Minute)
	live, excluded = checkpointedProfiles([]api.ResumablePod{box}, "n1", expiry)
	if len(live) != 0 || excluded.expired != 1 || len(excluded.fingerprints) != 1 {
		t.Fatalf("a checkpoint at its 72h deadline was not excluded: live=%v, excluded=%+v", live, excluded)
	}
	if got := pool.retainDemand(nil, warmExclusions{}, expiry); got[hash] != nil {
		t.Error("a retained group survived the 72h deadline after disappearing")
	}
	expired := box.DeepCopy()
	box.Status.Since = meta.Time{}
	if got, excluded := checkpointedProfiles([]api.ResumablePod{box, *expired}, "n1", expiry); got[hash] != nil ||
		excluded.missingSince != 1 || excluded.expired != 1 || len(excluded.fingerprints) != 1 {
		t.Errorf("missing timestamps were not excluded or fingerprints were counted twice: live=%v, excluded=%+v", got, excluded)
	}
	box.Status.Since = meta.NewTime(now)
	if got, _ := checkpointedProfiles([]api.ResumablePod{box}, "n1", expiry); got[hash] == nil {
		t.Error("re-suspending the Box should restore its warm eligibility")
	}
}

func TestCheckpointedProfilesDeriveSlotsFromCheckpoints(t *testing.T) {
	boxes := []api.ResumablePod{
		checkpointed("n1", "img-a", "s1", "Suspended", "home-1"),
		checkpointed("n1", "img-a", "s2", "Suspended", "home-2"), // HOME differs, same warm profile
		checkpointed("n1", "img-a", "s3", "Suspended", "home-3"),
		checkpointed("n1", "img-b", "s4", "Suspended", "home-4"),
		checkpointed("n1", "img-c", "", "Suspended", "home-5"),   // no checkpoint
		checkpointed("n1", "img-d", "s5", "Running", "home-6"),   // restored; checkpoint is gone
		checkpointed("n2", "img-e", "s6", "Suspended", "home-7"), // other node
	}
	now := time.Now()
	for i := range boxes {
		boxes[i].Status.Since = meta.NewTime(now.Add(-time.Duration(len(boxes)-i) * time.Hour))
	}
	got, _ := checkpointedProfiles(boxes, "n1", now)
	if len(got) != 2 {
		t.Fatalf("profiles = %d, want 2 (img-a, img-b): %+v", len(got), got)
	}
	a := got[warmFingerprint(&boxes[0])]
	b := got[warmFingerprint(&boxes[3])]
	if a == nil || a.checkpoints != 3 || a.slots != 2 {
		t.Fatalf("img-a demand = %+v, want 3 checkpoints / 2 slots", a)
	}
	if !a.lastActiveAt.Equal(boxes[2].Status.Since.Time) {
		t.Fatalf("img-a last active = %s, want %s", a.lastActiveAt, boxes[2].Status.Since)
	}
	if b == nil || b.checkpoints != 1 || b.slots != 1 {
		t.Fatalf("img-b demand = %+v, want 1 checkpoint / 1 slot", b)
	}
}

func TestRetainDemandKeepsProfileUntilGracePeriodEnds(t *testing.T) {
	box := checkpointed("n1", "img-a", "s1", "Suspended", "")
	hash := warmFingerprint(&box)
	pool := &WarmPool{}
	start := time.Now()

	live, excluded := checkpointedProfiles([]api.ResumablePod{box}, "n1", start)
	if got := pool.retainDemand(live, excluded, start); got[hash] == nil {
		t.Fatal("live checkpoint produced no demand")
	}
	// The checkpoint is consumed or deleted: one slot stays for the grace period.
	if got := pool.retainDemand(nil, warmExclusions{}, start.Add(warmRetainAfterLastCheckpoint-time.Second)); got[hash] == nil || got[hash].slots != 1 ||
		got[hash].checkpoints != 0 || !got[hash].lastActiveAt.Equal(box.Status.Since.Time) {
		t.Fatalf("demand dropped before the grace period ended: %+v", got)
	}
	if got := pool.retainDemand(nil, warmExclusions{}, start.Add(warmRetainAfterLastCheckpoint)); len(got) != 0 {
		t.Fatalf("demand outlived the grace period: %+v", got)
	}
}
