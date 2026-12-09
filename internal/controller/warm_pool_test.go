// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/warmtemplates"
	"go.opentelemetry.io/otel/trace"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type poolRuntime struct {
	*fakeRuntime
	deadlines map[string]time.Time
	phases    map[string]string
}

func (*poolRuntime) RegisterWarm(context.Context, *core.Pod, string) error { return nil }
func (f *poolRuntime) WarmState(_ context.Context, p *core.Pod) (string, time.Time, error) {
	if phase := f.phases[string(p.UID)]; phase != "" {
		return phase, f.deadlines[string(p.UID)], nil
	}
	return "waiting", f.deadlines[string(p.UID)], nil
}
func (*poolRuntime) ActivateWarm(context.Context, *api.ResumablePod, *core.Pod) (bool, error) {
	return true, nil
}
func (*poolRuntime) ReapWarm(context.Context, string, map[string]bool) error { return nil }

func TestWarmPoolConfigurationErrorStopsBeforeChangingPool(t *testing.T) {
	want := errors.New("sqlite unavailable")
	published := false
	pool := &WarmPool{
		ReadDesired: func(context.Context) ([]warmtemplates.Template, string, error) {
			return nil, "", want
		},
		PublishObservation: func(warmtemplates.Snapshot) { published = true },
	}
	if err := pool.reconcile(context.Background()); !errors.Is(err, want) {
		t.Fatalf("reconcile error = %v, want %v", err, want)
	}
	if published {
		t.Fatal("configuration error published an empty/zero observation")
	}
}

func TestWarmPoolPublishesAcknowledgedEmptySnapshot(t *testing.T) {
	r, f, w := fixture(t)
	var got warmtemplates.Snapshot
	pool := &WarmPool{
		Reconciler: r, Namespace: w.Namespace, Size: 0,
		ReadDesired: func(context.Context) ([]warmtemplates.Template, string, error) {
			hash, err := warmtemplates.HashTemplates(nil)
			return nil, hash, err
		},
		PublishObservation: func(snapshot warmtemplates.Snapshot) { got = snapshot },
	}
	r.Runtime = &poolRuntime{fakeRuntime: f, deadlines: map[string]time.Time{}}
	if err := pool.reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got.NodeName != r.NodeName || got.DesiredHash == "" || got.ObservedAt.IsZero() || len(got.Pools) != 0 {
		t.Fatalf("empty pool observation was not acknowledged: %+v", got)
	}
}

func TestAllocateWarmSlotsUsesActivityAndDeterministicTieBreaks(t *testing.T) {
	now := time.Now()
	demands := map[string]*warmDemand{
		"a": {slots: 2, lastActiveAt: now.Add(-time.Hour)},
		"b": {slots: 1, lastActiveAt: now},
		"c": {slots: 2, lastActiveAt: now},
	}
	if got, order := allocateWarmSlots(demands, 1); got["a"] != 0 || got["b"] != 1 || got["c"] != 0 || !slices.Equal(order, []string{"b", "c", "a"}) {
		t.Fatalf("activity and fingerprint did not break ties: slots=%v, order=%v", got, order)
	}
	if got, _ := allocateWarmSlots(demands, 4); got["a"] != 1 || got["b"] != 1 || got["c"] != 2 {
		t.Fatalf("the recent group did not get the remaining second slot: %v", got)
	}
	if got, _ := allocateWarmSlots(demands, 32); got["a"] != 2 || got["b"] != 1 || got["c"] != 2 {
		t.Fatalf("allocation exceeded or did not meet demand: %v", got)
	}
}

func TestWarmPoolPrioritizesRecentCheckpointsAndRetainsReadySlot(t *testing.T) {
	var observations int
	logger := funcr.NewJSON(func(msg string) {
		if strings.Contains(msg, `"msg":"warm pool allocation"`) {
			observations++
		}
	}, funcr.Options{})
	ctx := logr.NewContext(t.Context(), logger)
	r, f, w := fixture(t)
	now := time.Now()
	a, b := w.DeepCopy(), w.DeepCopy()
	a.Spec.Container.Args = []string{"serve", "--config-base64", "e30="}
	b.Spec.Container.Args = slices.Clone(a.Spec.Container.Args)
	a.Spec.Container.Image, b.Spec.Container.Image = "image:a", "image:b"
	a.Spec.Container.Args = append(a.Spec.Container.Args, "--staged")
	b.Spec.Container.Args = append(b.Spec.Container.Args, "--staged")
	recent, old := a, b
	if warmFingerprint(recent) < warmFingerprint(old) {
		recent, old = old, recent
	}
	direct := recent.DeepCopy().Spec
	direct.Container.Args = direct.Container.Args[:len(direct.Container.Args)-1]
	for _, profile := range []*api.ResumablePod{recent, old} {
		since := now.Add(-2 * time.Hour)
		if profile == recent {
			since = now.Add(-time.Hour)
		}
		profile.ObjectMeta = meta.ObjectMeta{Name: profile.Spec.Container.Image[len("image:"):], Namespace: w.Namespace}
		profile.Status = api.Status{Phase: "Suspended", Snapshot: "checkpoint", Since: meta.NewTime(since)}
		if err := r.Create(ctx, profile); err != nil {
			t.Fatal(err)
		}
		if err := r.Status().Update(ctx, profile); err != nil {
			t.Fatal(err)
		}
	}
	for _, slot := range []struct {
		name    string
		profile *api.ResumablePod
		created time.Time
	}{
		{"old-profile", old, now.Add(-10 * time.Second)},
		{"recent-preparing", recent, now.Add(-10 * time.Second)},
		{"recent-ready", recent, now},
	} {
		pod := warmExecutionPod(slot.profile, slot.name)
		pod.CreationTimestamp = meta.NewTime(slot.created)
		pod.UID = types.UID(slot.name)
		pod.Spec.SchedulingGates = nil
		pod.Labels = map[string]string{warmLabel: "true"}
		pod.Annotations = map[string]string{warmSpec: warmFingerprint(slot.profile)}
		if err := r.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	r.Runtime = &poolRuntime{fakeRuntime: f, phases: map[string]string{"recent-preparing": "created"},
		deadlines: map[string]time.Time{"old-profile": now.Add(time.Minute), "recent-ready": now.Add(time.Minute)}}
	var observed warmtemplates.Snapshot
	pool := &WarmPool{
		Reconciler: r, Namespace: w.Namespace, Size: 1,
		ReadDesired: func(context.Context) ([]warmtemplates.Template, string, error) {
			return []warmtemplates.Template{{ID: "direct-revision", Spec: direct}}, "desired", nil
		},
		PublishObservation: func(s warmtemplates.Snapshot) { observed = s },
	}
	for range 2 {
		if err := pool.reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		var pods core.PodList
		if err := r.List(ctx, &pods, client.MatchingLabels{warmLabel: "true"}); err != nil {
			t.Fatal(err)
		}
		if len(pods.Items) != 1 || pods.Items[0].UID != "recent-ready" {
			t.Fatalf("reconcile did not preserve the ready slot for the recent group: %d slots remain", len(pods.Items))
		}
	}
	if len(observed.Pools) != 2 {
		t.Fatalf("observation lost unsatisfied demand: %+v", observed.Pools)
	}
	for _, p := range observed.Pools {
		switch p.PoolID {
		case poolID(w.Namespace, r.NodeName, warmFingerprint(recent)):
			if p.RequestedSlots != 1 || p.AllocatedSlots != 1 || p.ReadySlots != 1 || !slices.Equal(p.TemplateIDs, []string{"direct-revision"}) {
				t.Fatalf("recent group observation does not match the direct revision and actual allocation: %+v", p)
			}
		case poolID(w.Namespace, r.NodeName, warmFingerprint(old)):
			if p.RequestedSlots != 1 || p.AllocatedSlots != 0 {
				t.Fatalf("unmet demand was not reported: %+v", p)
			}
		default:
			t.Fatalf("unexpected group: %+v", p)
		}
	}
	if observations != 2 {
		t.Fatalf("logged %d allocation observations across two passes, want one per group", observations)
	}

	// An expired group loses its idle slot even if it was live on the last pass.
	recent.Status.Since = meta.NewTime(now.Add(-72 * time.Hour))
	if err := r.Status().Update(ctx, recent); err != nil {
		t.Fatal(err)
	}
	if err := pool.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(observed.Pools) != 1 || observed.Pools[0].PoolID != poolID(w.Namespace, r.NodeName, warmFingerprint(old)) ||
		observed.Pools[0].AllocatedSlots != 1 {
		t.Fatalf("expired group kept its allocation: %+v", observed.Pools)
	}
	var pods core.PodList
	if err := r.List(ctx, &pods, client.MatchingLabels{warmLabel: "true"}); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 || pods.Items[0].Annotations[warmSpec] != warmFingerprint(old) {
		t.Fatal("expected the older eligible group to take the released slot")
	}
}

func TestIneligibleCheckpointStillResumesThroughStandardPath(t *testing.T) {
	for name, since := range map[string]meta.Time{
		"missing timestamp": {},
		"expired":           meta.NewTime(time.Now().Add(-72 * time.Hour)),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			r, f, w := fixture(t)
			w.Status = api.Status{Phase: "Suspended", Snapshot: "checkpoint-1", SpecHash: fingerprint(w), Since: since}
			if err := r.Status().Update(ctx, w); err != nil {
				t.Fatal(err)
			}
			slot := warmExecutionPod(w, "shared-warm")
			slot.UID = "shared-warm-uid"
			slot.Spec.SchedulingGates = nil
			slot.Labels = map[string]string{warmLabel: "true"}
			slot.Annotations = map[string]string{warmSpec: warmFingerprint(w)}
			if err := r.Create(ctx, slot); err != nil {
				t.Fatal(err)
			}
			r.Runtime = &poolRuntime{fakeRuntime: f, deadlines: map[string]time.Time{string(slot.UID): time.Now().Add(time.Minute)}}
			r.WarmPool = &WarmPool{Reconciler: r, Namespace: w.Namespace, Size: 1}
			step(t, r, w)
			if w.Status.Phase != "Restoring" || w.Status.ResumePath != api.ResumePathStandard || w.Status.Snapshot != "checkpoint-1" {
				t.Fatalf("checkpoint did not enter standard restore: %+v", w.Status)
			}
			step(t, r, w)
			pod := &core.Pod{}
			if err := r.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: w.Status.PodName}, pod); err != nil {
				t.Fatal(err)
			}
			if len(pod.Spec.SchedulingGates) != 1 || pod.Labels[warmLabel] == "true" {
				t.Fatal("standard restore did not create its gated execution Pod")
			}
		})
	}
}

func TestWarmAcquisitionReportsDistinctMissReasons(t *testing.T) {
	for _, tc := range []struct {
		reason    string
		allocated int
		sameGroup bool
		gated     bool
	}{
		{reason: "no_allocation"},
		{reason: "fingerprint_mismatch", allocated: 1},
		{reason: "not_ready", allocated: 1, sameGroup: true, gated: true},
		{reason: "lease_unavailable", allocated: 1, sameGroup: true},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			var observation struct {
				Outcome, Reason, TransitionID, TraceID string
			}
			logger := funcr.NewJSON(func(msg string) {
				if err := json.Unmarshal([]byte(msg), &observation); err != nil {
					t.Fatal(err)
				}
			}, funcr.Options{})
			traceID, err := trace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
			if err != nil {
				t.Fatal(err)
			}
			ctx := trace.ContextWithSpanContext(logr.NewContext(t.Context(), logger),
				trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}}))
			r, f, w := fixture(t)
			w.Spec.TransitionID = "resume-1"
			w.Status.Phase, w.Status.Snapshot, w.Status.Since = "Suspended", "checkpoint", meta.Now()
			hash := warmFingerprint(w)
			pod := warmExecutionPod(w, "warm-candidate")
			pod.UID = "candidate-uid"
			pod.Labels = map[string]string{warmLabel: "true"}
			pod.Annotations = map[string]string{warmSpec: "another-group"}
			if tc.sameGroup {
				pod.Annotations[warmSpec] = hash
			}
			if !tc.gated {
				pod.Spec.SchedulingGates = nil
			}
			if err := r.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			r.Runtime = &poolRuntime{fakeRuntime: f, deadlines: map[string]time.Time{string(pod.UID): time.Now().Add(2 * time.Second)}}
			pool := &WarmPool{Reconciler: r, Namespace: w.Namespace, Size: 1}
			pool.recordDemand(map[string]*warmDemand{hash: {slots: 1}}, map[string]int{hash: tc.allocated})
			if got, err := pool.acquire(ctx, w); err != nil || got != nil {
				t.Fatalf("acquire unexpectedly returned a Pod or error: pod=%v err=%v", got, err)
			}
			if observation.Outcome != "miss" || observation.Reason != tc.reason ||
				observation.TransitionID != w.Spec.TransitionID || observation.TraceID != traceID.String() {
				t.Fatalf("unexpected acquisition observation: %+v", observation)
			}
		})
	}
}
