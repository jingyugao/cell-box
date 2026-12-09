// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"time"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
)

// A warm slot only shortens a checkpoint restore, so demand is derived from the
// checkpoints that exist on this node instead of a per-revision setting. When a
// project is archived its checkpoint disappears and the demand follows.
const (
	// One slot covers a handful of checkpoints; the pool answers concurrent
	// restores, not stock.
	warmCheckpointsPerSlot = 3
	warmMaxSlotsPerProfile = 2
	// A restored Box suspends again after idling, so keep one slot briefly to
	// avoid recreating the Pod for every resume/suspend cycle.
	warmRetainAfterLastCheckpoint = 20 * time.Minute
	warmCheckpointTTL             = 72 * time.Hour
)

type warmDemand struct {
	template     *api.ResumablePod
	checkpoints  int
	slots        int
	allocated    int
	lastActiveAt time.Time
}

type retainedDemand struct {
	template     *api.ResumablePod
	seenAt       time.Time
	lastActiveAt time.Time
}

type warmExclusions struct {
	expired      int
	missingSince int
	fingerprints map[string]struct{}
}

func warmCheckpointExclusion(since, now time.Time) string {
	if since.IsZero() {
		return "missing_suspended_since"
	}
	if now.Sub(since) >= warmCheckpointTTL {
		return "checkpoint_ttl_expired"
	}
	return ""
}

func warmSlotsFor(checkpoints int) int {
	if checkpoints <= 0 {
		return 1
	}
	if n := 1 + checkpoints/warmCheckpointsPerSlot; n < warmMaxSlotsPerProfile {
		return n
	}
	return warmMaxSlotsPerProfile
}

// checkpointedProfiles groups suspended Boxes on nodeName by the runtime
// profile a warm Pod must match. Each Box is its own template: it carries the
// exact spec it will resume with.
func checkpointedProfiles(boxes []api.ResumablePod, nodeName string, now time.Time) (map[string]*warmDemand, warmExclusions) {
	out := map[string]*warmDemand{}
	excluded := warmExclusions{fingerprints: map[string]struct{}{}}
	for i := range boxes {
		b := &boxes[i]
		if b.Spec.NodeName != nodeName || b.DeletionTimestamp != nil || b.Status.Phase != "Suspended" || b.Status.Snapshot == "" {
			continue
		}
		hash := warmFingerprint(b)
		if reason := warmCheckpointExclusion(b.Status.Since.Time, now); reason != "" {
			if b.Status.Since.IsZero() {
				excluded.missingSince++
			} else {
				excluded.expired++
			}
			excluded.fingerprints[hash] = struct{}{}
			continue
		}
		d := out[hash]
		if d == nil {
			d = &warmDemand{template: b, lastActiveAt: b.Status.Since.Time}
			out[hash] = d
		} else if b.Status.Since.Time.After(d.lastActiveAt) {
			d.template = b
			d.lastActiveAt = b.Status.Since.Time
		}
		d.checkpoints++
	}
	for _, d := range out {
		d.template = d.template.DeepCopy()
		d.slots = warmSlotsFor(d.checkpoints)
	}
	return out, excluded
}

// retainDemand keeps a profile alive for warmRetainAfterLastCheckpoint after its
// last checkpoint is gone, up to that checkpoint's TTL. A profile with only
// ineligible checkpoints drops immediately. A restart rebuilds live demand.
func (p *WarmPool) retainDemand(live map[string]*warmDemand, excluded warmExclusions, now time.Time) map[string]*warmDemand {
	if p.retained == nil {
		p.retained = map[string]retainedDemand{}
	}
	out := make(map[string]*warmDemand, len(live))
	for hash, d := range live {
		p.retained[hash] = retainedDemand{template: d.template, seenAt: now, lastActiveAt: d.lastActiveAt}
		out[hash] = d
	}
	for hash, kept := range p.retained {
		if _, ok := live[hash]; ok {
			continue
		}
		_, hasIneligibleCheckpoints := excluded.fingerprints[hash]
		if hasIneligibleCheckpoints || now.Sub(kept.seenAt) >= warmRetainAfterLastCheckpoint || warmCheckpointExclusion(kept.lastActiveAt, now) != "" {
			delete(p.retained, hash)
			continue
		}
		out[hash] = &warmDemand{template: kept.template, slots: warmSlotsFor(0), lastActiveAt: kept.lastActiveAt}
	}
	return out
}

func (p *WarmPool) recordDemand(demands map[string]*warmDemand, targets map[string]int) {
	snapshot := make(map[string]warmDemand, len(demands))
	for hash, d := range demands {
		snapshot[hash] = warmDemand{checkpoints: d.checkpoints, slots: d.slots, allocated: targets[hash], lastActiveAt: d.lastActiveAt}
	}
	p.demandMu.Lock()
	defer p.demandMu.Unlock()
	p.lastDemand = snapshot
}

// demandSnapshot returns the immutable plan used by the most recent pool pass.
func (p *WarmPool) demandSnapshot() map[string]warmDemand {
	p.demandMu.Lock()
	defer p.demandMu.Unlock()
	return p.lastDemand
}
