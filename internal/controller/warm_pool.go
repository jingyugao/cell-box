package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/boxprovider"
	"github.com/jingyugao/cell-box/internal/homevolume"
	"github.com/jingyugao/cell-box/internal/runtimecontrol"
	"github.com/jingyugao/cell-box/internal/warmtemplates"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const warmLabel = "cellbox.jingyugao.github.io/warm-pool"
const warmSpec = "cellbox.jingyugao.github.io/warm-spec"
const warmLeaseMinRemaining = 5 * time.Second

type warmRuntime interface {
	RegisterWarm(context.Context, *core.Pod, string) error
	WarmState(context.Context, *core.Pod) (string, time.Time, error)
	ActivateWarm(context.Context, *api.ResumablePod, *core.Pod) (bool, error)
	ReapWarm(context.Context, string, map[string]bool) error
}

// WarmPool has a node-wide bound, shared across compatible templates. It never
// substitutes one image/configuration for another. A miss uses ordinary restore.
// One extra slot is allowed while replacing a lease approaching its deadline.
type WarmPool struct {
	Reconciler         *Reconciler
	Namespace          string
	Size               int
	ReadDesired        func(context.Context) ([]warmtemplates.Template, string, error)
	PublishObservation func(warmtemplates.Snapshot)
	mu                 sync.Mutex
	cachedPods         []core.Pod
	failureMu          sync.Mutex
	failures           map[string]warmFailure
	// The reconcile loop owns retention and log throttling.
	retained      map[string]retainedDemand
	lastDemandLog time.Time
	demandMu      sync.Mutex
	lastDemand    map[string]warmDemand
}

type warmFailure struct {
	fingerprint string
	at          time.Time
}

func (p *WarmPool) recordFailure(uid, hash string) {
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if p.failures == nil {
		p.failures = map[string]warmFailure{}
	}
	p.failures[uid] = warmFailure{fingerprint: hash, at: time.Now()}
}

func (*WarmPool) NeedLeaderElection() bool { return true }
func (p *WarmPool) Start(ctx context.Context) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := p.reconcile(ctx); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "warm pool reconcile failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func executionPod(w *api.ResumablePod, name string, settings ...string) *core.Pod {
	no := false
	grace := int64(3)
	runtimeClass, nodeBase := api.RuntimeClass, homevolume.DefaultBase
	if len(settings) > 0 && settings[0] != "" {
		runtimeClass = settings[0]
	}
	if len(settings) > 1 && settings[1] != "" {
		nodeBase = settings[1]
	}
	// Resolve external CLI hostnames before cluster search suffixes. A suffix
	// answered by upstream fake-IP DNS can otherwise route Go TLS to the wrong host.
	ndots := "1"
	container := *w.Spec.Container.DeepCopy()
	container.VolumeMounts = hostMounts(w)
	return &core.Pod{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: w.Namespace, Labels: map[string]string{api.OwnerLabel: string(w.UID)}}, Spec: core.PodSpec{DNSConfig: &core.PodDNSConfig{Options: []core.PodDNSConfigOption{{Name: "ndots", Value: &ndots}}}, Containers: []core.Container{container}, Volumes: hostVolumes(w, nodeBase), RuntimeClassName: &runtimeClass, RestartPolicy: core.RestartPolicyNever, AutomountServiceAccountToken: &no, EnableServiceLinks: &no, Hostname: "recoverable", TerminationGracePeriodSeconds: &grace, NodeSelector: map[string]string{"kubernetes.io/hostname": w.Spec.NodeName}, SchedulingGates: []core.PodSchedulingGate{{Name: api.Gate}}}}
}

func warmExecutionPod(w *api.ResumablePod, name string, settings ...string) *core.Pod {
	template := w.DeepCopy()
	// The adapter binds the claimed Box's volumes before creating its child
	// Gofer. Warm containers must never use the template Box's volumes.
	template.Spec.PersistentHome = false
	template.Spec.HomeVolumeUID = ""
	template.Spec.Mounts = nil
	return executionPod(template, name, settings...)
}

func (p *WarmPool) pods(ctx context.Context, options ...client.ListOption) ([]core.Pod, error) {
	var list core.PodList
	options = append(options, client.InNamespace(p.Namespace), client.MatchingLabels{warmLabel: "true"})
	if err := p.Reconciler.List(ctx, &list, options...); err != nil {
		return nil, err
	}
	out := []core.Pod{}
	for _, pod := range list.Items {
		if pod.Spec.NodeSelector["kubernetes.io/hostname"] == p.Reconciler.NodeName {
			out = append(out, pod)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreationTimestamp.Equal(&out[j].CreationTimestamp) {
			return out[i].Name < out[j].Name
		}
		return out[i].CreationTimestamp.Before(&out[j].CreationTimestamp)
	})
	return out, nil
}

func (p *WarmPool) remove(ctx context.Context, pod *core.Pod) error {
	r := p.Reconciler
	if pod.DeletionTimestamp == nil {
		uid := pod.UID
		if err := r.Delete(ctx, pod, &client.DeleteOptions{Preconditions: &meta.Preconditions{UID: &uid, ResourceVersion: &pod.ResourceVersion}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return r.Runtime.Cleanup(ctx, pod)
}

func (p *WarmPool) locallyClaimed(ctx context.Context, pod *core.Pod) (bool, error) {
	if local, ok := p.Reconciler.Client.(*runtimecontrol.Client); ok {
		return local.IsClaimed(ctx, pod)
	}
	return false, nil
}

// Serialize retirement against acquisition, then release the pool lock before
// contacting Kubernetes. The lease cannot be claimed after it becomes retired.
func (p *WarmPool) retireIdle(ctx context.Context, pod *core.Pod) (bool, error) {
	p.mu.Lock()
	claimed, err := p.locallyClaimed(ctx, pod)
	if err == nil && !claimed {
		if backend, ok := p.Reconciler.Runtime.(interface {
			TryRetireWarm(context.Context, *core.Pod) (bool, error)
		}); ok {
			var retired bool
			retired, err = backend.TryRetireWarm(ctx, pod)
			claimed = !retired
		}
	}
	p.mu.Unlock()
	return !claimed && err == nil, err
}

func (p *WarmPool) removeIdle(ctx context.Context, pod *core.Pod) error {
	retired, err := p.retireIdle(ctx, pod)
	if err != nil || !retired {
		return err
	}
	return p.remove(ctx, pod)
}

// Give each group a chance at its first slot before allocating a second. When
// budget runs out within a round, the most recently suspended groups win.
func allocateWarmSlots(demands map[string]*warmDemand, budget int) (map[string]int, []string) {
	targets := make(map[string]int, len(demands))
	keys := make([]string, 0, len(demands))
	for key := range demands {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := demands[keys[i]].lastActiveAt, demands[keys[j]].lastActiveAt
		if a.Equal(b) {
			return keys[i] < keys[j]
		}
		return a.After(b)
	})
	for round := 0; round < warmMaxSlotsPerProfile; round++ {
		for _, key := range keys {
			if budget <= 0 {
				return targets, keys
			}
			if round < demands[key].slots {
				targets[key]++
				budget--
			}
		}
	}
	return targets, keys
}

func (p *WarmPool) reconcile(ctx context.Context) error {
	if p.ReadDesired == nil {
		return fmt.Errorf("warm pool desired-template reader is required")
	}
	configured, desiredHash, err := p.ReadDesired(ctx)
	if err != nil {
		return fmt.Errorf("read warm template configuration: %w", err)
	}
	if desiredHash == "" {
		return fmt.Errorf("warm template configuration hash is empty")
	}
	reconcileErr := p.reconcilePools(ctx)
	return errors.Join(reconcileErr, p.publishSnapshot(ctx, configured, desiredHash))
}

func (p *WarmPool) reconcilePools(ctx context.Context) (resultErr error) {
	r := p.Reconciler
	backend, ok := r.Runtime.(warmRuntime)
	if !ok {
		return fmt.Errorf("runtime does not support warm Pods")
	}
	pods, err := p.pods(ctx)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.cachedPods = make([]core.Pod, len(pods))
	for i := range pods {
		p.cachedPods[i] = *pods[i].DeepCopy()
	}
	p.mu.Unlock()
	existing := map[string]bool{}
	for _, pod := range pods {
		existing[string(pod.UID)] = true
	}
	var cleanupErr error
	defer func() { resultErr = errors.Join(resultErr, cleanupErr) }()
	if guarded, ok := backend.(interface {
		ReapWarmWithRetirement(context.Context, string, map[string]bool, func(context.Context, *core.Pod) (bool, error)) error
	}); ok {
		cleanupErr = guarded.ReapWarmWithRetirement(ctx, p.Namespace, existing, p.retireIdle)
	} else {
		cleanupErr = backend.ReapWarm(ctx, p.Namespace, existing)
	}
	// Only orphaned runtime resources are invisible to the Pod count below.
	orphansPending := cleanupErr != nil
	var workloads api.ResumablePodList
	if err = r.List(ctx, &workloads, client.InNamespace(p.Namespace)); err != nil {
		return err
	}
	now := time.Now()
	restoring := false
	for i := range workloads.Items {
		w := &workloads.Items[i]
		if w.Spec.NodeName == r.NodeName && w.Status.Phase == "Restoring" && now.Sub(w.Status.Since.Time) < 2*time.Second {
			restoring = true
		}
	}
	// Slots follow the checkpoints on this node, not the per-revision warmSlots.
	live, excluded := checkpointedProfiles(workloads.Items, r.NodeName, now)
	demands := p.retainDemand(live, excluded, now)
	targets, keys := allocateWarmSlots(demands, p.Size)
	p.recordDemand(demands, targets)
	p.logDemand(ctx, now, keys, excluded)

	counts := map[string]int{}
	total, available := 0, 0
	var aging []*core.Pod
	type candidate struct {
		pod   *core.Pod
		ready bool
	}
	var candidates []candidate
	for i := range pods {
		pod := &pods[i]
		if claimed, err := p.locallyClaimed(ctx, pod); err != nil {
			return err
		} else if claimed {
			restoring = true
			continue
		}
		if owner := meta.GetControllerOf(pod); owner != nil {
			recorded := false
			for _, w := range workloads.Items {
				if w.UID == owner.UID && w.Status.PodUID == string(pod.UID) {
					recorded = true
					break
				}
			}
			phase, deadline, e := backend.WarmState(ctx, pod)
			if !recorded && e == nil && (phase == "expired" || phase == "retired" || (phase == "waiting" && time.Now().After(deadline))) {
				if err = p.removeIdle(ctx, pod); err != nil {
					cleanupErr = errors.Join(cleanupErr, fmt.Errorf("retire warm Pod %s: %w", pod.Name, err))
					total++
				}
			}
			continue
		}
		hash := pod.Annotations[warmSpec]
		phase, deadline, stateErr := backend.WarmState(ctx, pod)
		expired := (!deadline.IsZero() && time.Until(deadline) < warmLeaseMinRemaining) || (deadline.IsZero() && !pod.CreationTimestamp.IsZero() && time.Since(pod.CreationTimestamp.Time) > 90*time.Second)
		if pod.DeletionTimestamp != nil || targets[hash] == 0 || expired || phase == "expired" || phase == "retired" || pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
			if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
				p.recordFailure(string(pod.UID), hash)
			}
			if err = p.removeIdle(ctx, pod); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("retire warm Pod %s: %w", pod.Name, err))
				total++
			}
			continue
		}
		gated := len(pod.Spec.SchedulingGates) > 0
		if !gated && stateErr != nil {
			return stateErr
		}
		if !gated && phase == "waiting" && time.Until(deadline) < 15*time.Second {
			aging = append(aging, pod)
			available++
			total++
			continue
		}
		candidates = append(candidates, candidate{pod: pod, ready: !gated && phase == "waiting"})
	}
	// Keep ready leases ahead of slots still coming up. Within each state,
	// preserve the original creation order and name tie-breaker.
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].ready && !candidates[j].ready })
	for _, candidate := range candidates {
		pod := candidate.pod
		hash := pod.Annotations[warmSpec]
		if counts[hash] >= targets[hash] {
			if err = p.removeIdle(ctx, pod); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("retire warm Pod %s: %w", pod.Name, err))
				total++
			}
			continue
		}
		if len(pod.Spec.SchedulingGates) > 0 {
			if len(pod.Spec.SchedulingGates) != 1 || pod.Spec.SchedulingGates[0].Name != api.Gate {
				return fmt.Errorf("unexpected warm Pod gate")
			}
			if err = backend.RegisterWarm(ctx, pod, hash); err != nil {
				return err
			}
			old := pod.DeepCopy()
			pod.Spec.SchedulingGates = nil
			if err = r.Patch(ctx, pod, client.MergeFrom(old)); err != nil {
				return err
			}
		}
		if candidate.ready {
			available++
		}
		counts[hash]++
		total++
	}
	// Resources of Pods already absent from Kubernetes are not counted in total.
	// Keep reclaiming other slots, but do not allocate replacements until they
	// are released. A Pod that is still listed is counted, so a failed retirement
	// of it does not need to hold back its successor.
	if orphansPending {
		return nil // cleanupErr is joined into resultErr above.
	}
	// Retire the rotating slot only after another loop has prepared its successor.
	if total >= p.Size+1 {
		if available >= p.Size+1 && len(aging) > 0 {
			return p.removeIdle(ctx, aging[0])
		}
		return nil
	}
	// Give requested restores priority over speculative runtime creation.
	if restoring {
		return nil
	}
	for round := 0; round < warmMaxSlotsPerProfile; round++ {
		for _, hash := range keys {
			if counts[hash] != round || targets[hash] <= round {
				continue
			}
			pod := warmExecutionPod(demands[hash].template, "", r.runtimeClass(), r.nodeBase())
			pod.GenerateName = "cb-warm-"
			pod.Labels = map[string]string{warmLabel: "true", api.ServingLabel: "false"}
			pod.Annotations = map[string]string{warmSpec: hash}
			return r.Create(ctx, pod)
		}
	}
	return nil
}

func (p *WarmPool) logDemand(ctx context.Context, now time.Time, keys []string, excluded warmExclusions) {
	if now.Sub(p.lastDemandLog) < time.Minute {
		return
	}
	p.lastDemandLog = now
	logger := ctrl.LoggerFrom(ctx).WithValues("namespace", p.Namespace, "node", p.Reconciler.NodeName)
	logger.Info("warm checkpoint eligibility", "excludedBoxes", excluded.expired+excluded.missingSince,
		"excludedFingerprints", len(excluded.fingerprints), "expiredBoxes", excluded.expired, "missingSinceBoxes", excluded.missingSince)
	demands := p.demandSnapshot()
	for _, hash := range keys {
		d := demands[hash]
		logger.Info("warm pool allocation", "fingerprint", hash, "checkpoints", d.checkpoints,
			"requestedSlots", d.slots, "allocatedSlots", d.allocated, "unallocatedSlots", d.slots-d.allocated, "lastActiveAt", d.lastActiveAt.UTC())
	}
}

func (p *WarmPool) publishSnapshot(ctx context.Context, configured []warmtemplates.Template, desiredHash string) error {
	r := p.Reconciler
	backend, ok := r.Runtime.(warmRuntime)
	if !ok {
		return fmt.Errorf("runtime does not support warm Pods")
	}
	type pool struct {
		observation boxprovider.WarmPoolObservation
	}
	groups := map[string]*pool{}
	for hash, d := range p.demandSnapshot() {
		groups[hash] = &pool{observation: boxprovider.WarmPoolObservation{
			PoolID: poolID(p.Namespace, r.NodeName, hash), DesiredHash: desiredHash, RequestedSlots: d.slots, AllocatedSlots: d.allocated,
		}}
	}
	// Configured revisions no longer create demand; they only name the pool a
	// revision's compatible checkpoints are served from.
	for _, template := range configured {
		if template.Spec.NodeName != r.NodeName {
			continue
		}
		if entry := groups[warmFingerprint(&api.ResumablePod{Spec: template.Spec})]; entry != nil {
			entry.observation.TemplateIDs = append(entry.observation.TemplateIDs, template.ID)
		}
	}
	for _, entry := range groups {
		sort.Strings(entry.observation.TemplateIDs)
	}
	pods, err := p.pods(ctx)
	if err != nil {
		return err
	}
	seenFailed := map[string]bool{}
	for i := range pods {
		pod := &pods[i]
		if claimed, err := p.locallyClaimed(ctx, pod); err != nil {
			return err
		} else if claimed {
			continue
		}
		if meta.GetControllerOf(pod) != nil || pod.DeletionTimestamp != nil {
			continue
		}
		entry := groups[pod.Annotations[warmSpec]]
		if entry == nil {
			continue
		}
		if pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
			entry.observation.FailedSlots++
			seenFailed[string(pod.UID)] = true
			continue
		}
		rc := pod.Spec.Containers
		if len(rc) > 0 {
			requests, limits := rc[0].Resources.Requests, rc[0].Resources.Limits
			entry.observation.Resources.CPURequestMilli += requests.Cpu().MilliValue()
			entry.observation.Resources.CPULimitMilli += limits.Cpu().MilliValue()
			entry.observation.Resources.MemoryRequestBytes += requests.Memory().Value()
			entry.observation.Resources.MemoryLimitBytes += limits.Memory().Value()
		}
		// A newly created gated Pod has no runtime ticket until RegisterWarm.
		// This is normal preparation, not an observation failure.
		if len(pod.Spec.SchedulingGates) > 0 {
			entry.observation.PreparingSlots++
			continue
		}
		phase, deadline, stateErr := backend.WarmState(ctx, pod)
		if stateErr != nil {
			return stateErr
		}
		if phase == "waiting" && time.Until(deadline) >= warmLeaseMinRemaining {
			entry.observation.ReadySlots++
		} else {
			entry.observation.PreparingSlots++
		}
	}
	p.failureMu.Lock()
	for uid, failure := range p.failures {
		if time.Since(failure.at) > 15*time.Second {
			delete(p.failures, uid)
			continue
		}
		if seenFailed[uid] {
			continue
		}
		if entry := groups[failure.fingerprint]; entry != nil {
			entry.observation.FailedSlots++
		}
	}
	p.failureMu.Unlock()
	observedAt := time.Now().UTC()
	pools := make([]boxprovider.WarmPoolObservation, 0, len(groups))
	for _, entry := range groups {
		entry.observation.ObservedAt = observedAt
		pools = append(pools, entry.observation)
	}
	sort.Slice(pools, func(i, j int) bool { return pools[i].PoolID < pools[j].PoolID })
	if p.PublishObservation == nil {
		return fmt.Errorf("warm pool observation publisher is required")
	}
	p.PublishObservation(warmtemplates.Snapshot{NodeName: r.NodeName, DesiredHash: desiredHash, ObservedAt: observedAt, Pools: pools})
	return nil
}

func poolID(namespace, node, fingerprint string) string {
	h := sha256.Sum256([]byte(namespace + "\x00" + node + "\x00" + fingerprint))
	return hex.EncodeToString(h[:])
}

func (p *WarmPool) acquire(ctx context.Context, w *api.ResumablePod) (result *core.Pod, retErr error) {
	started := time.Now()
	warmHash := warmFingerprint(w)
	plan := p.demandSnapshot()
	demand := plan[warmHash]
	var locked, listed time.Time
	var stateTime, patchTime time.Duration
	var reason string
	var mismatched, preparing, unavailable int
	defer func() {
		var lockTime, listTime int64
		if !locked.IsZero() {
			lockTime = locked.Sub(started).Milliseconds()
		}
		if !listed.IsZero() {
			listTime = listed.Sub(locked).Milliseconds()
		}
		outcome, podUID := "miss", ""
		if result != nil {
			outcome, podUID = "hit", string(result.UID)
		} else if retErr != nil {
			outcome = "error"
		}
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(attribute.String("warm.outcome", outcome), attribute.String("warm.reason", reason),
			attribute.String("warm.fingerprint", warmHash), attribute.String("pod.uid", podUID),
			attribute.String("transition.id", w.Spec.TransitionID))
		traceID := ""
		if span.SpanContext().HasTraceID() {
			traceID = span.SpanContext().TraceID().String()
		}
		ctrl.LoggerFrom(ctx).Info("warm acquisition timing", "outcome", outcome, "reason", reason,
			"fingerprint", warmHash, "boxUID", w.UID, "podUID", podUID, "transitionID", w.Spec.TransitionID, "traceID", traceID,
			"requestedSlots", demand.slots, "allocatedSlots", demand.allocated, "preparingCandidates", preparing,
			"unavailableLeases", unavailable, "incompatibleCandidates", mismatched,
			"lockMs", lockTime, "listMs", listTime, "leaseMs", stateTime.Milliseconds(), "patchMs", patchTime.Milliseconds())
	}()
	r := p.Reconciler
	if p.Size == 0 || w.Spec.NodeName != r.NodeName {
		reason = "no_allocation"
		return nil, nil
	}
	// Since is the suspension time only while this Box is Suspended. A
	// restore retry in another phase can still use the standard path.
	if w.Status.Phase != "Suspended" {
		reason = "not_suspended"
		return nil, nil
	}
	if reason = warmCheckpointExclusion(w.Status.Since.Time, started); reason != "" {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	locked = time.Now()
	backend := r.Runtime.(warmRuntime)
	var err error
	local, localMode := r.Client.(*runtimecontrol.Client)
	if localMode {
		record, e := local.LocalRecord(ctx, client.ObjectKeyFromObject(w))
		if e != nil {
			return nil, e
		}
		localMode = record != nil
	}
	// Local admission uses background-discovered candidates and a durable node
	// lease. It does not contact Kubernetes to reserve an already running slot.
	var pods []core.Pod
	if localMode {
		for i := range p.cachedPods {
			pods = append(pods, *p.cachedPods[i].DeepCopy())
		}
	} else {
		pods, err = p.pods(ctx, &client.ListOptions{Raw: &meta.ListOptions{ResourceVersion: "0", ResourceVersionMatch: meta.ResourceVersionMatchNotOlderThan}})
	}
	listed = time.Now()
	if err != nil {
		return nil, err
	}
	for i := range pods {
		pod := &pods[i]
		owner := meta.GetControllerOf(pod)
		if owner != nil && !owned(w, pod) {
			continue
		}
		if pod.Annotations[warmSpec] != warmHash || !admittedDebugMount(w, pod, r.nodeBase()) || pod.Spec.RuntimeClassName == nil || *pod.Spec.RuntimeClassName != r.runtimeClass() {
			mismatched++
			continue
		}
		if pod.DeletionTimestamp != nil || pod.Status.Phase == core.PodFailed || pod.Status.Phase == core.PodSucceeded {
			unavailable++
			continue
		}
		if claimed, e := p.locallyClaimed(ctx, pod); e != nil {
			return nil, e
		} else if claimed {
			unavailable++
			continue
		}
		if len(pod.Spec.SchedulingGates) != 0 {
			preparing++
			continue
		}
		if owned(w, pod) {
			// Recovery of an interrupted adoption still verifies live ownership.
			current := &core.Pod{}
			if err := r.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
				if apierrors.IsNotFound(err) {
					unavailable++
					continue
				}
				return nil, err
			}
			if current.UID != pod.UID || !owned(w, current) || current.DeletionTimestamp != nil || current.Annotations[warmSpec] != warmHash {
				unavailable++
				continue
			}
			pod = current
		}
		stateStarted := time.Now()
		phase, deadline, err := backend.WarmState(ctx, pod)
		stateTime += time.Since(stateStarted)
		if err != nil || phase != "waiting" || time.Until(deadline) < warmLeaseMinRemaining {
			if err == nil && (phase == "registered" || phase == "created") {
				preparing++
			} else {
				unavailable++
			}
			// Recover an adoption whose CR status update was interrupted.
			if owned(w, pod) {
				if err = p.remove(ctx, pod); err != nil {
					return nil, err
				}
			}
			continue
		}
		if !owned(w, pod) {
			if localMode {
				markPhase(w, "Restoring", assignmentMessage)
				_, err := local.ClaimWarm(ctx, w, pod)
				if errors.Is(err, runtimecontrol.ErrPodClaimed) {
					unavailable++
					continue
				}
				if err != nil {
					return nil, err
				}
				return pod, nil
			}
			old := pod.DeepCopy()
			if err = controllerutil.SetControllerReference(w, pod, r.Scheme()); err != nil {
				return nil, err
			}
			pod.Labels[api.OwnerLabel] = string(w.UID)
			patchStarted := time.Now()
			err = r.Patch(ctx, pod, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))
			patchTime += time.Since(patchStarted)
			if err != nil {
				if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
					unavailable++
					continue // A cached candidate was already claimed or retired.
				}
				return nil, err
			}
		}
		return pod, nil
	}
	switch {
	case unavailable > 0:
		reason = "lease_unavailable"
	case preparing > 0:
		reason = "not_ready"
	case plan != nil && demand.allocated == 0:
		reason = "no_allocation"
	case mismatched > 0:
		reason = "fingerprint_mismatch"
	case demand.allocated > 0:
		reason = "not_ready"
	default:
		reason = "no_allocation"
	}
	return nil, nil
}

// Reclaim an adopted slot even if the controller crashed before recording its
// UID in CR status. Finalizer completion must not rely on garbage collection.
func (p *WarmPool) cleanupUnused(ctx context.Context, w *api.ResumablePod) (bool, error) {
	pods, err := p.pods(ctx)
	if err != nil {
		return false, err
	}
	done := true
	for i := range pods {
		pod := &pods[i]
		if owned(w, pod) && string(pod.UID) != w.Status.PodUID {
			done = false
			if err = p.remove(ctx, pod); err != nil {
				return false, err
			}
		}
	}
	return done, nil
}
