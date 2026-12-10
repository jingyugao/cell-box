// Package boxprovider is the private boundary between Cellbox and runtimes.
package boxprovider

import (
	"context"
	"encoding/json"
	"errors"
	api "github.com/jingyugao/cell-box/api/v1alpha1"
	"github.com/jingyugao/cell-box/internal/guestapi"
	"github.com/jingyugao/cell-box/internal/inventory"
	"time"
)

var ErrNotFound = errors.New("runtime not found")
var ErrUnsupported = errors.New("unsupported runtime operation")
var ErrStaleExecution = errors.New("runtime execution changed")
var ErrStaleTransition = errors.New("runtime lifecycle transition changed")
var ErrNotReady = errors.New("current runtime is not ready")
var ErrStaleVolume = errors.New("persistent volume identity changed")

type Spec struct {
	HTTPPort                 int // Optional business port exposed directly through a Kubernetes Service.
	Inventory                json.RawMessage
	BoxID                    string
	Image                    string
	Config                   guestapi.Config
	GuestIdentity            string  // Routing identity the Guest is bound to; empty for providers that do not use one.
	CPU                      float64 // Optional CPU limit; zero leaves it unset.
	MemoryMiB                int64   // Optional memory limit; zero leaves it unset.
	NodeName                 string
	Namespace                string
	GuestBinaryHostPath      string
	WorkloadSelectorHostPath string
	SharedReadOnlyHostPath   string
	HarnessHostPath          string
	DebugReadOnlyHostPath    string
	DebugReadWriteHostPath   string
	PersistentHome           bool
	HomeVolumeUID            string
	Mounts                   []api.VolumeMount
	Staged                   bool // Start guest control, but hold the configured workload until activation.
}

// VolumeSpec identifies a node-local persistent HOME volume. UID is allocated
// by the Cellbox service and remains stable across Box replacements.
type VolumeSpec struct {
	UID       string
	NodeName  string
	Namespace string
	Agent     guestapi.Identity
}

// VolumeProvider manages persistent HOME storage independently of Box runs.
type VolumeProvider interface {
	CreateVolume(context.Context, VolumeSpec) error
	DeleteVolume(context.Context, VolumeSpec) error
}

// StoppedVolumeProvider gives exclusive access to an independent volume only
// after every Box that references it has stopped and detached.
type StoppedVolumeProvider interface {
	WithStoppedVolume(context.Context, VolumeSpec, func(string) error) error
}

type Handle struct {
	Provider  string `json:"provider"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	ImageID   string `json:"imageId,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	NodeName  string `json:"nodeName,omitempty"`
}

type Observation struct {
	Generation           uint64 // Provider-owned durable execution cycle, when available.
	Phase                string // creating, running, freezing, frozen, unfreezing, checkpointing, suspending, suspended, resuming, restoring, staged, deleting, deleted, failed
	ExecutionID          string // immutable runtime identity; changes after Pod replacement
	TransitionID         string // provider lifecycle transition associated with this observation
	ObservedTransitionID string // transition token last committed by the runtime controller
	ResumePath           string // warm_pool or standard; empty when unreported
	Message              string
}

type Connection struct {
	URL string
}

// HTTPServiceProvider resolves the stable Kubernetes Service after the current
// execution has been published as a ready endpoint.
type HTTPServiceProvider interface {
	HTTPServiceAddress(context.Context, Handle, int) (string, error)
}

type Provider interface {
	Name() string
	Create(context.Context, Spec) (Handle, error)
	Inspect(context.Context, Handle) (Observation, error)
	Action(context.Context, Handle, string) error // freeze, unfreeze, suspend, resume
	Destroy(context.Context, Handle) error
	Guest(context.Context, Handle) (Connection, error)
}

// ImageCacheProvider warms the runtime image store without creating a workload.
type ImageCacheProvider interface {
	CacheImage(context.Context, string, string, string) error // image, node, namespace
}

// WarmTemplate describes a reusable runtime configuration and its share of
// the node-wide warm capacity.
type WarmTemplate struct {
	ID    string `json:"id"`
	Slots int    `json:"slots"`
	Spec  Spec   `json:"spec"`
}

// WarmPoolResources reports configured requests and limits for currently
// allocated idle warm Pods. It does not report measured runtime usage.
type WarmPoolResources struct {
	CPURequestMilli    int64 `json:"cpuRequestMilli"`
	CPULimitMilli      int64 `json:"cpuLimitMilli"`
	MemoryRequestBytes int64 `json:"memoryRequestBytes"`
	MemoryLimitBytes   int64 `json:"memoryLimitBytes"`
}

// WarmPoolObservation is a controller-published snapshot for one compatible
// runtime fingerprint on one node.
type WarmPoolObservation struct {
	PoolID         string            `json:"poolId"`
	TemplateIDs    []string          `json:"templateIds"`
	DesiredHash    string            `json:"desiredHash"`
	ObservedAt     time.Time         `json:"observedAt"`
	Stale          bool              `json:"stale"`
	RequestedSlots int               `json:"requestedSlots"`
	AllocatedSlots int               `json:"allocatedSlots"`
	ReadySlots     int               `json:"readySlots"`
	PreparingSlots int               `json:"preparingSlots"`
	FailedSlots    int               `json:"failedSlots"`
	Resources      WarmPoolResources `json:"resources"`
}

type WarmSnapshot struct {
	DesiredHash string                `json:"desiredHash"`
	ObservedAt  time.Time             `json:"observedAt"`
	Pools       []WarmPoolObservation `json:"pools"`
}

// WarmTemplateObserver reads controller snapshots; callers must not infer
// zero usage when the snapshot is absent or stale.
type WarmTemplateObserver interface {
	ObserveWarmTemplates(context.Context, string, []string) (WarmSnapshot, error)
}

// FencedGuestProvider validates the execution while resolving its
// connection, avoiding a second, independent lifecycle inspection.
type FencedGuestProvider interface {
	GuestForExecution(context.Context, Handle, string) (Connection, error)
}

// CachedGuestProvider resolves an already committed execution without runtime
// RPCs. Transport failures are returned to the caller without rediscovery.
type CachedGuestProvider interface {
	CachedGuestForExecution(context.Context, Handle, string) (Connection, error)
}

// ChangeProvider wakes lifecycle waiters when the runtime resource changes.
type ChangeProvider interface {
	WatchChanges(context.Context, Handle) (<-chan struct{}, error)
}

// TransitionProvider atomically fences a lifecycle request against the last
// transition observed by Cellbox.
type TransitionProvider interface {
	ActionTransition(context.Context, Handle, string, string, string) error // action, expected previous ID, new ID
}

// ResumeRequestProvider commits a resume with a conditional transition token.
// The request is fenced by the prior observed transition and the CR identity.
type ResumeRequestProvider interface {
	RequestResume(context.Context, Handle, string, string, ...int) error // expected previous ID, new ID, required listening ports
}

// CompletionObservationProvider streams complete lifecycle snapshots. Unlike
// ChangeProvider, updates carry the observed state and need no follow-up Inspect.
type CompletionObservationProvider interface {
	WatchObservations(context.Context, Handle) (<-chan Observation, error)
}

// InventoryProvider enumerates workloads from the runtime, without the service ledger.
type InventoryProvider interface {
	List(context.Context, string, string) ([]inventory.Record, error)
}

// ResourceInventoryProvider reads lifecycle state from resources without checking Pods.
// It is intended for display-only listings that accept eventual consistency.
type ResourceInventoryProvider interface {
	ListResources(context.Context, string, string) ([]inventory.Record, error)
}

// WorkspaceArchiveProvider captures a persistent workspace after its execution
// has stopped. It never changes the sandbox lifecycle.
type WorkspaceArchiveProvider interface {
	CaptureWorkspaceArchive(context.Context, Handle, string) (int64, string, error)
}
