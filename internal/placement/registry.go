// Package placement resolves AgentFleet clusterSelector against the
// Fleet-owned projection of Core's iam.clusters, merges
// per-cluster overrides deterministically (§3.2), and composes the
// per-cluster CR set under the render budget (§3.2 rule 4).
//
// Placement is a pure function of (generation, source digests, overrides,
// registry snapshot): same inputs ⇒ byte-identical per-cluster CR set.
package placement

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/labels"

	"github.com/weftplane/weftplane-fleet/internal/render"
)

// Cluster statuses mirrored from iam.clusters via ClusterRegistry.Update.
// Only connected/registered participate in placement (§3.2
// rule 1); retired/revoked never do.
const (
	StatusConnected   = "connected"
	StatusRegistered  = "registered"
	StatusUnreachable = "unreachable"
	StatusRetired     = "retired"
)

// Registry ops carried by ClusterRegistry.Update (§5.9).
const (
	OpRegister    = "register"
	OpLabelChange = "label-change"
	OpRetire      = "retire"
	OpRevoke      = "revoke"
	OpResync      = "resync"
)

// unreachableExpiry excludes a cluster from NEW placements after this long
// unreachable; it keeps its last applied revision either way (§3.2 rule 1).
const unreachableExpiry = 24 * time.Hour

// Entry is one projection row.
type Entry struct {
	Name   string
	Labels map[string]string
	Status string
	// UnreachableSince is zero unless status is unreachable.
	UnreachableSince time.Time
}

// Registry is the Fleet placement projection: a disposable in-memory cache
// whose label source is iam.clusters.labels. Core holds the
// truth but pushes nothing on its own — a Fleet restart LOSES every row
// until a ClusterRegistry/Update re-seeds it. The fleetctl state ConfigMap
// (Persistence) mirrors the rows across restarts; without it, a fresh
// reconcile hits errNoTargets and silently ships nothing.
type Registry struct {
	mu      sync.RWMutex
	entries map[string]Entry
}

func NewRegistry() *Registry {
	return &Registry{entries: map[string]Entry{}}
}

// Update applies one Core lifecycle event: register / label-change / retire /
// revoke / resync. A revoke removes the cluster from placement entirely
// (§5.9); retire marks it non-participating but keeps the row.
func (r *Registry) Update(op, name string, labels map[string]string, status string) error {
	if name == "" {
		return fmt.Errorf("registry update: empty cluster name")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch op {
	case OpResync:
		r.entries = map[string]Entry{}
		if status != "" && status != StatusRetired {
			r.entries[name] = Entry{Name: name, Labels: copyLabels(labels), Status: status}
		}
	case OpRegister, OpLabelChange:
		e := r.entries[name]
		e.Name = name
		e.Status = status
		if status == StatusUnreachable && e.UnreachableSince.IsZero() {
			e.UnreachableSince = time.Now().UTC()
		}
		if status != StatusUnreachable {
			e.UnreachableSince = time.Time{}
		}
		e.Labels = copyLabels(labels)
		r.entries[name] = e
	case OpRetire:
		e := r.entries[name]
		e.Name = name
		e.Status = StatusRetired
		r.entries[name] = e
	case OpRevoke:
		delete(r.entries, name)
	default:
		return fmt.Errorf("registry update: unknown op %q", op)
	}
	return nil
}

// Resync replaces the whole projection from a Core full dump.
func (r *Registry) Resync(entries []Entry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = map[string]Entry{}
	for _, e := range entries {
		r.entries[e.Name] = e
	}
}

// Snapshot returns entries sorted by name — the deterministic placement input.
func (r *Registry) Snapshot() []Entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Entry, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func copyLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// Source is the source release: digests are pinned write-time (Fleet never
// touches the Registry).
type Source struct {
	Generation int64
	Namespace  string
	Name       string
	Digest     string
	Runtime    string
	Values     map[string]any
}

// Override is one placement.overrides[] row: values only — an override may
// not change spec.artifact.digest (per-cluster artifact divergence is a NEW
// AgentFleet, §3.2 rule 3; enforced CEL-side on the CR and structurally here).
type Override struct {
	ClusterName string
	Values      map[string]any
}

// Input is the AgentFleet.spec projection.
type Input struct {
	Source    Source
	Selector  labels.Selector
	Overrides []Override
}

// Target is one resolved cluster with its merged values.
type Target struct {
	Cluster string
	Values  map[string]any
}

// FailureReason RenderBudgetExceeded (§3.2 rule 4) — event on the AgentFleet,
// no partial delivery.
const FailureRenderBudgetExceeded = "RenderBudgetExceeded"

// RenderBudgetExceeded is returned by Compose when the per-cluster CR set
// exceeds the budget: 1 MiB per desired-state message, 4 MiB absolute per
// cluster (§3.2 rule 4).
type RenderBudgetExceeded struct{ Size int }

func (e *RenderBudgetExceeded) Error() string {
	return fmt.Sprintf("render budget exceeded: %d bytes", e.Size)
}

// Resolve selects targets: label selector over the registry snapshot,
// connected/registered only, unreachable > 24h excluded from new placements
// (§3.2 rule 1). Targets are sorted by cluster name — determinism (rule 3).
func Resolve(in Input, snapshot []Entry) []Target {
	var targets []Target
	for _, e := range snapshot {
		switch e.Status {
		case StatusConnected, StatusRegistered:
			// participate
		case StatusUnreachable:
			// Unreachable stays delivery-eligible until the 24 h expiry:
			// the hub buffers frames until reconnect (at-least-once, §5.6).
			if !e.UnreachableSince.IsZero() && time.Since(e.UnreachableSince) > unreachableExpiry {
				continue
			}
		default: // retired/revoked: never
			continue
		}
		if !in.Selector.Matches(labels.Set(e.Labels)) {
			continue
		}
		ov, _ := overrideFor(in.Overrides, e.Name)
		merged := mergeValues(in.Source.Values, ov)
		targets = append(targets, Target{Cluster: e.Name, Values: merged})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].Cluster < targets[j].Cluster })
	return targets
}

// RefreshTargets recomputes each existing target's merged values from the
// refreshed source and overrides while preserving target membership and order
// (the rollout tracker's waves are keyed to that membership).
func RefreshTargets(targets []Target, src Source, overrides []Override) []Target {
	out := make([]Target, len(targets))
	for i, t := range targets {
		ov, _ := overrideFor(overrides, t.Cluster)
		out[i] = Target{Cluster: t.Cluster, Values: mergeValues(src.Values, ov)}
	}
	return out
}

// SourceFingerprint is the deterministic reship trigger input: source identity,
// runtime, values, and the sanitized source CR set including referents.
func SourceFingerprint(src Source, srcSet render.Set) (string, error) {
	crs := make([]string, 0, len(srcSet))
	for _, cr := range srcSet {
		cp := copyCR(cr)
		stripServerFields(cp)
		b, err := cp.CanonicalYAML()
		if err != nil {
			return "", fmt.Errorf("source fingerprint: %w", err)
		}
		crs = append(crs, string(b))
	}
	sort.Strings(crs)
	values := src.Values
	if values == nil {
		values = map[string]any{}
	}
	payload := struct {
		Namespace string         `json:"namespace"`
		Name      string         `json:"name"`
		Digest    string         `json:"digest"`
		Runtime   string         `json:"runtime"`
		Values    map[string]any `json:"values"`
		CRs       []string       `json:"crs"`
	}{
		Namespace: src.Namespace,
		Name:      src.Name,
		Digest:    src.Digest,
		Runtime:   src.Runtime,
		Values:    values,
		CRs:       crs,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("source fingerprint: %w", err)
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func overrideFor(overrides []Override, cluster string) (map[string]any, bool) {
	for _, o := range overrides {
		if o.ClusterName == cluster {
			return o.Values, true
		}
	}
	return nil, false
}

// mergeValues merges an override into spec.values by key (§3.2 rule 3):
// override keys win, unmentioned keys pass through, nested maps merge deeply.
func mergeValues(base, override map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		if bm, ok := out[k].(map[string]any); ok {
			if om, ok := v.(map[string]any); ok {
				out[k] = mergeValues(bm, om)
				continue
			}
		}
		out[k] = v
	}
	return out
}

// Compose builds the per-cluster CR set for one target: a copy of the source
// set with merged values on the AgentRelease and the fleet-revision stamp,
// rendered to manifest_set + digest_set (Fleet renders the
// per-cluster CR set, never runtime children).
//
// srcSet carries the source AgentRelease (identified by Source.Namespace/Name)
// plus its referents (definitions, artifacts, skills, prompts — §7.3 RBAC
// scope).
func Compose(srcSet render.Set, src Source, target Target, revision uint64) (manifest []byte, digestSet string, err error) {
	set := make(render.Set, 0, len(srcSet))
	for _, cr := range srcSet {
		cp := copyCR(cr)
		stripServerFields(cp)
		group, kind := cp.GVK()
		meta, _ := cp["metadata"].(map[string]any)
		ns, _ := meta["namespace"].(string)
		name, _ := meta["name"].(string)
		if group == "agents.weftplane.io" && kind == "AgentRelease" && ns == src.Namespace && name == src.Name {
			if err := mergeInto(cp, "spec", "values", target.Values); err != nil {
				return nil, "", err
			}
		}
		if err := cp.StampRevision(revision); err != nil {
			return nil, "", err
		}
		set = append(set, cp)
	}
	manifest, err = render.Manifest(set)
	if err != nil {
		return nil, "", err
	}
	if len(manifest) > maxMessageBytes {
		return nil, "", &RenderBudgetExceeded{Size: len(manifest)}
	}
	digestSet, err = render.DigestSet(set)
	if err != nil {
		return nil, "", err
	}
	return manifest, digestSet, nil
}

// maxMessageBytes: 1 MiB per desired-state message (§5.6); the 4 MiB absolute
// budget applies to the ungzipped set, approximated here by the manifest size
// guard plus the caller's per-cluster accounting.
const maxMessageBytes = 1 << 20

func mergeInto(cr render.CR, section, key string, vals map[string]any) error {
	sec, ok := cr[section].(map[string]any)
	if !ok {
		sec = map[string]any{}
		cr[section] = sec
	}
	cur, _ := sec[key].(map[string]any)
	sec[key] = mergeValues(cur, vals)
	return nil
}

func copyCR(c render.CR) render.CR {
	return deepCopyMap(map[string]any(c)).(map[string]any)
}

// stripServerFields removes API-server-populated state from a composed CR.
// Source CRs are read from a live cluster, so they carry managedFields,
// resourceVersion, uid, creationTimestamp, generation, ownerReferences,
// last-applied-configuration, the deletion lifecycle (finalizers,
// deletionTimestamp, deletionGracePeriodSeconds) and a top-level status:
// artifacts of the SOURCE cluster's write path. Delivered sets are
// SSA-applied cross-cluster — managedFields must be nil (apply-patch rejects
// them), a stale resourceVersion/uid conflicts, ownerReferences point at
// controllers that do not exist on the target, source deletion state would
// strand or skip the apply, and status is the target cluster's to own (the
// AgentRelease CRD has the status subresource).
func stripServerFields(cr render.CR) {
	delete(cr, "status")
	meta, ok := cr["metadata"].(map[string]any)
	if !ok {
		return
	}
	for _, k := range []string{"managedFields", "resourceVersion", "uid", "creationTimestamp", "generation", "ownerReferences", "selfLink", "finalizers", "deletionTimestamp", "deletionGracePeriodSeconds"} {
		delete(meta, k)
	}
	if ann, ok := meta["annotations"].(map[string]any); ok {
		delete(ann, "kubectl.kubernetes.io/last-applied-configuration")
		if len(ann) == 0 {
			delete(meta, "annotations")
		}
	}
}

func deepCopyMap(m map[string]any) any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = deepCopyAny(v)
	}
	return out
}

func deepCopyAny(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return deepCopyMap(t)
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = deepCopyAny(e)
		}
		return out
	default:
		return v
	}
}
