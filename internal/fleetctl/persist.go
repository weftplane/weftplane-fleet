package fleetctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"

	"github.com/weftplane/weftplane-fleet/internal/placement"
)

// Persistence mirrors fleet's non-derivable state (the shipped
// payloads and counters are re-derivable — the Core→Fleet registry projection
// is NOT, and acked/conds would blank the status until the next agent
// report) into a ConfigMap so a pod restart reloads instead of silently
// skipping every reconcile with errNoTargets. Three JSON sections ride one
// CM: "registry" (the projection rows), "store" (the newest shipped payload
// per cluster) and "runs" (per-fleet acked/conditions snapshots). All state
// is small; sections are rewritten whole from in-memory mirrors on each
// save — fleet scale does not justify per-key churn.
//
// Persistence is best-effort: every failure logs loudly and
// returns without failing the caller's operation — the in-memory projection
// is already applied, and re-ship/re-seed recovers. A missing or corrupt CM
// boots empty and CONTINUES (availability first, never a crash loop).
// cmAPI is the ConfigMap surface Persistence needs, injectable for tests.
// put receives the raw update body so tests can enforce the real contract
// (the apiserver checkName-rejects a body whose metadata.name is missing or
// mismatched — a nameless body is a 400, not a silent no-op).
type cmAPI interface {
	get(ctx context.Context, ns, name string) (rv string, data map[string]string, err error)
	put(ctx context.Context, ns, name string, body []byte) error
}

type Persistence struct {
	api  cmAPI
	ns   string
	name string

	mu        sync.Mutex
	registry  json.RawMessage // last marshaled registry section
	store     map[string]persistedEntry
	runs      map[string]persistedRun
	missing   bool // CM absent: warn once per stretch
	warnedBig bool
}

// maxStateBytes is the store-section write budget (~900KiB, safely under
// the 1Mi ConfigMap object bound); registry and runs are small and always
// written. An oversized store entry is skipped with a WARN — the payload is
// re-derivable, so the degraded CM just means a GetCurrent-404 window until
// the next ship.
const maxStateBytes = 900 << 10

// validStatus is the placement status enum a loaded row must carry.
func validStatus(s string) bool {
	switch s {
	case placement.StatusConnected, placement.StatusRegistered, placement.StatusUnreachable, placement.StatusRetired:
		return true
	}
	return false
}

type persistedEntry struct {
	Revision     uint64 `json:"revision"`
	Manifest     []byte `json:"manifest"`
	DigestSet    string `json:"digestSet"`
	SignatureRef string `json:"signatureRef,omitempty"`
}

type persistedRun struct {
	Acked map[string]uint64             `json:"acked,omitempty"`
	Conds map[string][]metav1.Condition `json:"conds,omitempty"`
}

// stateCM is the minimal ConfigMap shape persistence reads and writes.
type stateCM struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Data map[string]string `json:"data,omitempty"`
}

// NewPersistence wires the state ConfigMap client. The CM itself is chart-
// rendered (fleet RBAC is get/patch/update on the named object, never
// create) — a missing CM degrades to in-memory-only with a loud log.
func NewPersistence(c *rest.Config, ns, name string) (*Persistence, error) {
	config := rest.CopyConfig(c)
	gv := schema.GroupVersion{Version: "v1"}
	config.GroupVersion = &gv
	config.APIPath = "/api"
	config.ContentType = "application/json"
	config.NegotiatedSerializer = scheme.Codecs.WithoutConversion()
	client, err := rest.RESTClientFor(config)
	if err != nil {
		return nil, err
	}
	return &Persistence{
		api:   restCM{client},
		ns:    ns,
		name:  name,
		store: map[string]persistedEntry{},
		runs:  map[string]persistedRun{},
	}, nil
}

func (p *Persistence) get(ctx context.Context) (string, map[string]string, error) {
	return p.api.get(ctx, p.ns, p.name)
}

// put builds the ConfigMap update body. The object identity MUST travel in
// metadata: the URL path alone does not satisfy the apiserver's update
// validation (checkName rejects a body whose metadata.name is missing or
// mismatched), and a nameless body 400s every save — durability inert.
func (p *Persistence) put(ctx context.Context, rv string, data map[string]string) error {
	body, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"name": p.name, "namespace": p.ns, "resourceVersion": rv},
		"data":     data,
	})
	if err != nil {
		return err
	}
	return p.api.put(ctx, p.ns, p.name, body)
}

// restCM adapts a rest.Interface to cmAPI (the corev1 ConfigMap paths).
type restCM struct{ client rest.Interface }

func (r restCM) get(ctx context.Context, ns, name string) (string, map[string]string, error) {
	result := r.client.Get().AbsPath("/api/v1/namespaces", ns, "configmaps", name).Do(ctx)
	if err := result.Error(); err != nil {
		return "", nil, err
	}
	raw, err := result.Raw()
	if err != nil {
		return "", nil, err
	}
	var cm stateCM
	if err := json.Unmarshal(raw, &cm); err != nil {
		return "", nil, err
	}
	return cm.Metadata.ResourceVersion, cm.Data, nil
}

func (r restCM) put(ctx context.Context, ns, name string, body []byte) error {
	return r.client.Put().AbsPath("/api/v1/namespaces", ns, "configmaps", name).Body(bytes.NewReader(body)).Do(ctx).Error()
}

var errStateMissing = errors.New("state configmap absent")

// save writes all sections, conflict-retried. Sections not yet marshaled by
// this process are preserved from the CM's current data.
func (p *Persistence) save(ctx context.Context, sections map[string]string) error {
	var lastErr error
	for i := 0; i < 3; i++ {
		rv, cur, err := p.get(ctx)
		if err != nil {
			if apierrors.IsNotFound(err) {
				if !p.missing {
					p.missing = true
					slog.Error("state configmap absent; persistence is degraded until it is recreated (chart renders it; deletion = state reset, re-seed required)", "configmap", p.ns+"/"+p.name)
				}
				return errStateMissing
			}
			return err
		}
		p.missing = false
		if sections["registry"] == "" {
			if r, ok := cur["registry"]; ok {
				sections["registry"] = r
			}
		}
		if err := p.put(ctx, rv, sections); err != nil {
			lastErr = err
			if apierrors.IsConflict(err) {
				continue
			}
			return err
		}
		return nil
	}
	return lastErr
}

// Load reloads persisted state at boot: registry rows resync the projection,
// store entries republish the delivery-pull payloads, run snapshots serve
// ensureRun. Missing or corrupt state boots empty and CONTINUES — never a
// crash loop on bad data.
func (p *Persistence) Load(ctx context.Context, reg *placement.Registry, st *Store) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	gctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, data, err := p.get(gctx)
	if err != nil {
		if apierrors.IsNotFound(err) {
			slog.Info("no state configmap; starting with an empty projection (re-seed via ClusterRegistry/Update if clusters were registered before)", "configmap", p.ns+"/"+p.name)
			return nil
		}
		return err
	}
	if raw := data["registry"]; raw != "" {
		var rows []placement.Entry
		if err := json.Unmarshal([]byte(raw), &rows); err != nil {
			slog.Error("state configmap registry section is corrupt; booting with an empty projection", "configmap", p.ns+"/"+p.name, "err", err)
		} else {
			// Cheap hardening: a tampered CM must not boot invalid rows into
			// targets. Rows without a name or a known status are skipped with
			// a WARN — a poisoned projection is at least loud.
			valid := make([]placement.Entry, 0, len(rows))
			for _, row := range rows {
				if row.Name == "" || !validStatus(row.Status) {
					slog.Warn("state configmap registry row invalid; skipping", "name", truncate(row.Name, 64), "status", row.Status)
					continue
				}
				valid = append(valid, row)
			}
			reg.Resync(valid)
		}
	}
	if raw := data["store"]; raw != "" {
		var entries map[string]persistedEntry
		if err := json.Unmarshal([]byte(raw), &entries); err != nil {
			slog.Error("state configmap store section is corrupt; delivery-pull serves empty until the next ship", "configmap", p.ns+"/"+p.name, "err", err)
		} else {
			p.store = entries
			for cluster, e := range entries {
				st.Publish(cluster, entry{revision: e.Revision, manifest: e.Manifest, digestSet: e.DigestSet, signature: e.SignatureRef})
			}
		}
	}
	if raw := data["runs"]; raw != "" {
		var runs map[string]persistedRun
		if err := json.Unmarshal([]byte(raw), &runs); err != nil {
			slog.Error("state configmap runs section is corrupt; statuses re-derive from agent reports", "configmap", p.ns+"/"+p.name, "err", err)
		} else {
			p.runs = runs
		}
	}
	return nil
}

// SaveRegistry persists the full projection snapshot (called after each
// applied ClusterRegistry.Update).
func (p *Persistence) SaveRegistry(entries []placement.Entry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	raw, err := json.Marshal(entries)
	if err != nil {
		slog.Error("marshal registry snapshot", "err", err)
		return
	}
	p.registry = raw
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.save(ctx, p.sections()); err != nil && !errors.Is(err, errStateMissing) {
		slog.Error("state persistence failed (in-memory projection still applied)", "err", err)
	}
}

// SaveStoreEntry mirrors one newly shipped payload into the store section.
func (p *Persistence) SaveStoreEntry(cluster string, e entry) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.store[cluster] = persistedEntry{Revision: e.revision, Manifest: e.manifest, DigestSet: e.digestSet, SignatureRef: e.signature}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.save(ctx, p.sections()); err != nil && !errors.Is(err, errStateMissing) {
		slog.Error("state persistence failed (payload still serving in-memory)", "cluster", cluster, "err", err)
	}
}

// SaveRun mirrors one fleet's acked/conditions snapshot (called on status
// writes for live runs only — a synthetic status write must not wipe it).
func (p *Persistence) SaveRun(key string, acked map[string]uint64, conds map[string][]metav1.Condition) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs[key] = persistedRun{Acked: maps.Clone(acked), Conds: cloneConds(conds)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.save(ctx, p.sections()); err != nil && !errors.Is(err, errStateMissing) {
		slog.Error("state persistence failed", "fleet", key, "err", err)
	}
}

// cloneConds deep-copies the per-cluster condition slices so the mirror does
// not alias the caller's maps (run.conds is mutated in place by the sink).
func cloneConds(in map[string][]metav1.Condition) map[string][]metav1.Condition {
	if in == nil {
		return nil
	}
	out := make(map[string][]metav1.Condition, len(in))
	for k, v := range in {
		out[k] = slices.Clone(v)
	}
	return out
}

// RunSnapshot returns the persisted acked/conditions for one fleet key.
func (p *Persistence) RunSnapshot(key string) (persistedRun, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	run, ok := p.runs[key]
	return run, ok
}

// sections builds the desired CM data under the write budget: registry and
// runs are small and always written; store entries are added in sorted
// cluster order until the budget is exhausted (skips are loud and safe —
// payloads re-derive on the next ship).
func (p *Persistence) sections() map[string]string {
	out := map[string]string{}
	if len(p.registry) > 0 {
		out["registry"] = string(p.registry)
	}
	if raw, err := json.Marshal(p.runs); err == nil {
		out["runs"] = string(raw)
	}
	store := map[string]persistedEntry{}
	total := 0
	for _, k := range slices.Sorted(maps.Keys(p.store)) {
		e := p.store[k]
		raw, err := json.Marshal(e)
		if err != nil {
			continue
		}
		if total+len(raw) > maxStateBytes {
			if !p.warnedBig {
				slog.Warn("state configmap budget exceeded; oversized payloads ride in-memory only (re-ship re-derives them)", "budget", maxStateBytes)
				p.warnedBig = true
			}
			continue
		}
		total += len(raw)
		store[k] = e
	}
	if raw, err := json.Marshal(store); err == nil {
		out["store"] = string(raw)
	}
	return out
}
