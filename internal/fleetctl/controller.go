package fleetctl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/placement"
	"github.com/weftplane/weftplane-fleet/internal/render"
	"github.com/weftplane/weftplane-fleet/internal/rollout"
)

// AbortAnnotation is how Core drives a manual abort (§3.3, S-op-2.6): the
// value is "<generation>", optionally ":rollback" to also revert shipped
// clusters. Any other value is ignored with a loud log.
const AbortAnnotation = "agents.weftplane.io/fleet-abort"

// WorkspaceAnnotation is the Core-owned workspace UUID marker Fleet mirrors
// from the source AgentRelease onto AgentFleet metadata so Core can enforce
// AgentFleet ownership without inferring it from release names or namespaces.
const WorkspaceAnnotation = "weftplane.io/workspace"

// ReleaseNamespaceAnnotation optionally points at the namespace holding the
// source AgentRelease when it differs from the AgentFleet namespace (Core
// creates releases in project namespaces while AgentFleets live in Fleet's
// namespace). Absent or empty means the AgentFleet namespace.
const ReleaseNamespaceAnnotation = "weftplane.io/release-namespace"

// workspaceUUIDShape rejects any release marker that is not a canonical
// lowercase UUID; invalid markers are treated as absent (fail closed).
var workspaceUUIDShape = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// dns1123LabelShape matches a Kubernetes DNS-1123 label (length checked separately).
var dns1123LabelShape = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// sourceNamespace resolves the namespace holding the source AgentRelease. The
// annotation is an untrusted pointer: empty defaults to the AgentFleet
// namespace; any non-empty value must be a DNS-1123 label or resolution fails
// closed with an error rather than falling back to the AgentFleet namespace.
func sourceNamespace(f *agentfleet.AgentFleet) (string, error) {
	ns := f.GetAnnotations()[ReleaseNamespaceAnnotation]
	if ns == "" {
		return f.GetNamespace(), nil
	}
	if len(ns) > 63 || !dns1123LabelShape.MatchString(ns) {
		return "", fmt.Errorf("invalid %s annotation %q: must be a DNS-1123 label", ReleaseNamespaceAnnotation, truncate(ns, 64))
	}
	return ns, nil
}

// PreFlight is the gate evaluation (§5.9): Fleet submits
// (cluster, revision, manifestSet, digestSet) and must not ship on deny or
// unavailability — fail closed.
type PreFlight interface {
	Allow(ctx context.Context, cluster string, revision uint64, manifest []byte, digestSet string) (decisionID string, err error)
}

// DenyAll is the fail-closed default until Core's preflight proxy exists:
// nothing ships, and the block is loud on the AgentFleet status.
type DenyAll struct{}

func (DenyAll) Allow(_ context.Context, _ string, _ uint64, _ []byte, _ string) (string, error) {
	return "", errors.New("preflight unavailable (D-fleet-04 fail closed)")
}

// Options configures the controller.
type Options struct {
	// Fleets is the typed AgentFleet client (get/list/watch + status writes).
	Fleets agentfleet.Interface
	// Namespace is the watch scope: the fleet chart's release namespace, the
	// RBAC boundary of the fleet SA (§7.2 namespaced Role).
	Namespace string
	// Registry is the placement projection.
	Registry *placement.Registry
	// Reader resolves the source release + referents.
	Reader *ReleaseReader
	// Preflight gates shipping; nil denies (fail closed).
	Preflight PreFlight
	// Events records k8s Events on the AgentFleet; nil skips.
	Events *Eventer
	// WatchFleets is a timeout-free client used ONLY for watches (INFO-A):
	// nil falls back to Fleets (tests, embedders without a second clientset).
	WatchFleets agentfleet.Interface
	// Persist, when set, mirrors non-derivable state (registry rows, shipped
	// payloads, per-run acked/conds) into the state ConfigMap so a restart
	// reloads instead of silently skipping with errNoTargets. Nil disables.
	Persist *Persistence
	// Signer produces the per-ship signature_ref
	// (docs/signature-ref-contract.md). Nil disables signing: ships carry an
	// empty signature_ref, which agents with a pinned trust root refuse —
	// enforcement lives at the agent's policy (§3), never a ship-block here.
	Signer *Signer
	// Resync is the list period; source-digest changes are picked up here.
	Resync time.Duration
	// Now is injectable for tests.
	Now func() time.Time
}

// Controller is the wave loop. All mutating paths serialize on mu (§3.3
// leader discipline); Store reads are lock-free against it.
type Controller struct {
	opts           Options
	store          *Store
	mu             sync.Mutex
	runs           map[string]*fleetRun
	metrics        *Metrics
	warnedNoSigner bool
}

func New(opts Options) *Controller {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Controller{opts: opts, store: NewStore(), runs: map[string]*fleetRun{}, metrics: NewMetrics()}
}

// Store exposes the DesiredStateSource backing state.
func (c *Controller) Store() *Store { return c.store }

// Metrics exposes the /metrics surface handler (fleet_* metrics, §9.3).
func (c *Controller) Metrics() *Metrics { return c.metrics }

// observeMetrics refreshes the fleet's wave progress and per-cluster revision
// lag gauges. Callers hold c.mu (or have exclusive run access).
func (c *Controller) observeMetrics(key string, run *fleetRun) {
	if run.tracker == nil || len(run.targets) == 0 {
		c.metrics.RemoveFleet(key)
		return
	}
	wave, ready, targeted := run.tracker.WaveProgress()
	lags := make(map[string]uint64, len(run.targets))
	policy := map[string]int{}
	for _, t := range run.targets {
		if rev, ok := run.shipped[t.Cluster]; ok && rev > run.acked[t.Cluster] {
			lags[t.Cluster] = rev - run.acked[t.Cluster]
		} else {
			lags[t.Cluster] = 0
		}
		for _, c := range run.conds[t.Cluster] {
			if c.Type == CondPolicyEnforced {
				if c.Status == metav1.ConditionTrue {
					policy[t.Cluster] = 1
				} else {
					policy[t.Cluster] = 0
				}
			}
		}
	}
	c.metrics.ObserveFleet(key, wave, ready, targeted, lags, policy)
}

// fleetClient binds the typed client to one namespace.
func (c *Controller) fleetClient(ns string) agentfleet.AgentFleetInterface {
	return c.opts.Fleets.AgentFleets(ns)
}

// watchClient binds the timeout-free watch client to one namespace (INFO-A).
func (c *Controller) watchClient(ns string) agentfleet.AgentFleetInterface {
	fleets := c.opts.WatchFleets
	if fleets == nil {
		fleets = c.opts.Fleets
	}
	return fleets.AgentFleets(ns)
}

// Sink is the StatusIngest target: one relayed agent report (identity
// re-checked by the server). GATE-SCOPED via MapReport.
//
// Trust boundary: report contents are agent-reported
// and treated as untrusted input — they steer wave advance and auto-abort
// only through the tracker's gated, hub-side decisions, and a CR write
// can force a revert/accelerate wave only because revert payloads are
// hub-signed, previously-published revisions replayed from the store's
// own history. The transport is mTLS and the peer is pinned to sa/core
// (server.RequireCoreCaller); per-agent writer identity/attribution past
// the relaying Core identity is deferred hardening (design §12).
func (c *Controller) Sink(cluster string, report *controlstreamv1.StatusReport) error {
	if cluster == "" || report == nil {
		return errors.New("fleetctl: empty relay")
	}
	ctx, cancel := context.WithTimeout(context.Background(), sinkBudget)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, run := range c.runs {
		if !run.holds(cluster) {
			continue
		}
		shipped, ok := run.tracker.Current(cluster)
		if !ok {
			continue
		}
		o := MapReport(report, shipped.Revision)
		o.Cluster = cluster
		if o.Applied {
			run.acked[cluster] = shipped.Revision
		}
		decision, autoAbort := run.tracker.Observe(o)
		if decision == rollout.DecisionAdvanceWave {
			// Observe's decision is one cluster's sustained-Ready streak; the
			// wave advances only through the full gate (every current-wave
			// cluster reported, or the time-based fallback cleared).
			if adv, unverified := run.tracker.WaveReady(c.opts.Now(), c.unreachable()); adv {
				c.noteUnverified(ctx, run, unverified)
				run.tracker.AdvanceWave()
				c.shipNextWave(ctx, key, run)
			}
		}
		if autoAbort != nil {
			c.metrics.Abort(AbortCauseRegression)
			c.revert(ctx, key, run, autoAbort.Clusters,
				fmt.Sprintf("auto-abort: generation %d revision %d regressed on %s", run.spec.Generation, autoAbort.Revision, strings.Join(autoAbort.Clusters, ",")))
			run.noteAutoAbort(run.spec.Generation)
			run.abortedGen = run.spec.Generation
		}
		run.noteConditions(cluster, report)
		if err := c.writeStatus(ctx, key, run); err != nil {
			return err
		}
		c.observeMetrics(key, run)
	}
	return nil
}

// fleetRun is one AgentFleet's live rollout state.
type fleetRun struct {
	ns      string
	name    string
	tracker *rollout.Tracker
	spec    rollout.Spec
	srcSet  render.Set
	proj    Projection
	psrc    placement.Source
	targets []placement.Target
	// shipped holds the last Published revision per cluster — the
	// never-re-ship guard and the counter carry-over across generations.
	shipped map[string]uint64
	// acked holds the last revision a cluster's report confirmed via the
	// applied_fleet_revision stamp — the Placed gate input.
	acked map[string]uint64
	// restored are the counters carried in from status/prior run — the
	// perCluster truth for targets the new generation has not shipped yet.
	restored map[string]uint64
	// sourceFingerprint is the desired source snapshot; lastShippedFingerprint
	// is the snapshot whose shipWave0 completed (§3.3). "" until the first ship.
	sourceFingerprint      string
	lastShippedFingerprint string
	// conds per cluster, last report wins (fan-in into perCluster).
	conds map[string][]metav1.Condition
	// preflightBlocks carries the last per-cluster deny/unavailable reason.
	preflightBlocks map[string]string
	// autoAborts are the generations this run auto-aborted on — the durable
	// halt record across restarts (the manual-abort path re-rides its
	// annotation instead).
	autoAborts []int64
	// abortedGen is the generation currently halted (0 = active). It is the
	// sole abort state — handledAbort is only the annotation-dedup cursor.
	abortedGen int64
	// handledAbort is the last generation seen on the abort annotation;
	// resetting it would let a stale annotation re-fire.
	handledAbort int64
}

// maxEventNote bounds Event notes (the events API rejects >1KiB).
const maxEventNote = 1024

// reasonShape is the vendored CRD's condition reason pattern — a Reason that
// fails it would 422 the status write and wedge fan-in.
var reasonShape = regexp.MustCompile(`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`)

// typeShape is the vendored CRD's condition type pattern (CamelCase or
// prefix/CamelCase); the CRD also bounds Type ≤ 316 and Reason ≤ 1024 —
// the pattern alone does not encode those lengths, so they are checked
// separately. Status is an enum, not a pattern.
var typeShape = regexp.MustCompile(`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])$`)

const (
	maxConditionType   = 316
	maxConditionReason = 1024
	// maxAgentConditions caps agent-reported conditions kept per cluster.
	// The vendored CRD sets no maxItems on perCluster.conditions, so an
	// unbounded report would grow the sole-writer status write toward the
	// etcd object bound and 422-loop every subsequent write.
	maxAgentConditions = 64
)

// sinkBudget bounds the Sink's in-lock work: a hung hub degrades to slow,
// never stalls the watch loop (the rest.Config.Timeout covers the rest).
const sinkBudget = 30 * time.Second

// truncate bounds s to n bytes with an explicit marker (notes, logs).
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}

// errNoTargets: the clusterSelector matched nothing — a status condition,
// not a permanent reconcile error.
var errNoTargets = errors.New("fleetctl: clusterSelector matched no targets")

func (r *fleetRun) holds(cluster string) bool {
	for _, t := range r.targets {
		if t.Cluster == cluster {
			return true
		}
	}
	return false
}

func (r *fleetRun) target(cluster string) (placement.Target, bool) {
	for _, t := range r.targets {
		if t.Cluster == cluster {
			return t, true
		}
	}
	return placement.Target{}, false
}

// noteConditions relays agent-reported conditions into the status surface.
// Agent reports are untrusted input: every field is validated against the
// vendored CRD (Type pattern+length, Status enum, Reason pattern+length,
// Message bound) — anything that would 422 the sole-writer write is dropped
// or rewritten with the original preserved in the message.
func (r *fleetRun) noteConditions(cluster string, report *controlstreamv1.StatusReport) {
	var cs []metav1.Condition
	for _, snap := range report.GetConditions() {
		if snap.GetType() == CondViolation {
			continue
		}
		typ := snap.GetType()
		if !typeShape.MatchString(typ) || len(typ) > maxConditionType {
			// No valid rewrite preserves the condition's identity — drop it.
			continue
		}
		status := snap.GetStatus()
		reason := snap.GetReason()
		msg := snap.GetMessage()
		if status != "True" && status != "False" && status != "Unknown" {
			msg = truncate(fmt.Sprintf("%s: %s", status, snap.GetMessage()), 4096)
			status = "Unknown"
		}
		if !reasonShape.MatchString(reason) || len(reason) > maxConditionReason {
			reason = "AgentReported"
			msg = truncate(fmt.Sprintf("%s: %s", snap.GetReason(), msg), 4096)
		}
		// The pass-through path needs the bound too: the CRD caps Message at
		// 32768 and an unbounded agent Message would 422 the write verbatim.
		msg = truncate(msg, 4096)
		cs = append(cs, metav1.Condition{
			Type:               typ,
			Status:             metav1.ConditionStatus(status),
			Reason:             reason,
			Message:            msg,
			LastTransitionTime: metav1.Now(),
		})
	}
	if len(cs) > maxAgentConditions {
		total := len(cs)
		cs = cs[:maxAgentConditions-1]
		slog.Warn("agent conditions capped", "cluster", cluster, "kept", maxAgentConditions-1, "dropped", total-maxAgentConditions+1)
		cs = append(cs, metav1.Condition{
			Type:               "ConditionsTruncated",
			Status:             metav1.ConditionTrue,
			Reason:             "AgentConditionsCapped",
			Message:            fmt.Sprintf("%d of %d agent-reported conditions dropped (cap %d)", total-maxAgentConditions+1, total, maxAgentConditions),
			LastTransitionTime: metav1.Now(),
		})
	}
	r.conds[cluster] = cs
}

func (r *fleetRun) noteAutoAbort(gen int64) {
	for i := range r.autoAborts {
		if r.autoAborts[i] == gen {
			return
		}
	}
	r.autoAborts = append(r.autoAborts, gen)
}

// targetNames is the sorted target set (Tracker input).
func (r *fleetRun) targetNames() []string {
	names := make([]string, len(r.targets))
	for i, t := range r.targets {
		names[i] = t.Cluster
	}
	return names
}

// startFreshRollout rebuilds the tracker after an abort once the desired
// state changed: the new payload is a new rollout and the halt (with its
// durable record for this generation) clears — the status surface never
// says Aborted while shipping is active. Counters carry via Restore so
// revisions stay monotonic.
func (r *fleetRun) startFreshRollout() {
	tracker, err := rollout.NewTracker(r.spec, r.targetNames())
	if err != nil {
		return // target set emptied: nothing to ship
	}
	// Counters carry from BOTH shipped and restored: a cluster that had not
	// shipped when the abort fired still owns its restored revision — seeding
	// from shipped alone would re-consume it (per-cluster PK reuse).
	seen := make(map[string]uint64, len(r.shipped)+len(r.restored))
	for cluster, rev := range r.shipped {
		if rev > seen[cluster] {
			seen[cluster] = rev
		}
	}
	for cluster, rev := range r.restored {
		if rev > seen[cluster] {
			seen[cluster] = rev
		}
	}
	pc := make([]rollout.PerCluster, 0, len(seen))
	for cluster, rev := range seen {
		pc = append(pc, rollout.PerCluster{Cluster: cluster, Revision: rev})
	}
	tracker.Restore(pc)
	r.tracker = tracker
	r.abortedGen = 0
	r.autoAborts = removeGen(r.autoAborts, r.spec.Generation)
}

func removeGen(gens []int64, gen int64) []int64 {
	out := gens[:0]
	for _, g := range gens {
		if g != gen {
			out = append(out, g)
		}
	}
	return out
}

// noteUnverified events + logs a time-based fallback advance (S-fleet-3.3):
// the clusters that never reported ride the fallback and count toward
// auto-abort hysteresis.
func (c *Controller) noteUnverified(ctx context.Context, run *fleetRun, unverified []string) {
	if len(unverified) == 0 {
		return
	}
	slog.Warn("wave advanced with unverified clusters", "fleet", run.ns+"/"+run.name, "clusters", unverified)
	c.event(ctx, run, "WaveAdvancedUnverified", fmt.Sprintf("generation %d: advanced over unverified clusters %s", run.spec.Generation, strings.Join(unverified, ",")))
}

// Reconcile processes one fleet key ("ns/name"): watch events and the resync
// tick both land here — the tick is also how source-digest changes are
// picked up (§3.3 "resolved digests" trigger).
func (c *Controller) Reconcile(ctx context.Context, ns, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := ns + "/" + name
	f, err := c.fleetClient(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Only a deleted fleet drops the run (c.mu already held):
			// referent 404s surface as ensureRun fetch errors and must keep
			// the run (auto-abort stays live for its clusters).
			delete(c.runs, key)
			c.metrics.RemoveFleet(key)
			return nil
		}
		return fmt.Errorf("get fleet %s: %w", key, err)
	}

	if run, ok := c.runs[key]; ok {
		c.handleAbortAnnotation(ctx, key, run, f)
	}

	if err := c.syncWorkspaceAnnotation(ctx, key, f); err != nil {
		return err
	}

	run, err := c.ensureRun(ctx, key, f)
	if err != nil {
		if errors.Is(err, errNoTargets) {
			// A selector matching nothing is a status surface, not an error
			// loop; a later selector/registry change reconciles normally.
			// LOUD, deliberately: an empty registry here is usually a lost
			// projection (restart without persistence) — the status write
			// alone made this failure invisible.
			slog.Warn("clusterSelector matched no targets; fleet will not ship",
				"fleet", key,
				"selector", f.Spec.Placement.ClusterSelector,
				"registry_entries", len(c.opts.Registry.Snapshot()))
			st := &fleetRun{ns: f.GetNamespace(), name: f.GetName(), shipped: map[string]uint64{}, acked: map[string]uint64{}, restored: map[string]uint64{}, conds: map[string][]metav1.Condition{}}
			c.metrics.RemoveFleet(key)
			return c.writeStatus(ctx, key, st)
		}
		return err
	}
	defer c.observeMetrics(key, run)

	switch {
	case len(run.shipped) == 0:
		// A halt recorded for the current generation out-ranks the
		// first ship — a manual abort racing wave0 must win. This path never
		// clears a halt (no fingerprint has shipped to change from) and never
		// ships into one; the escape is a generation bump.
		if !run.tracker.Halted() {
			if err := c.shipWave0(ctx, key, run); err != nil {
				return err
			}
		}
	case run.lastShippedFingerprint != run.sourceFingerprint:
		if run.tracker.Halted() {
			// A post-abort source change is a fresh rollout
			// — the halt clears first, so shipping never happens while the
			// status says Aborted.
			run.startFreshRollout()
		}
		if err := c.shipWave0(ctx, key, run); err != nil {
			return err
		}
	default:
		// In-progress rollout: advance when the shipped wave is gated through.
		if adv, unverified := run.tracker.WaveReady(c.opts.Now(), c.unreachable()); adv {
			c.noteUnverified(ctx, run, unverified)
			run.tracker.AdvanceWave()
			c.shipNextWave(ctx, key, run)
		}
	}
	return c.writeStatus(ctx, key, run)
}

// syncWorkspaceAnnotation mirrors the source release's Core-owned workspace
// marker onto AgentFleet metadata using a key-scoped JSON merge patch. The
// source release is read from the resolved source namespace (AgentFleet
// namespace unless weftplane.io/release-namespace points elsewhere); the
// marker is always written to the AgentFleet in its own namespace. A
// missing/invalid release marker, an invalid release-namespace annotation, an
// empty releaseRef name, or a NotFound source release removes only the
// Fleet-mirrored key (fail closed); only non-NotFound read errors leave the
// existing marker untouched for normal reconcile retry (documented
// revocation-lag residual).
func (c *Controller) syncWorkspaceAnnotation(ctx context.Context, key string, f *agentfleet.AgentFleet) error {
	sourceNS, nsErr := sourceNamespace(f)
	if nsErr != nil {
		slog.Warn("invalid release namespace annotation; treating workspace marker as absent", "fleet", key, "err", nsErr)
		if _, hasCurrent := f.GetAnnotations()[WorkspaceAnnotation]; hasCurrent {
			return c.patchWorkspaceAnnotation(ctx, f, nil)
		}
		return nil
	}
	marker, present, err := c.opts.Reader.WorkspaceMarker(ctx, sourceNS, f.Spec.ReleaseRef.Name)
	if err != nil && !apierrors.IsNotFound(err) {
		slog.Warn("workspace marker read failed; leaving AgentFleet annotation unchanged", "fleet", key, "err", err)
		return nil
	}
	current, hasCurrent := f.GetAnnotations()[WorkspaceAnnotation]
	if err == nil && present && workspaceUUIDShape.MatchString(marker) {
		if hasCurrent && current == marker {
			return nil
		}
		return c.patchWorkspaceAnnotation(ctx, f, marker)
	}
	if !hasCurrent {
		return nil
	}
	return c.patchWorkspaceAnnotation(ctx, f, nil)
}

func (c *Controller) patchWorkspaceAnnotation(ctx context.Context, f *agentfleet.AgentFleet, value any) error {
	data, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]any{WorkspaceAnnotation: value},
		},
	})
	if err != nil {
		return err
	}
	if _, err := c.fleetClient(f.GetNamespace()).Patch(ctx, f.GetName(), types.MergePatchType, data, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("sync workspace annotation %s/%s: %w", f.GetNamespace(), f.GetName(), err)
	}
	return nil
}

// handleAbortAnnotation processes the manual-abort annotation against run:
// tracker.Abort validates the generation, so an annotation for a generation
// the controller does not hold no-ops. It must run even when the run was
// just created — a restart/failover meets the annotation already on the
// object, and the fresh run must honor the halt instead of shipping wave0
// into it.
func (c *Controller) handleAbortAnnotation(ctx context.Context, key string, run *fleetRun, f *agentfleet.AgentFleet) {
	gen, rollback, ok := parseAbort(f.GetAnnotations()[AbortAnnotation])
	if !ok || gen <= run.handledAbort {
		return
	}
	affected, aerr := run.tracker.Abort(gen, rollback)
	if aerr != nil {
		// A stale generation is a no-op, not an error: Core may abort
		// a generation the controller has not shipped yet.
		slog.Warn("abort ignored", "fleet", key, "err", aerr)
		return
	}
	run.handledAbort = gen
	run.abortedGen = gen
	c.metrics.Abort(AbortCauseManual)
	if rollback && len(affected) > 0 {
		c.revert(ctx, key, run, affected, fmt.Sprintf("manual abort generation %d", gen))
	} else {
		// Nothing to revert (no rollback, or nothing shipped) —
		// the abort is still evented with the generation.
		c.event(ctx, run, "RolloutAborted", fmt.Sprintf("manual abort generation %d", gen))
	}
}

func parseAbort(v string) (gen int64, rollback bool, ok bool) {
	if v == "" {
		return 0, false, false
	}
	rollback = strings.HasSuffix(v, ":rollback")
	s := strings.TrimSuffix(v, ":rollback")
	gen, err := strconv.ParseInt(s, 10, 64)
	if err != nil || gen < 0 {
		slog.Warn("unparseable abort annotation ignored", "value", truncate(v, 256))
		return 0, false, false
	}
	return gen, rollback, true
}

// ensureRun reuses the live tracker while the generation is unchanged;
// a new generation rebuilds it with counters carried over from the prior
// run and status.perCluster (the per-cluster sequence never
// regresses, and re-derivation is the only state).
func (c *Controller) ensureRun(ctx context.Context, key string, f *agentfleet.AgentFleet) (*fleetRun, error) {
	ns, name := f.GetNamespace(), f.GetName()
	sourceNS, err := sourceNamespace(f)
	if err != nil {
		return nil, fmt.Errorf("fleet %s: %w", key, err)
	}
	if run, ok := c.runs[key]; ok && run.spec.Generation == f.GetGeneration() {
		// Same generation: the source snapshot may have moved (§3.3 source
		// fingerprint trigger) — re-fetch and rebuild the full placement source
		// and target values; Reconcile notices the fingerprint change. A failed
		// fetch keeps the run and its prior snapshot serving (availability);
		// the error retries next pass.
		srcSet, proj, err := c.opts.Reader.Fetch(ctx, sourceNS, f.Spec.ReleaseRef.Name)
		if err != nil {
			return nil, err
		}
		psrc := placement.Source{
			Generation: f.GetGeneration(),
			Namespace:  sourceNS,
			Name:       f.Spec.ReleaseRef.Name,
			Digest:     proj.Digest,
			Runtime:    proj.Adapter,
			Values:     proj.Values,
		}
		fp, err := placement.SourceFingerprint(psrc, srcSet)
		if err != nil {
			return nil, err
		}
		run.srcSet, run.proj, run.psrc = srcSet, proj, psrc
		run.sourceFingerprint = fp
		run.targets = placement.RefreshTargets(run.targets, psrc, placementOverrides(f))
		return run, nil
	}
	strategy, pct, pause := strategyOf(f.Spec.Placement.Strategy)
	run := &fleetRun{
		ns:       ns,
		name:     name,
		shipped:  map[string]uint64{},
		acked:    map[string]uint64{},
		restored: map[string]uint64{},
		conds:    map[string][]metav1.Condition{},
		spec: rollout.Spec{
			Generation:    f.GetGeneration(),
			Strategy:      strategy,
			TargetPercent: int(pct),
			PauseDuration: pause,
		},
	}
	srcSet, proj, err := c.opts.Reader.Fetch(ctx, sourceNS, f.Spec.ReleaseRef.Name)
	if err != nil {
		return nil, err
	}
	psrc := placement.Source{
		Generation: f.GetGeneration(),
		Namespace:  sourceNS,
		Name:       f.Spec.ReleaseRef.Name,
		Digest:     proj.Digest,
		Runtime:    proj.Adapter,
		Values:     proj.Values,
	}
	fp, err := placement.SourceFingerprint(psrc, srcSet)
	if err != nil {
		return nil, err
	}
	run.srcSet, run.proj, run.psrc, run.sourceFingerprint = srcSet, proj, psrc, fp
	targets, err := c.resolveTargets(f, psrc)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, errNoTargets
	}
	run.targets, run.psrc, run.preflightBlocks = targets, psrc, map[string]string{}
	names := make([]string, len(targets))
	for i, t := range targets {
		names[i] = t.Cluster
	}
	tracker, err := rollout.NewTracker(run.spec, names)
	if err != nil {
		return nil, err
	}
	// Counters: the prior run's shipped revisions are fresher than status;
	// both feed Restore, which takes the max.
	var pc []rollout.PerCluster
	for _, s := range f.Status.PerCluster {
		pc = append(pc, rollout.PerCluster{Cluster: s.Cluster, Revision: uint64(s.Revision)})
	}
	if prior, ok := c.runs[key]; ok {
		run.handledAbort = prior.handledAbort
		run.abortedGen = prior.abortedGen
		run.lastShippedFingerprint = prior.lastShippedFingerprint
		run.autoAborts = prior.autoAborts
		for cluster, rev := range prior.shipped {
			pc = append(pc, rollout.PerCluster{Cluster: cluster, Revision: rev})
		}
		for cluster, rev := range prior.acked {
			run.acked[cluster] = rev
		}
	}
	// Persisted run snapshot (state CM): acked revisions feed Restore's max,
	// conds keep the status truthful until the next agent report arrives.
	// Stale-low values are harmless — the counters take the max and the next
	// report overwrites its conditions.
	if c.opts.Persist != nil {
		if snap, ok := c.opts.Persist.RunSnapshot(key); ok {
			for cluster, rev := range snap.Acked {
				pc = append(pc, rollout.PerCluster{Cluster: cluster, Revision: rev})
				if rev > run.acked[cluster] {
					run.acked[cluster] = rev
				}
			}
			for cluster, cs := range snap.Conds {
				if _, live := run.conds[cluster]; !live {
					run.conds[cluster] = cs
				}
			}
		}
	}
	tracker.Restore(pc)
	// restored: the per-cluster counter truth for targets the new generation
	// has not shipped yet — max of status.perCluster and the prior run (the
	// same inputs Restore just consumed for the tracker counters).
	for _, e := range pc {
		if e.Revision > run.restored[e.Cluster] {
			run.restored[e.Cluster] = e.Revision
		}
	}
	// An auto-aborted generation stays halted across restarts: the sole-writer
	// condition is the durable record (a manual abort re-rides its annotation).
	for _, gen := range run.autoAborts {
		if gen == f.GetGeneration() {
			_, _ = tracker.Abort(f.GetGeneration(), false)
			run.abortedGen = gen
		}
	}
	run.tracker = tracker
	// A brand-new run never met Reconcile's abort pass (no prior run), so
	// the annotation is processed here: a halt recorded for this generation
	// holds before the first ship, not just from the second reconcile on.
	c.handleAbortAnnotation(ctx, key, run, f)
	c.runs[key] = run
	return run, nil
}

func strategyOf(s *agentfleet.RolloutStrategy) (string, int32, time.Duration) {
	if s == nil {
		return rollout.StrategyAllAtOnce, 0, 0
	}
	typ := s.Type
	if typ == "" {
		typ = rollout.StrategyAllAtOnce
	}
	var pct int32
	var pause time.Duration
	if len(s.Steps) > 0 {
		pct = s.Steps[0].TargetPercent
		if d, err := time.ParseDuration(s.Steps[0].PauseDuration); err == nil {
			pause = d
		}
	}
	return typ, pct, pause
}

// resolveTargets runs placement for the fleet: label selector over the
// registry snapshot, overrides merged by key (§3.2).
func (c *Controller) resolveTargets(f *agentfleet.AgentFleet, psrc placement.Source) ([]placement.Target, error) {
	sel, err := metav1.LabelSelectorAsSelector(f.Spec.Placement.ClusterSelector)
	if err != nil {
		return nil, fmt.Errorf("clusterSelector: %w", err)
	}
	in := placement.Input{
		Source:    psrc,
		Selector:  sel,
		Overrides: placementOverrides(f),
	}
	return placement.Resolve(in, c.opts.Registry.Snapshot()), nil
}

func placementOverrides(f *agentfleet.AgentFleet) []placement.Override {
	overrides := make([]placement.Override, 0, len(f.Spec.Placement.Overrides))
	for _, o := range f.Spec.Placement.Overrides {
		overrides = append(overrides, placement.Override{ClusterName: o.ClusterName, Values: valueMap(o.Values)})
	}
	return overrides
}

// valueMap converts typed ValueSource entries to their raw CR shape so
// placement's deep merge round-trips secretKeyRef verbatim.
func valueMap(in map[string]agentfleet.ValueSource) map[string]any {
	out := make(map[string]any, len(in))
	for k, vs := range in {
		if vs.SecretKeyRef != nil {
			out[k] = map[string]any{"secretKeyRef": map[string]any{"name": vs.SecretKeyRef.Name, "key": vs.SecretKeyRef.Key}}
			continue
		}
		out[k] = map[string]any{"value": vs.Value}
	}
	return out
}

// unreachable is the hub's view: registry entries marked unreachable (45 s
// heartbeat deadline enforced hub-side, §5.4) — the gate's time-based
// fallback may advance over them (S-fleet-3.3).
func (c *Controller) unreachable() map[string]bool {
	out := map[string]bool{}
	for _, e := range c.opts.Registry.Snapshot() {
		if e.Status == placement.StatusUnreachable {
			out[e.Name] = true
		}
	}
	return out
}

// shipWave0 ships the first wave and marks the source fingerprint as shipped.
// Re-entered when the source fingerprint changed: a mid-rollout change re-ships
// the tracker's current wave (fresh revisions, new payloads); a completed
// rollout re-ships every target — the wave machinery is spent and StartWave on
// the exhausted cursor would panic, but the payload is still the desired state
// (§3.3).
func (c *Controller) shipWave0(ctx context.Context, key string, run *fleetRun) error {
	var wave []string
	if run.tracker.WaveIndex() < len(run.tracker.Waves()) {
		wave = run.tracker.StartWave(c.opts.Now())
	} else {
		wave = make([]string, 0, len(run.targets))
		for _, t := range run.targets {
			wave = append(wave, t.Cluster)
		}
	}
	if err := c.shipTargets(ctx, key, run, wave); err != nil {
		return err
	}
	run.lastShippedFingerprint = run.sourceFingerprint
	return nil
}

// shipNextWave ships the tracker's current wave (called after AdvanceWave);
// a cursor past the last wave is a no-op — the rollout is complete.
func (c *Controller) shipNextWave(ctx context.Context, key string, run *fleetRun) {
	waves := run.tracker.Waves()
	if i := run.tracker.WaveIndex(); i < len(waves) {
		if err := c.shipTargets(ctx, key, run, run.tracker.StartWave(c.opts.Now())); err != nil {
			slog.Error("wave ship failed", "fleet", key, "err", err)
		}
	}
}

// sign produces the ship-time signature_ref for one (cluster, revision,
// digestSet). Signing NEVER blocks a ship (§3): a nil signer or a signing
// error logs loudly and ships an empty signature_ref — pinned agents then
// refuse, which freezes the wave visibly (the correct fail-closed posture
// for a broken signing chain).
func (c *Controller) sign(key, cluster string, rev uint64, digestSet string) string {
	if c.opts.Signer == nil {
		if !c.warnedNoSigner {
			c.warnedNoSigner = true
			slog.Warn("signing disabled (no signer configured); ships carry an empty signature_ref (docs/signature-ref-contract.md §3)")
		}
		return ""
	}
	sigRef, err := c.opts.Signer.Sign("fleet/"+key, cluster, rev, digestSet)
	if err != nil {
		slog.Error("signing failed; shipping with an empty signature_ref", "fleet", key, "cluster", cluster, "revision", rev, "err", err)
		return ""
	}
	return sigRef
}

// shipTargets composes + publishes one revision per target,
// gated by pre-flight (fail closed).
func (c *Controller) shipTargets(ctx context.Context, key string, run *fleetRun, wave []string) error {
	pf := c.opts.Preflight
	if pf == nil {
		pf = DenyAll{}
	}
	for _, cluster := range wave {
		target, ok := run.target(cluster)
		if !ok {
			continue
		}
		rev := run.tracker.Assign(cluster)
		manifest, digestSet, err := placement.Compose(run.srcSet, run.psrc, target, rev)
		if err != nil {
			reason := placementFailedCompose
			var rbe *placement.RenderBudgetExceeded
			if errors.As(err, &rbe) {
				reason = placement.FailureRenderBudgetExceeded
			}
			c.metrics.PlacementFailed(reason)
			c.event(ctx, run, "PlacementFailed", fmt.Sprintf("cluster %s revision %d: %s: %v", cluster, rev, reason, err))
			return fmt.Errorf("compose %s for %q: %w", key, cluster, err)
		}
		decisionID, err := pf.Allow(ctx, cluster, rev, manifest, digestSet)
		if err != nil {
			// Unshipped, unrecorded, loud: the next reconcile retries and the
			// status write reports the block (availability, not correctness).
			// The event and the denial counter fire once per distinct reason,
			// not per retry.
			if prev, seen := run.preflightBlocks[cluster]; !seen || prev != err.Error() {
				c.metrics.PreflightDenied()
				c.event(ctx, run, "PreflightBlocked", fmt.Sprintf("cluster %s revision %d: %v", cluster, rev, err))
			}
			slog.Warn("preflight blocked shipping", "fleet", key, "cluster", cluster, "revision", rev, "err", err)
			run.preflightBlocks[cluster] = err.Error()
			continue
		}
		delete(run.preflightBlocks, cluster)
		sigRef := c.sign(key, cluster, rev, digestSet)
		run.tracker.Record(cluster, rollout.Shipped{Revision: rev, DigestSet: digestSet})
		e := entry{revision: rev, manifest: manifest, digestSet: digestSet, signature: sigRef}
		c.store.Publish(cluster, e)
		if c.opts.Persist != nil {
			c.opts.Persist.SaveStoreEntry(cluster, e)
		}
		run.shipped[cluster] = rev
		slog.Info("revision shipped", "fleet", key, "cluster", cluster, "revision", rev, "decision", decisionID)
	}
	return nil
}

// revert builds a new monotonic revision per affected cluster carrying the
// previous payload (rollback is a new revision, never in-place
// mutation). The re-compose re-stamps the previous manifest's canonical set.
// The abort event carries the generation in the note; it fires
// even when no cluster has a prior payload to revert to.
func (c *Controller) revert(ctx context.Context, key string, run *fleetRun, clusters []string, cause string) {
	c.event(ctx, run, "RolloutAborted", cause)
	for _, cluster := range clusters {
		prev, ok := c.store.revertSource(cluster, run.shipped[cluster])
		if !ok {
			slog.Warn("abort without a prior payload to revert to", "fleet", key, "cluster", cluster)
			continue
		}
		rev := run.tracker.Assign(cluster)
		set, err := render.ParseManifest(prev.manifest)
		if err != nil {
			slog.Error("revert re-stamp failed", "fleet", key, "cluster", cluster, "err", err)
			continue
		}
		for _, cr := range set {
			if err := cr.StampRevision(rev); err != nil {
				slog.Error("revert stamp failed", "fleet", key, "cluster", cluster, "err", err)
				continue
			}
		}
		manifest, err := render.Manifest(set)
		if err != nil {
			slog.Error("revert render failed", "fleet", key, "cluster", cluster, "err", err)
			continue
		}
		digestSet, err := render.DigestSet(set)
		if err != nil {
			slog.Error("revert digest-set failed", "fleet", key, "cluster", cluster, "err", err)
			continue
		}
		sigRef := c.sign(key, cluster, rev, digestSet)
		run.tracker.Record(cluster, rollout.Shipped{Revision: rev, DigestSet: digestSet})
		e := entry{revision: rev, manifest: manifest, digestSet: digestSet, signature: sigRef}
		c.store.Publish(cluster, e)
		if c.opts.Persist != nil {
			c.opts.Persist.SaveStoreEntry(cluster, e)
		}
		run.shipped[cluster] = rev
		slog.Warn("revision reverted", "fleet", key, "cluster", cluster, "revision", rev, "cause", cause)
	}
}
