// Package rollout turns a new AgentFleet generation into one monotonic
// per-cluster revision per target cluster and walks the
// strategy: waves, gating on per-cluster Ready, auto/manual abort with revert
// revisions (§3.3). All state is derivable from AgentFleet.status.perCluster
// plus the generation (no external rollout database); a
// controller restart re-derives the wave cursor and never re-ships a
// completed wave.
package rollout

import (
	"fmt"
	"sort"
	"time"
)

// Strategies (design-operator §4.7): canary is a rolling whose first step is
// a single cluster — the lowest stable index in the target set.
const (
	StrategyAllAtOnce = "all-at-once"
	StrategyRolling   = "rolling"
	StrategyCanary    = "canary"
)

// Spec is the AgentFleet placement.strategy projection.
type Spec struct {
	Generation    int64
	Strategy      string
	TargetPercent int           // rolling step size
	PauseDuration time.Duration // wave fallback timer
}

// Shipped records one revision assigned to a cluster with its digest-set —
// the revert source when the rollout aborts (a new revision,
// never in-place mutation).
type Shipped struct {
	Revision  uint64
	DigestSet string
}

// PerCluster mirrors AgentFleet.status.perCluster[] (§4.1) for restart
// re-derivation.
type PerCluster struct {
	Cluster  string
	Revision uint64
	Joined   bool
}

// Tracker holds the rollout state. Not concurrency-safe: the controller is
// leader-elected (§9.2) and all writes run on the leader.
type Tracker struct {
	spec       Spec
	waves      [][]string
	counters   map[string]uint64
	shipped    map[string][]Shipped
	streak     map[string]int
	readySeen  map[string]bool
	halted     bool
	waveCursor int
	waveStart  time.Time
}

// NewTracker builds a tracker for one generation. targets must be sorted
// (determinism, §3.2 rule 3).
func NewTracker(spec Spec, targets []string) (*Tracker, error) {
	if len(targets) == 0 {
		return nil, fmt.Errorf("rollout: empty target set")
	}
	return &Tracker{
		spec:      spec,
		waves:     PlanWaves(spec.Strategy, targets, spec.TargetPercent),
		counters:  map[string]uint64{},
		shipped:   map[string][]Shipped{},
		streak:    map[string]int{},
		readySeen: map[string]bool{},
	}, nil
}

// PlanWaves partitions targets into waves (§3.3): all-at-once is one wave;
// rolling steps of targetPercent; canary ships the lowest-index target alone
// first, then rolling steps over the rest.
func PlanWaves(strategy string, targets []string, targetPercent int) [][]string {
	sorted := append([]string(nil), targets...)
	sort.Strings(sorted)
	switch strategy {
	case StrategyAllAtOnce:
		return [][]string{sorted}
	case StrategyCanary:
		if len(sorted) == 1 {
			return [][]string{sorted}
		}
		return append([][]string{{sorted[0]}}, rollingWaves(sorted[1:], targetPercent)...)
	case StrategyRolling:
		return rollingWaves(sorted, targetPercent)
	default:
		return [][]string{sorted}
	}
}

func rollingWaves(targets []string, pct int) [][]string {
	if pct <= 0 {
		pct = 100
	}
	step := (len(targets)*pct + 99) / 100
	if step < 1 {
		step = 1
	}
	var waves [][]string
	for i := 0; i < len(targets); i += step {
		end := min(i+step, len(targets))
		waves = append(waves, targets[i:end])
	}
	return waves
}

// Assign returns the next monotonic revision for cluster (one
// counter per cluster, starting at 1). On a hub PK-conflict rejection the
// caller re-calls Assign — the PK (cluster_id, revision) is the serialization
// point (design-core §4.3).
func (t *Tracker) Assign(cluster string) uint64 {
	t.counters[cluster]++
	return t.counters[cluster]
}

// maxShippedHistory caps the per-cluster shipped history: readers only touch
// the newest entries (Current/Previous) and compare revisions in the abort
// scan — trimming the oldest is safe (mirrors fleetctl's Store cap).
const maxShippedHistory = 16

// Record notes a revision shipped to cluster. Also resets the sustained-Ready
// streak and the prior-positive marker: a new revision invalidates prior-wave
// readiness (RF-5 hysteresis must never leak across revisions).
func (t *Tracker) Record(cluster string, s Shipped) {
	h := append(t.shipped[cluster], s)
	if len(h) > maxShippedHistory {
		h = h[len(h)-maxShippedHistory:]
	}
	t.shipped[cluster] = h
	t.streak[cluster] = 0
	t.readySeen[cluster] = false
}

// Current returns the newest shipped revision for cluster.
func (t *Tracker) Current(cluster string) (Shipped, bool) {
	h := t.shipped[cluster]
	if len(h) == 0 {
		return Shipped{}, false
	}
	return h[len(h)-1], true
}

// Previous returns the shipped revision before the newest — the revert target.
func (t *Tracker) Previous(cluster string) (Shipped, bool) {
	h := t.shipped[cluster]
	if len(h) < 2 {
		return Shipped{}, false
	}
	return h[len(h)-2], true
}

// Restore re-derives state from AgentFleet.status.perCluster after a
// controller restart (§3.3 idempotence): counters resume at the max observed
// revision, never re-shipping a completed wave.
func (t *Tracker) Restore(perCluster []PerCluster) {
	for _, pc := range perCluster {
		if pc.Revision > t.counters[pc.Cluster] {
			t.counters[pc.Cluster] = pc.Revision
		}
	}
}

// Observation is one per-cluster report from status fan-in (§5.9
// StatusIngest): the identity check and cluster match happened upstream.
// Ready is true only when the Ready condition is explicitly "True" — absence
// is not readiness. SawReadyTrue/ReadyFalse separate positive evidence from
// explicit negatives: the abort rule keys on an explicit False AFTER a True
// was seen on the same revision (operators
// reconcile async, so an unobserved revision must gate, never abort).
type Observation struct {
	Cluster      string
	Revision     uint64
	Applied      bool
	Verified     bool
	Ready        bool
	SyncFailed   bool
	SawReadyTrue bool
	ReadyFalse   bool
}

// Decision is what Observe concluded.
type Decision int

const (
	DecisionNone Decision = iota
	DecisionAdvanceWave
	DecisionAutoAbort
)

// AutoAbort names the regressed revision and the clusters that received it —
// each gets a revert revision (new, from the same per-cluster sequence, §3.3).
type AutoAbort struct {
	Revision uint64
	Clusters []string
}

// Observe applies one report. Auto-abort (§3.3) is
// triggered ONLY by SyncFailed or an explicit Ready False arriving after a
// Ready True was reported on the same revision — a genuine regression.
// Absent/Unknown/CRMissing/NoReadyCondition observations GATE the wave
// (block advancement) but never abort it: operators reconcile async after an
// apply, so not-yet-observed is the healthy mid-rollout shape. Ready counts
// toward wave advancement only when sustained — two consecutive reports
// (sustained-Ready hysteresis, RF-5); any non-Ready report on the current
// revision breaks the run.
func (t *Tracker) Observe(o Observation) (Decision, *AutoAbort) {
	if t.halted {
		return DecisionNone, nil
	}
	if _, ok := t.currentWaveCluster(o.Cluster); !ok {
		return DecisionNone, nil
	}
	cur, ok := t.Current(o.Cluster)
	if !ok || o.Revision != cur.Revision {
		return DecisionNone, nil // stale report for an older revision
	}
	if o.SyncFailed {
		return t.abort(o)
	}
	if o.ReadyFalse && t.readySeen[o.Cluster] {
		return t.abort(o)
	}
	if o.SawReadyTrue {
		t.readySeen[o.Cluster] = true
	}
	if !o.Ready || !(o.Applied && o.Verified) {
		t.streak[o.Cluster] = 0
		return DecisionNone, nil
	}
	t.streak[o.Cluster]++
	if t.streak[o.Cluster] >= 2 {
		return DecisionAdvanceWave, nil
	}
	return DecisionNone, nil
}

// abort halts the rollout and names every cluster that received the regressed
// revision for revert (§3.3 default-on).
func (t *Tracker) abort(o Observation) (Decision, *AutoAbort) {
	t.halted = true
	var affected []string
	for _, c := range t.waves[:t.waveCursor+1] {
		for _, cl := range c {
			if s, ok := t.Current(cl); ok && s.Revision == o.Revision {
				affected = append(affected, cl)
			}
		}
	}
	sort.Strings(affected)
	return DecisionAutoAbort, &AutoAbort{Revision: o.Revision, Clusters: affected}
}

func (t *Tracker) currentWaveCluster(cluster string) (int, bool) {
	if t.waveCursor >= len(t.waves) {
		return 0, false
	}
	for _, c := range t.waves[t.waveCursor] {
		if c == cluster {
			return t.waveCursor, true
		}
	}
	return 0, false
}

// StartWave marks waves[waveCursor] as shipping and returns its clusters.
// Call once at rollout start (after pre-flight allows and digests are signed)
// and again after each AdvanceWave.
func (t *Tracker) StartWave(now time.Time) []string {
	t.waveStart = now
	return t.waves[t.waveCursor]
}

// WaveReady evaluates the gate for shipping the wave after the current one
// (§3.3). Returns (advance, unverified).
//
// Advance requires every cluster of the current wave to have reported the
// revision applied + verified + sustained Ready. Time-based fallback: when
// PauseDuration has elapsed, every current-wave cluster must either have
// reported applied+Ready or be hub-marked unreachable (45 s heartbeat
// deadline); merely-absent status blocks the fallback (S-fleet-3.3). Clusters
// advanced only via the fallback are returned as unverified — the caller
// emits WaveAdvancedUnverified{clusters} and counts them toward auto-abort
// hysteresis.
func (t *Tracker) WaveReady(now time.Time, unreachable map[string]bool) (bool, []string) {
	if t.halted || t.waveCursor >= len(t.waves) || t.waveStart.IsZero() {
		return false, nil
	}
	satisfied := true
	var unverified []string
	for _, c := range t.waves[t.waveCursor] {
		reported := t.streak[c] >= 2
		if !reported && !unreachable[c] {
			satisfied = false // absent: blocks even the time-based fallback
			break
		}
		if !reported {
			unverified = append(unverified, c)
		}
	}
	if satisfied {
		return true, unverified
	}
	if t.spec.PauseDuration == 0 || now.Sub(t.waveStart) < t.spec.PauseDuration {
		return false, nil
	}
	for _, c := range t.waves[t.waveCursor] {
		if t.streak[c] == 0 && !unreachable[c] {
			return false, nil
		}
	}
	var uv []string
	for _, c := range t.waves[t.waveCursor] {
		if t.streak[c] == 0 {
			uv = append(uv, c)
		}
	}
	return true, uv
}

// AdvanceWave moves the cursor to the next wave. The caller emits
// WaveAdvancedUnverified for any unverified clusters first.
func (t *Tracker) AdvanceWave() {
	t.waveCursor++
	t.waveStart = time.Time{}
}

// WaveIndex returns the current wave cursor.
func (t *Tracker) WaveIndex() int { return t.waveCursor }

// WaveProgress reports the current wave (1-based) and its targeted and
// sustained-Ready cluster counts for the fleet metrics surface. A completed
// rollout reports its final wave; a halted rollout reports zero Ready.
func (t *Tracker) WaveProgress() (wave, ready, targeted int) {
	if len(t.waves) == 0 {
		return 0, 0, 0
	}
	idx := min(t.waveCursor, len(t.waves)-1)
	for _, c := range t.waves[idx] {
		targeted++
		if !t.halted && t.streak[c] >= 2 {
			ready++
		}
	}
	return idx + 1, ready, targeted
}

// Waves exposes the computed partition.
func (t *Tracker) Waves() [][]string { return t.waves }

// Halted reports whether the rollout has halted.
func (t *Tracker) Halted() bool { return t.halted }

// Abort handles a manual abort (§3.3): wftctl fleet abort → Core patches
// annotation agents.weftplane.io/fleet-abort: "<generation>". Denied unless
// the annotation generation matches. With rollback, clusters that received
// the current revision get a revert revision. Revert revisions
// INTENTIONALLY skip Preflight.Allow: they republish a previously-admitted
// payload on the emergency-brake path — a gate outage must not block
// rolling back an actively-regressing rollout. Fail-closed pre-flight
// applies to NEW payloads (advance), not to un-winding an admitted one.
// Returns affected clusters.
func (t *Tracker) Abort(generation int64, rollback bool) ([]string, error) {
	if generation != t.spec.Generation {
		return nil, fmt.Errorf("abort generation %d does not match rollout generation %d", generation, t.spec.Generation)
	}
	t.halted = true
	if !rollback {
		return nil, nil
	}
	var affected []string
	for _, wave := range t.waves[:min(t.waveCursor+1, len(t.waves))] {
		for _, c := range wave {
			if _, ok := t.Current(c); ok {
				affected = append(affected, c)
			}
		}
	}
	sort.Strings(affected)
	return affected, nil
}
