package rollout

import (
	"fmt"
	"testing"
	"time"
)

func targets(n int) []string {
	s := make([]string, n)
	for i := range s {
		s[i] = fmt.Sprintf("cluster-%02d", i)
	}
	return s
}

func mkSpec(strategy string, pct int) Spec {
	return Spec{Generation: 4, Strategy: strategy, TargetPercent: pct, PauseDuration: time.Second}
}

func tracker(t *testing.T, spec Spec, n int) *Tracker {
	t.Helper()
	tr, err := NewTracker(spec, targets(n))
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

// One monotonic counter per cluster, starting at 1.
func TestAssignMonotonic(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 2)
	for i := uint64(1); i <= 3; i++ {
		if got := tr.Assign("c1"); got != i {
			t.Fatalf("assign %d, want %d", got, i)
		}
	}
	if got := tr.Assign("c2"); got != 1 {
		t.Fatalf("per-cluster counters independent: got %d", got)
	}
}

// Wave shapes (§3.3): all-at-once is one wave; rolling steps targetPercent;
// canary ships the lowest-index target alone first.
func TestPlanWaves(t *testing.T) {
	all := PlanWaves(StrategyAllAtOnce, []string{"b", "a"}, 0)
	if len(all) != 1 || len(all[0]) != 2 || all[0][0] != "a" {
		t.Fatalf("all-at-once: %v", all)
	}
	// 4 targets at 50% ⇒ 2 waves of 2, sorted.
	rolling := PlanWaves(StrategyRolling, []string{"d", "c", "b", "a"}, 50)
	if len(rolling) != 2 || len(rolling[0]) != 2 || rolling[0][0] != "a" || rolling[1][0] != "c" {
		t.Fatalf("rolling: %v", rolling)
	}
	// Canary: first wave is the single lowest-index cluster.
	canary := PlanWaves(StrategyCanary, []string{"c", "a", "b"}, 100)
	if len(canary) != 2 || len(canary[0]) != 1 || canary[0][0] != "a" || len(canary[1]) != 2 {
		t.Fatalf("canary: %v", canary)
	}
}

// Sustained-Ready hysteresis (RF-5): one Ready report does not advance the
// gate; two consecutive do.
func TestSustainedReady(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	now := time.Now()
	tr.StartWave(now)
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{Revision: rev, DigestSet: "d1"})
	obs := func() Observation {
		return Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: true}
	}
	if d, _ := tr.Observe(obs()); d != DecisionNone {
		t.Fatal("first Ready report must not advance")
	}
	if d, _ := tr.Observe(obs()); d != DecisionAdvanceWave {
		t.Fatal("second consecutive Ready report must advance")
	}
}

// §3.3 auto-abort: an explicit Ready
// False arriving AFTER a Ready True on the same revision halts the rollout
// and names every cluster that received the regressed revision for revert.
func TestRegressionAbort(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 2)
	tr.StartWave(time.Now())
	c1, c2 := tr.Waves()[0][0], tr.Waves()[0][1]
	r1 := tr.Assign(c1)
	r2 := tr.Assign(c2)
	tr.Record(c1, Shipped{r1, "d1"})
	tr.Record(c2, Shipped{r2, "d1"})
	// First report: c1's operator has reconciled — Ready True.
	if d, _ := tr.Observe(Observation{Cluster: c1, Revision: r1, Applied: true, Verified: true, Ready: true, SawReadyTrue: true}); d != DecisionNone {
		t.Fatal("first Ready report must not advance")
	}
	// Then the operator reports an explicit False on the same revision.
	d, aa := tr.Observe(Observation{Cluster: c1, Revision: r1, Applied: true, Verified: true, Ready: false, ReadyFalse: true})
	if d != DecisionAutoAbort {
		t.Fatal("Ready True→False on the same revision must auto-abort")
	}
	if len(aa.Clusters) != 2 {
		t.Fatalf("affected clusters = %v — every receiver of the regressed revision reverts", aa.Clusters)
	}
	if !tr.Halted() {
		t.Fatal("rollout must be halted")
	}
	// Post-halt observations are inert.
	if d, _ := tr.Observe(Observation{Cluster: c2, Revision: r2, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionNone {
		t.Fatal("no decisions after halt")
	}
}

// SyncFailed still aborts outright.
func TestSyncFailedAborts(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	d, aa := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, SyncFailed: true})
	if d != DecisionAutoAbort || aa == nil {
		t.Fatal("SyncFailed must auto-abort")
	}
}

// Regression pin: the healthy mid-rollout shape — the agent reports
// the applied revision with NO Ready snapshots yet (operators reconcile
// async) — must GATE the wave, never abort it. Same for explicit Unknowns
// (CRMissing / ConditionReadFailed / NoReadyCondition map to not-Ready).
func TestAbsentDoesNotAbort(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	// Post-apply frame: {rev, [Verified]} — no Ready snapshots at all.
	if d, aa := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true}); d != DecisionNone || aa != nil {
		t.Fatalf("no-conditions report must gate only, got %v/%v", d, aa)
	}
	if tr.Halted() {
		t.Fatal("no-conditions report must not halt")
	}
	// Unknown-shaped report (all snapshots Unknown): still no abort.
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, SawReadyTrue: false, ReadyFalse: false}); d != DecisionNone {
		t.Fatal("Unknown-shaped report must not abort")
	}
	// ...and it keeps gating: no streak accrues, no advance.
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true}); d != DecisionNone {
		t.Fatal("repeated absent reports stay gated")
	}
	// A prior True then an explicit False is still the abort path.
	tr2 := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr2.StartWave(time.Now())
	rev2 := tr2.Assign(c)
	tr2.Record(c, Shipped{rev2, "d2"})
	if d, _ := tr2.Observe(Observation{Cluster: c, Revision: rev2, Applied: true, Verified: true, Ready: true, SawReadyTrue: true}); d != DecisionNone {
		t.Fatal("first Ready report must not advance")
	}
	if d, _ := tr2.Observe(Observation{Cluster: c, Revision: rev2, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionAutoAbort {
		t.Fatal("True then explicit False on the same revision must abort")
	}
	// ...but a False with NO prior True on the revision gates only: the
	// operator's first verdict being negative is not a regression signal.
	tr3 := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr3.StartWave(time.Now())
	rev3 := tr3.Assign(c)
	tr3.Record(c, Shipped{rev3, "d3"})
	if d, _ := tr3.Observe(Observation{Cluster: c, Revision: rev3, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionNone {
		t.Fatal("explicit-False-first must not abort under the narrowed rule")
	}
}

// RF-5 is literally "two consecutive Ready reports": a non-Ready report on
// the current revision breaks the run.
func TestStreakResetByNonReady(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	ready := func() Observation {
		return Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: true, SawReadyTrue: true}
	}
	if d, _ := tr.Observe(ready()); d != DecisionNone {
		t.Fatal("first Ready report must not advance")
	}
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true}); d != DecisionNone {
		t.Fatal("absent report gates")
	}
	if d, _ := tr.Observe(ready()); d != DecisionNone {
		t.Fatal("run was broken — first Ready after the gap must not advance")
	}
	if d, _ := tr.Observe(ready()); d != DecisionAdvanceWave {
		t.Fatal("second consecutive Ready report must advance")
	}
}

// Stale reports (older revision) are ignored — never re-abort on history.
func TestStaleObservationIgnored(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	old := tr.Assign(c)
	tr.Record(c, Shipped{old, "d0"})
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: old, Applied: true, Verified: true, Ready: false}); d != DecisionNone {
		t.Fatal("stale revision report must be ignored")
	}
}

// Wave fallback: unreported clusters block the pause-based
// advance; hub-marked unreachable counts; absent never does.
func TestWaveFallbackUnreachable(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyRolling, 50), 4)
	now := time.Now()
	w1 := tr.StartWave(now)
	if len(w1) != 2 {
		t.Fatalf("first wave = %v", w1)
	}
	a, b := w1[0], w1[1]
	for _, c := range []string{a, b} {
		rev := tr.Assign(c)
		tr.Record(c, Shipped{Revision: rev, DigestSet: "d"})
	}
	// a sustained-Ready; b merely absent.
	revA, _ := tr.Current(a)
	tr.Observe(Observation{Cluster: a, Revision: revA.Revision, Applied: true, Verified: true, Ready: true})
	tr.Observe(Observation{Cluster: a, Revision: revA.Revision, Applied: true, Verified: true, Ready: true})
	// Before pause elapses: no advance (b is merely absent — blocks).
	if adv, _ := tr.WaveReady(now.Add(500*time.Millisecond), nil); adv {
		t.Fatal("merely-absent cluster must block advance")
	}
	// After pause elapses: still blocked — merely absent is not unreachable.
	if adv, _ := tr.WaveReady(now.Add(2*time.Second), nil); adv {
		t.Fatal("fallback must not advance with a merely-absent cluster")
	}
	// Hub marks b unreachable (45 s heartbeat deadline): fallback advances,
	// b comes back as unverified → WaveAdvancedUnverified{clusters}.
	adv, uv := tr.WaveReady(now.Add(2*time.Second), map[string]bool{b: true})
	if !adv || len(uv) != 1 || uv[0] != b {
		t.Fatalf("fallback advance wrong: adv=%v uv=%v", adv, uv)
	}
}

// Manual abort: annotation generation must match (§3.3); mismatch denied.
func TestManualAbort(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{Revision: rev, DigestSet: "d"})
	if _, err := tr.Abort(5, false); err == nil {
		t.Fatal("abort with wrong generation must be denied")
	}
	affected, err := tr.Abort(4, false)
	if err != nil {
		t.Fatal(err)
	}
	if !tr.Halted() || len(affected) != 0 {
		t.Fatalf("abort without rollback: affected=%v", affected)
	}
}

// Restart re-derivation (§3.3 idempotence): counters resume at max observed.
func TestRestore(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.Restore([]PerCluster{{Cluster: "c1", Revision: 41}})
	if got := tr.Assign("c1"); got != 42 {
		t.Fatalf("post-restore assign = %d, want 42", got)
	}
}

// Joining cluster (§3.2 rule 5): its first revision comes from the same
// per-cluster sequence — Restore + Assign is the composition the controller
// uses when a joiner appears mid-rollout.
func TestJoinerGetsCurrentRevision(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	tr.Record(c, Shipped{Revision: tr.Assign(c), DigestSet: "d"})
	tr.Restore([]PerCluster{{Cluster: "joiner", Revision: 0}})
	if got := tr.Assign("joiner"); got != 1 {
		t.Fatalf("joiner first revision = %d, want 1 (same sequence)", got)
	}
}

func TestRecordCapsShippedHistory(t *testing.T) {
	tr, err := NewTracker(Spec{Generation: 1, Strategy: StrategyAllAtOnce}, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxShippedHistory+10; i++ {
		tr.Record("a", Shipped{Revision: uint64(i + 1)})
	}
	if got := len(tr.shipped["a"]); got != maxShippedHistory {
		t.Fatalf("shipped history = %d, want %d", got, maxShippedHistory)
	}
	if cur, _ := tr.Current("a"); cur.Revision != maxShippedHistory+10 {
		t.Fatalf("newest revision = %d, want %d", cur.Revision, maxShippedHistory+10)
	}
}

// Pin: a single report carrying both Ready True and Ready False (a
// mixed CR set) sets readySeen but does not abort — the regression check
// runs before the same report's True is recorded, so a mixed report is
// never its own True→False transition. The NEXT explicit False aborts.
func TestMixedReportSetsSeenDoesNotAbort(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: false, ReadyFalse: true, SawReadyTrue: true}); d != DecisionNone {
		t.Fatal("an isolated mixed report must not abort")
	}
	// The mixed report did set readySeen: the next explicit False is a
	// True→False regression on the same revision.
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionAutoAbort {
		t.Fatal("explicit False after a mixed report must abort (seen was set)")
	}
}

// Pin: a stale-revision report returns before any readySeen mutation —
// it cannot clear the pin (laundering a future regression) or fake one.
func TestStaleReportDoesNotTouchReadySeen(t *testing.T) {
	tr := tracker(t, mkSpec(StrategyAllAtOnce, 0), 1)
	tr.StartWave(time.Now())
	c := tr.Waves()[0][0]
	rev := tr.Assign(c)
	tr.Record(c, Shipped{rev, "d1"})
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: true, SawReadyTrue: true}); d != DecisionNone {
		t.Fatal("first Ready report must not advance")
	}
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev - 1, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionNone {
		t.Fatal("stale-revision report must be dropped")
	}
	// readySeen survived the stale report: the current-revision False aborts.
	if d, _ := tr.Observe(Observation{Cluster: c, Revision: rev, Applied: true, Verified: true, Ready: false, ReadyFalse: true}); d != DecisionAutoAbort {
		t.Fatal("current-rev False after a stale report must still abort")
	}
}
