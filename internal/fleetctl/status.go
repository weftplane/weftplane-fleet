package fleetctl

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/weftplane/weftplane-fleet/internal/agentfleet"
)

// Condition types Fleet writes on AgentFleet.status (§4.1 — the list is an
// open metav1.Condition set; RolloutAborted is the durable auto-abort
// record a restart re-derives halted state from).
const (
	CondPlaced         = "Placed"
	CondRolloutAborted = "RolloutAborted"
	// ReasonPreflightBlocked: the CRD reason pattern (^CamelCase$) would 422
	// a status write carrying a raw error string — the block detail goes in
	// Message instead.
	ReasonPreflightBlocked = "PreflightBlocked"
)

// StatusWriter is the sole-writer path for AgentFleet .status:
// read-modify-write on the status subresource, conflict-retried. The fleet
// controller is the only writer, so conflicts are self-inflicted (two
// replicas, one leader).
type StatusWriter struct {
	Fleets agentfleet.AgentFleetInterface
}

func (c *Controller) writeStatus(ctx context.Context, key string, run *fleetRun) error {
	w := StatusWriter{Fleets: c.fleetClient(run.ns)}
	err := w.Write(ctx, run.ns, run.name, run)
	// Persist the run's acked/conditions snapshot — but only for a LIVE run:
	// the synthetic errNoTargets status write would otherwise wipe the
	// persisted snapshot (it carries no state by construction).
	if err == nil && c.opts.Persist != nil {
		if live, ok := c.runs[key]; ok && live == run {
			c.opts.Persist.SaveRun(key, run.acked, run.conds)
		}
	}
	return err
}

func (w *StatusWriter) Write(ctx context.Context, ns, name string, run *fleetRun) error {
	var lastErr error
	for i := 0; i < 3; i++ {
		f, err := w.Fleets.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		want := run.statusFor(f.GetGeneration())
		if statusEqual(f.Status, want) {
			return nil
		}
		f.Status = want
		if _, err := w.Fleets.UpdateStatus(ctx, f, metav1.UpdateOptions{}); err != nil {
			lastErr = err
			if apierrors.IsConflict(err) {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			return err
		}
		return nil
	}
	return fmt.Errorf("status write for %s/%s: %w", ns, name, lastErr)
}

// statusEqual compares semantic status content, ignoring LastTransitionTime
// (projected fresh on every write). Without this, every write would differ
// from the stored object and the controller would reconcile-loop on its own
// watch events.
func statusEqual(a, b agentfleet.AgentFleetStatus) bool {
	if a.ObservedGeneration != b.ObservedGeneration || len(a.PerCluster) != len(b.PerCluster) || !condsEqual(a.Conditions, b.Conditions) {
		return false
	}
	for i := range a.PerCluster {
		if a.PerCluster[i].Cluster != b.PerCluster[i].Cluster || a.PerCluster[i].Revision != b.PerCluster[i].Revision || !condsEqual(a.PerCluster[i].Conditions, b.PerCluster[i].Conditions) {
			return false
		}
	}
	return true
}

func condsEqual(a, b []metav1.Condition) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Status != b[i].Status || a[i].Reason != b[i].Reason || a[i].Message != b[i].Message {
			return false
		}
	}
	return true
}

// statusFor projects the run onto the sole-writer status: observedGeneration,
// perCluster (shipped revision, else the restored counter — a not-yet-shipped
// target under a new generation still runs its last revision), and the
// fleet-level conditions.
func (r *fleetRun) statusFor(gen int64) agentfleet.AgentFleetStatus {
	st := agentfleet.AgentFleetStatus{StatusCommon: agentfleet.StatusCommon{ObservedGeneration: gen}}
	for _, t := range r.targets {
		rev := r.shipped[t.Cluster]
		if rev == 0 {
			rev = r.restored[t.Cluster]
		}
		st.PerCluster = append(st.PerCluster, agentfleet.PerClusterStatus{
			Cluster:    t.Cluster,
			Revision:   int64(rev),
			Conditions: r.conds[t.Cluster],
		})
	}
	st.Conditions = r.fleetConditions(gen)
	return st
}

func (r *fleetRun) fleetConditions(gen int64) []metav1.Condition {
	now := metav1.Now()
	var cs []metav1.Condition

	placed, reason, msg := r.placedState()
	cs = append(cs, metav1.Condition{Type: CondPlaced, Status: placed, Reason: reason, Message: msg, LastTransitionTime: now})

	if r.isAborted(gen) {
		cs = append(cs, metav1.Condition{Type: CondRolloutAborted, Status: metav1.ConditionTrue, Reason: "RolloutAborted", Message: "generation halted", LastTransitionTime: now})
	} else {
		cs = append(cs, metav1.Condition{Type: CondRolloutAborted, Status: metav1.ConditionFalse, Reason: "RolloutActive", Message: "", LastTransitionTime: now})
	}
	return cs
}

// placedState: Placed=True when every target's shipped revision is acked by
// the cluster (the fleet-revision stamp came back). Preflight blocks and
// pending acks surface as False with a CRD-pattern Reason; the block detail
// rides Message (a raw error string in Reason would 422 the write).
func (r *fleetRun) placedState() (metav1.ConditionStatus, string, string) {
	if len(r.targets) == 0 {
		return metav1.ConditionFalse, "NoTargets", ""
	}
	for _, t := range r.targets {
		// The block reason wins over Pending/PendingAck: it explains why
		// nothing (or nothing new) is shipping. Blocks are deleted on a
		// successful ship, so a lingering entry is current.
		if msg, blocked := r.preflightBlocks[t.Cluster]; blocked {
			return metav1.ConditionFalse, ReasonPreflightBlocked, msg
		}
		rev := r.shipped[t.Cluster]
		if rev == 0 {
			return metav1.ConditionFalse, "Pending", ""
		}
		if r.acked[t.Cluster] != rev {
			return metav1.ConditionFalse, "PendingAck", ""
		}
	}
	return metav1.ConditionTrue, "AllTargetsAcked", ""
}

// isAborted keys on abortedGen only — the generation currently halted.
// handledAbort is the annotation-dedup cursor, not state (resetting it would
// let a stale annotation re-fire after a fresh rollout).
func (r *fleetRun) isAborted(gen int64) bool {
	return r.abortedGen == gen && gen != 0
}
