package fleetctl

import (
	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/rollout"
)

// Condition types carried in StatusReport.conditions (§5.3 ConditionSnapshot):
// per-CR readiness from the workload cluster plus set-level
// agent attestations, which ride snapshots with no kind/name (the
// Violation shape).
const (
	CondVerified   = "Verified"
	CondReady      = "Ready"
	CondSyncFailed = "SyncFailed"
	CondViolation  = "Violation"
	// CondPolicyEnforced is the defense probe's set-level attestation (§5.8).
	CondPolicyEnforced = "PolicyEnforced"
)

// MapReport converts one relayed agent status into a tracker Observation
// (§5.9). Applied keys on applied_fleet_revision matching the
// shipped revision — the fleet-revision stamp came back on the applied CRs.
//
// FAIL-CLOSED: Ready is
// true ONLY when the report carries the shipped revision (generation match)
// AND at least one Ready snapshot AND every Ready snapshot is True. Absent/
// unknown condition types and missing CRs all map to NOT-Ready — but to
// BLOCK-ONLY signals: the tracker aborts solely on SyncFailed or an explicit
// Ready False after a Ready True on the same revision (SawReadyTrue/
// ReadyFalse carry that distinction), because operators reconcile async and
// an unobserved revision is not a regression. Verified is the agent's
// set-level digest check. Violations are surfaced by the caller (hub-side
// observability), never folded into Ready.
//
// GATE-SCOPED: this mapping is the auto-abort gate input — a false Ready
// blocks waves (availability), a false SyncFailed aborts a healthy rollout.
func MapReport(report *controlstreamv1.StatusReport, shippedRevision uint64) rollout.Observation {
	o := rollout.Observation{
		Revision: report.GetAppliedFleetRevision(),
		Applied:  report.GetAppliedFleetRevision() == shippedRevision && shippedRevision != 0,
	}
	sawReady := false
	allReady := true
	for _, c := range report.GetConditions() {
		switch c.GetType() {
		case CondReady:
			sawReady = true
			switch c.GetStatus() {
			case "True":
				o.SawReadyTrue = true
			case "False":
				o.ReadyFalse = true
			}
			if c.GetStatus() != "True" {
				allReady = false
			}
		case CondSyncFailed:
			if c.GetStatus() == "True" {
				o.SyncFailed = true
			}
		case CondVerified:
			if c.GetStatus() == "True" {
				o.Verified = true
			}
		}
	}
	o.Ready = o.Applied && sawReady && allReady
	return o
}
