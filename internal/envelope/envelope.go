// Package envelope builds and checks the CloudEvents 1.0 frame envelope of
// contract C7 (design-fleet §5.3, §5.4): wefteventversion major-only, source
// /clusters/{cluster} or /fleet, UUIDv7 ids, and the S1.3 frame-identity
// check enforced on every received frame.
package envelope

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Wefteventversion is the envelope major (§5.3: additive within a major,
// breaking ⇒ major bump). v0.x ships only version 1.
const Wefteventversion = 1

// Message catalog (§5.4). io.weftplane.cluster.revoked is Core-owned and
// relayed; io.weftplane.agent.connected|disconnected are Core's, derived.
const (
	TypeDesiredState        = "io.weftplane.fleet.desired_state"
	TypeAck                 = "io.weftplane.fleet.ack"
	TypeAgentStatus         = "io.weftplane.agent.status"
	TypeAgentLogRequest     = "io.weftplane.agent.log_request"
	TypeAgentLogChunk       = "io.weftplane.agent.log_chunk"
	TypeAgentHeartbeat      = "io.weftplane.agent.heartbeat"
	TypeAgentCertRenewal    = "io.weftplane.agent.cert_renewal"
	TypeAgentPolicySnapshot = "io.weftplane.agent.policy_snapshot"
	TypeAgentAuditForward   = "io.weftplane.agent.audit_forward"
	TypeClusterRevoked      = "io.weftplane.cluster.revoked"
	TypeFleetGoaway         = "io.weftplane.fleet.goaway"
	TypeFleetRolloutAborted = "io.weftplane.fleet.rollout_aborted"
)

// Ack outcome taxonomy (§5.3): only "applied" advances last_acked_revision.
const (
	OutcomeApplied         = "applied"
	OutcomeStaleRevision   = "rejected:stale_revision"
	OutcomeSignature       = "rejected:signature"
	OutcomeSchema          = "rejected:schema"
	OutcomeTargetCluster   = "rejected:target_cluster"
	OutcomeChunkIncomplete = "rejected:chunk_incomplete"
)

// Goaway reasons (§5.3).
const (
	GoawayRebalance       = "rebalance"
	GoawayDrain           = "drain"
	GoawayRevoked         = "revoked"
	GoawayUpgradeRequired = "upgrade-required"
	GoawayCertExpired     = "cert-expired"
)

// Agent state machine states (§3.4).
const (
	StateBootstrapping = "bootstrapping"
	StateConnected     = "connected"
	StateSyncing       = "syncing"
	StateDisconnected  = "disconnected"
	StateDormant       = "dormant"
	StateCertExpired   = "cert-expired"
)

// Build returns the CloudEvents structured-JSON envelope as a plain map,
// ready for a google.protobuf.Struct. source is "/fleet" for hub frames or
// "/clusters/{cluster}" for agent frames (§5.3).
func Build(typ, source, subject string) map[string]any {
	return map[string]any{
		"specversion":      "1.0",
		"type":             typ,
		"source":           source,
		"subject":          subject,
		"id":               uuid.Must(uuid.NewV7()).String(),
		"time":             time.Now().UTC().Format(time.RFC3339Nano),
		"wefteventversion": Wefteventversion,
		"dataschema":       fmt.Sprintf("https://weftplane.io/schemas/events/%s/%d.json", typ, Wefteventversion),
	}
}

// SourceFleet is the canonical hub-frame source: hub →
// agent frames source /fleet; agent frames source /clusters/{cluster}.
const SourceFleet = "/fleet"

// SourceForCluster returns the agent-frame source for cluster (§5.3).
func SourceForCluster(cluster string) string {
	return "/clusters/" + cluster
}

// ClusterFromSource extracts the cluster name from a /clusters/{cluster}
// source. Empty for non-cluster sources ("/fleet").
func ClusterFromSource(source string) string {
	const prefix = "/clusters/"
	if len(source) <= len(prefix) || source[:len(prefix)] != prefix {
		return ""
	}
	return source[len(prefix):]
}

// CheckCluster enforces S1.3 on a received frame: the envelope source cluster
// and the payload's cluster field must both equal the authenticated cluster.
// A mismatch is dropped, reported, and hub-side denied+audited (§5.4).
func CheckCluster(env map[string]any, payloadCluster, authenticated string) error {
	src, _ := env["source"].(string)
	if c := ClusterFromSource(src); c != authenticated {
		return fmt.Errorf("envelope source cluster %q does not match authenticated cluster %q", c, authenticated)
	}
	if payloadCluster != authenticated {
		return fmt.Errorf("payload cluster %q does not match authenticated cluster %q", payloadCluster, authenticated)
	}
	return nil
}

// CheckVersion validates the frame's wefteventversion: integer, major-only,
// and ≤ the local maximum understood major.
func CheckVersion(env map[string]any, maxMajor uint32) error {
	v, ok := env["wefteventversion"]
	if !ok {
		return errors.New("frame missing wefteventversion")
	}
	major, ok := v.(float64)
	if !ok {
		return fmt.Errorf("wefteventversion %v is not an integer", v)
	}
	if uint32(major) > maxMajor {
		return fmt.Errorf("wefteventversion %d exceeds supported major %d", uint32(major), maxMajor)
	}
	return nil
}
