// Package agent implements the Weft Agent (design-fleet §3.4): the
// egress-only connector in each workload cluster — bootstrap/join, rendered-
// manifest apply with S2.2 verification, status/log fan-in, local state and
// resume. Zero inbound ports; all traffic is outbound TLS (hub 9443,
// apiserver 443, DNS).
package agent

import (
	"context"
	"errors"
	"strings"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// ErrDormant marks the permanent post-revocation state: no applies, no
// reconnect with the burned credential; recovery is a fresh registration
// only (§3.4 state machine).
var ErrDormant = errors.New("agent dormant: credential revoked")

// State is the durable agent-local state (§3.4.4): last applied revision,
// last acked revision, the applied-object set (GVK+name+digest), cert key
// reference. Persisted to a ConfigMap in the agent's own namespace, ≤ 256 KiB.
type State struct {
	LastApplied uint64   `json:"lastApplied"`
	LastAcked   uint64   `json:"lastAcked"`
	LastDigest  string   `json:"lastDigest,omitempty"` // digest-set of the last applied revision — the replay idempotence key
	AppliedSet  []string `json:"appliedSet,omitempty"`
	CertRef     string   `json:"certRef,omitempty"`
	// CertExpiresAt is the persisted leaf NotAfter (unix seconds) of the
	// current credential — the heartbeat's cert_expires_in source (§5.10
	// renewal telemetry; a sentinel CertRef can never carry it).
	CertExpiresAt int64 `json:"certExpiresAt,omitempty"`
	Dormant       bool  `json:"dormant,omitempty"`
}

// StateName is the probeState signal: the state's name, nothing else. It is
// telemetry-only by design — a bootstrapping or dormant agent must not be
// probe-killed (Dormant is agent-managed sleep; CertExpired cannot recover
// by restarting, the credential lives on the PVC), and the streamer's real
// failure path is process exit, which the kubelet restarts anyway. The probe
// thresholds in the chart therefore never restart the pod.
func StateName(st *State) string {
	switch {
	case st == nil:
		return "bootstrapping"
	case st.Dormant:
		return "dormant"
	case st.LastApplied == 0:
		return "bootstrapping"
	default:
		return "connected"
	}
}

// StateStore persists State across restarts; the hub replays unacked
// revisions from the watermark it implies (§5.6.4).
type StateStore interface {
	Load(ctx context.Context) (*State, error)
	Save(ctx context.Context, s *State) error
}

// Applier SSA-applies a verified CR set (F-fleet-3 step 5): field manager
// weftplane-agent, fleet-revision annotation stamped and never stripped,
// objects previously applied that the new revision removes are pruned.
type Applier interface {
	ApplySet(ctx context.Context, crs []render.CR, revision uint64) (appliedKeys []string, err error)
}

// ConditionCollector optionally observes the applied CRs for the conditions
// relay: read-only get on the applied kinds (§7.3 verb set),
// generation-bound to the reported revision (only CRs whose
// fleet-revision annotation matches are relayed verbatim; everything else
// synthesizes Unknown so a lagging operator can never pass a stale True
// through). Optional so test appliers need not implement it; the Streamer
// type-asserts.
type ConditionCollector interface {
	CollectConditions(ctx context.Context, revision uint64, keys []string) []*controlstreamv1.ConditionSnapshot
}

// Verifier guards the apply (F-fleet-3 steps 3–4): schema validation (S1.3),
// digest-set recompute over the exact set (S2.2), and — when a trust root
// is pinned — cosign verification of the fleet signature_ref over
// (digest-set, revision, cluster) pre-apply, fail closed.
type Verifier interface {
	Verify(digestSet string, revision uint64, cluster, signatureRef string, crs render.Set) error
}

// LogStreamer streams pod logs for wp-* namespaces only. The hub has
// already evaluated platform RBAC and audited the request; the agent
// re-checks scope locally regardless (defense-in-depth, §5.7.3). send stamps
// byte offsets for Last-Event-ID replay against Core's 256 KiB resume buffer.
type LogStreamer interface {
	Stream(ctx context.Context, namespace, pod, since string, tailLines int64, send func(offset uint64, chunk []byte, more bool) error) error
}

// Config is the agent runtime configuration (chart values, §9.1).
type Config struct {
	HubEndpoint            string   // hub.weftplane.example:9443 (TLS-passthrough ingress to Core)
	ClusterName            string   // agent identity (required; must equal the bootstrap token's cluster)
	BootstrapTokenPath     string   // mounted weftplane-bootstrap token (kubelet resolves the Secret — the agent never API-reads Secrets)
	CAPath                 string   // pinned platform CA bundle
	IssuedCAPath           string   // refreshed CA bundle persisted from renewal/re-issue; preferred over CAPath when present
	CertPath               string   // issued client cert (persisted post-bootstrap; per-dial reload picks up renewals)
	KeyPath                string   // issued client key (0600)
	SignerPaths            []string // pinned cosign public keys (primary + secondary, 30 d rotation overlap)
	Capabilities           []string // declared capability set (§5.2 rule 3)
	ManagedNamespacePrefix string   // default wp-
	StateConfigMap         string   // ConfigMap name for durable state (agent's own namespace)
	StateNamespace         string
	AgentVersion           string
}

// ManagedNamespace reports whether ns is in the agent's managed wp-* scope
// (log frames never cross namespace boundaries).
func (c *Config) ManagedNamespace(ns string) bool {
	prefix := c.ManagedNamespacePrefix
	if prefix == "" {
		prefix = "wp-"
	}
	return len(ns) >= len(prefix) && ns[:len(prefix)] == prefix
}

// ParseCapabilities parses a comma-separated declared capability set
// (§5.2 rule 3), trimming whitespace, dropping empties and deduplicating in
// declaration order.
func ParseCapabilities(s string) []string {
	var out []string
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ",") {
		c := strings.TrimSpace(part)
		if c == "" || seen[c] {
			continue
		}
		seen[c] = true
		out = append(out, c)
	}
	return out
}
