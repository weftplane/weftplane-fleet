package agent

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
)

// Enforcement-presence probe (§5.8, design-core §7.9 workload counterpart).
// Read-only; absence while the profile is enabled is an alarm, never a
// silent degrade.
const (
	// DefenseProbeWebhookName is the Gate-managed ValidatingWebhookConfiguration.
	DefenseProbeWebhookName = "weftplane-gate-policy.weftplane.io"
	// DefenseProbeOwnerAnnotation pins the owning component (design-operator §3.4 rule 6).
	DefenseProbeOwnerAnnotation = "weftplane.io/webhook-owner"
	// DefenseProbeOwner is the only accepted owner value.
	DefenseProbeOwner = "gate"

	condPolicyEnforced = "PolicyEnforced"
)

// PolicyProbe reports enforcement presence as a StatusReport condition.
type PolicyProbe interface {
	Probe(ctx context.Context) *controlstreamv1.ConditionSnapshot
}

// WebhookGetter is the narrow read surface of
// ValidatingWebhookConfigurations (client-go's typed interface satisfies it).
type WebhookGetter interface {
	Get(ctx context.Context, name string, opts metav1.GetOptions) (*admissionv1.ValidatingWebhookConfiguration, error)
}

// DefenseProbe implements PolicyProbe with a read-only VWC lookup.
type DefenseProbe struct {
	Getter WebhookGetter
}

const defenseProbeTimeout = 5 * time.Second

func (p *DefenseProbe) Probe(ctx context.Context) *controlstreamv1.ConditionSnapshot {
	if p == nil || p.Getter == nil {
		return &controlstreamv1.ConditionSnapshot{
			Type: condPolicyEnforced, Status: "Unknown", Reason: "PolicyProbeFailed",
			Message: "defense probe has no API client",
		}
	}
	cctx, cancel := context.WithTimeout(ctx, defenseProbeTimeout)
	defer cancel()
	vwc, err := p.Getter.Get(cctx, DefenseProbeWebhookName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &controlstreamv1.ConditionSnapshot{
				Type: condPolicyEnforced, Status: "False", Reason: "PolicyEnforcementAbsent",
				Message: fmt.Sprintf("ValidatingWebhookConfiguration %s not found", DefenseProbeWebhookName),
			}
		}
		slog.Warn("defense probe read failed", "webhook", DefenseProbeWebhookName, "err", err)
		return &controlstreamv1.ConditionSnapshot{
			Type: condPolicyEnforced, Status: "Unknown", Reason: "PolicyProbeFailed",
			Message: "policy enforcement webhook could not be read",
		}
	}
	owner := vwc.GetAnnotations()[DefenseProbeOwnerAnnotation]
	if owner != DefenseProbeOwner {
		return &controlstreamv1.ConditionSnapshot{
			Type: condPolicyEnforced, Status: "False", Reason: "PolicyOwnerMismatch",
			Message: fmt.Sprintf("webhook %s owner %q is not %q", DefenseProbeWebhookName, owner, DefenseProbeOwner),
		}
	}
	return &controlstreamv1.ConditionSnapshot{
		Type: condPolicyEnforced, Status: "True", Reason: "PolicyEnforcementPresent",
		Message: fmt.Sprintf("ValidatingWebhookConfiguration %s present (owner %s)", DefenseProbeWebhookName, DefenseProbeOwner),
	}
}
