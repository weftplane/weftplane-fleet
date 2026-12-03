package agent

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// Condition types and synthesized reasons the agent relays (§4.7
// perCluster row). Values are the §5.3 wire vocabulary the
// hub's MapReport switches on; synthesized Unknowns GATE the wave but never
// abort it.
const (
	condReady    = "Ready"
	condVerified = "Verified"

	reasonCRMissing           = "CRMissing"
	reasonConditionReadFailed = "ConditionReadFailed"
	reasonDigestSetVerified   = "DigestSetVerified"
	reasonConditionStaleRev   = "ConditionStaleRevision"
	reasonConditionNoRevision = "ConditionNoRevision"
	reasonNoReadyCondition    = "NoReadyCondition"

	// collectConditionsTimeout bounds one per-CR read sweep on the send
	// path; the ticker loop must not stall behind a slow apiserver.
	collectConditionsTimeout = 5 * time.Second
)

// CollectConditions implements ConditionCollector: one Ready snapshot per
// applied CR, generation-bound — only CRs whose
// fleet-revision annotation matches the reported revision are relayed
// verbatim; stale or un-annotated CRs synthesize Unknown so an operator that
// has not caught up can never pass a stale True through. Applied keys absent
// from the cluster synthesize Ready=False/CRMissing; read failures
// Ready=Unknown/ConditionReadFailed — a skipped unreadable CR would be
// fail-open once sibling CRs report True (MapReport needs every Ready
// snapshot True).
func (k *KubeApplier) CollectConditions(ctx context.Context, revision uint64, keys []string) []*controlstreamv1.ConditionSnapshot {
	if k == nil || k.Clients == nil || k.Clients.Dynamic == nil || k.Clients.Mapper == nil {
		return nil
	}
	var out []*controlstreamv1.ConditionSnapshot
	for _, key := range keys {
		group, kind, ns, name := parseKey(key)
		if snap := k.readyCondition(ctx, revision, group, kind, ns, name); snap != nil {
			out = append(out, snap)
		}
	}
	return out
}

func (k *KubeApplier) readyCondition(ctx context.Context, revision uint64, group, kind, ns, name string) *controlstreamv1.ConditionSnapshot {
	mapping, err := k.Clients.Mapper.RESTMapping(schema.GroupKind{Group: group, Kind: kind})
	if err != nil {
		return unreadable(kind, ns, name)
	}
	res := k.Clients.Dynamic.Resource(mapping.Resource)
	var ri dynamic.ResourceInterface = res
	if ns != "" {
		ri = res.Namespace(ns)
	}
	obj, err := ri.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &controlstreamv1.ConditionSnapshot{
				Kind: kind, Namespace: ns, Name: name,
				Type: condReady, Status: "False", Reason: reasonCRMissing,
				Message: "applied CR not found in cluster",
			}
		}
		return unreadable(kind, ns, name)
	}
	switch ann := crRevision(obj); {
	case ann == 0:
		return notObserved(kind, ns, name, reasonConditionNoRevision, "applied CR carries no fleet-revision annotation")
	case ann != revision:
		return notObserved(kind, ns, name, reasonConditionStaleRev,
			fmt.Sprintf("applied CR carries fleet-revision %d, reporting %d", ann, revision))
	}
	raw, found, err := unstructured.NestedFieldNoCopy(obj.Object, "status", "conditions")
	if err != nil {
		slog.Debug("conditions read failed", "kind", kind, "namespace", ns, "name", name, "err", err)
		return unreadable(kind, ns, name)
	}
	if !found {
		return notObserved(kind, ns, name, reasonNoReadyCondition, "applied CR has no Ready condition")
	}
	conds, ok := raw.([]any)
	if !ok {
		slog.Debug("status.conditions is not an array", "kind", kind, "namespace", ns, "name", name)
		return unreadable(kind, ns, name)
	}
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != condReady {
			continue
		}
		snap := &controlstreamv1.ConditionSnapshot{
			Kind: kind, Namespace: ns, Name: name,
			Type:    condReady,
			Status:  strField(m["status"]),
			Reason:  strField(m["reason"]),
			Message: strField(m["message"]),
		}
		if ts := strField(m["lastTransitionTime"]); ts != "" {
			if tt, err := time.Parse(time.RFC3339, ts); err == nil {
				snap.LastTransitionTime = timestamppb.New(tt)
			}
		}
		return snap
	}
	return notObserved(kind, ns, name, reasonNoReadyCondition, "applied CR has no Ready condition")
}

// crRevision reads the fleet-revision annotation (render.go stamps it on
// every apply and it is never stripped): 0 when absent or unparseable.
func crRevision(obj *unstructured.Unstructured) uint64 {
	anns, _, _ := unstructured.NestedStringMap(obj.Object, "metadata", "annotations")
	if anns == nil {
		return 0
	}
	v, ok := anns[render.FleetRevisionAnnotation]
	if !ok {
		return 0
	}
	var rev uint64
	if _, err := fmt.Sscanf(v, "%d", &rev); err != nil {
		return 0
	}
	return rev
}

func notObserved(kind, ns, name, reason, msg string) *controlstreamv1.ConditionSnapshot {
	return &controlstreamv1.ConditionSnapshot{
		Kind: kind, Namespace: ns, Name: name,
		Type: condReady, Status: "Unknown", Reason: reason, Message: msg,
	}
}

func unreadable(kind, ns, name string) *controlstreamv1.ConditionSnapshot {
	return notObserved(kind, ns, name, reasonConditionReadFailed, "condition could not be read")
}

func strField(v any) string {
	s, _ := v.(string)
	return s
}
