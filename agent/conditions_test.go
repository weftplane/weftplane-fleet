package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/render"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// collectorApplier satisfies Applier + ConditionCollector for Streamer tests.
type collectorApplier struct {
	recordingApplier
	snaps []*controlstreamv1.ConditionSnapshot
}

func (c *collectorApplier) CollectConditions(context.Context, uint64, []string) []*controlstreamv1.ConditionSnapshot {
	return c.snaps
}

func testKubeApplier(t *testing.T, objs ...*unstructured.Unstructured) *KubeApplier {
	t.Helper()
	gv := schema.GroupVersion{Group: "agents.weftplane.io", Version: "v1alpha1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("AgentRelease"), meta.RESTScopeNamespace)
	gvr := schema.GroupVersionResource{Group: gv.Group, Version: gv.Version, Resource: "agentreleases"}
	objects := make([]runtime.Object, 0, len(objs))
	for _, o := range objs {
		objects = append(objects, o)
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "AgentReleaseList"}, objects...)
	return &KubeApplier{Clients: &KubeClients{Dynamic: dyn, Mapper: mapper}}
}

// testCR stamps the current fleet-revision annotation (41) — the shape the
// SSA leaves after the apply the report describes.
func testCR(ns, name string, conds ...map[string]any) *unstructured.Unstructured {
	return testCRAnn("41", ns, name, conds...)
}

func testCRAnn(rev string, ns, name string, conds ...map[string]any) *unstructured.Unstructured {
	list := make([]any, 0, len(conds))
	for _, c := range conds {
		list = append(list, c)
	}
	obj := map[string]any{
		"apiVersion": "agents.weftplane.io/v1alpha1",
		"kind":       "AgentRelease",
		"metadata":   map[string]any{"namespace": ns, "name": name},
	}
	if rev != "" {
		obj["metadata"].(map[string]any)["annotations"] = map[string]any{render.FleetRevisionAnnotation: rev}
	}
	if conds != nil {
		obj["status"] = map[string]any{"conditions": list}
	}
	return &unstructured.Unstructured{Object: obj}
}

// Relay semantics: one Ready snapshot per applied key —
// verbatim when the CR's fleet-revision annotation matches the reported
// revision, Unknown syntheses otherwise (stale annotation / no annotation /
// no Ready condition / read failure / wrong-typed conditions), CRMissing for
// absent keys. Every snapshot is named so the vacuous-advance hole
// (sibling True advancing over an unobserved CR) stays closed.
func TestCollectConditions(t *testing.T) {
	k := testKubeApplier(t,
		testCR("wp-ai", "healthy",
			map[string]any{"type": "Synced", "status": "True"},
			map[string]any{"type": "Ready", "status": "True", "reason": "ChildrenHealthy", "message": "rendered children are available", "lastTransitionTime": "2026-11-22T10:00:00Z"}),
		testCR("wp-ai", "unhealthy", map[string]any{"type": "Ready", "status": "False", "reason": "WorkloadMissing"}),
		testCR("wp-ai", "noReady", map[string]any{"type": "Synced", "status": "True"}),
		testCR("wp-ai", "noStatus"),
	)
	keys := []string{
		"agents.weftplane.io/AgentRelease/wp-ai/healthy",
		"agents.weftplane.io/AgentRelease/wp-ai/unhealthy",
		"agents.weftplane.io/AgentRelease/wp-ai/noReady",
		"agents.weftplane.io/AgentRelease/wp-ai/noStatus",
		"agents.weftplane.io/AgentRelease/wp-ai/deleted",
		"example.com/Ghost/wp-ai/gone",
	}
	snaps := k.CollectConditions(context.Background(), 41, keys)
	if len(snaps) != 6 {
		t.Fatalf("snapshots = %d, want 6 (every applied key observed)", len(snaps))
	}
	if s := snaps[0]; s.Kind != "AgentRelease" || s.Namespace != "wp-ai" || s.Name != "healthy" ||
		s.Type != "Ready" || s.Status != "True" || s.Reason != "ChildrenHealthy" ||
		!s.GetLastTransitionTime().AsTime().Equal(time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("healthy snapshot = %+v", s)
	}
	if s := snaps[1]; s.Name != "unhealthy" || s.Status != "False" || s.Reason != "WorkloadMissing" {
		t.Fatalf("unhealthy snapshot = %+v", s)
	}
	if s := snaps[2]; s.Name != "noReady" || s.Status != "Unknown" || s.Reason != reasonNoReadyCondition {
		t.Fatalf("noReady snapshot = %+v", s)
	}
	if s := snaps[3]; s.Name != "noStatus" || s.Status != "Unknown" || s.Reason != reasonNoReadyCondition {
		t.Fatalf("noStatus snapshot = %+v", s)
	}
	if s := snaps[4]; s.Name != "deleted" || s.Status != "False" || s.Reason != reasonCRMissing {
		t.Fatalf("deleted snapshot = %+v", s)
	}
	if s := snaps[5]; s.Name != "gone" || s.Status != "Unknown" || s.Reason != reasonConditionReadFailed {
		t.Fatalf("unreadable snapshot = %+v", s)
	}

	var nilApplier *KubeApplier
	if got := nilApplier.CollectConditions(context.Background(), 41, keys); got != nil {
		t.Fatalf("nil receiver returned %+v", got)
	}
	if got := (&KubeApplier{}).CollectConditions(context.Background(), 41, keys); got != nil {
		t.Fatalf("nil clients returned %+v", got)
	}
}

// Generation binding: a CR the operator has not caught up
// to (annotation on the previous revision) or never annotated can never pass
// a stale True through — Unknown, fail-closed.
func TestCollectConditionsGenerationBound(t *testing.T) {
	k := testKubeApplier(t,
		testCRAnn("40", "wp-ai", "stale", map[string]any{"type": "Ready", "status": "True", "reason": "ChildrenHealthy"}),
		testCRAnn("", "wp-ai", "unannotated", map[string]any{"type": "Ready", "status": "True"}),
		testCRAnn("garbage", "wp-ai", "garbled", map[string]any{"type": "Ready", "status": "True"}),
	)
	snaps := k.CollectConditions(context.Background(), 41, []string{
		"agents.weftplane.io/AgentRelease/wp-ai/stale",
		"agents.weftplane.io/AgentRelease/wp-ai/unannotated",
		"agents.weftplane.io/AgentRelease/wp-ai/garbled",
	})
	if len(snaps) != 3 {
		t.Fatalf("snapshots = %d, want 3", len(snaps))
	}
	if s := snaps[0]; s.Name != "stale" || s.Status != "Unknown" || s.Reason != reasonConditionStaleRev {
		t.Fatalf("stale snapshot = %+v", s)
	}
	if s := snaps[1]; s.Name != "unannotated" || s.Status != "Unknown" || s.Reason != reasonConditionNoRevision {
		t.Fatalf("unannotated snapshot = %+v", s)
	}
	if s := snaps[2]; s.Name != "garbled" || s.Status != "Unknown" || s.Reason != reasonConditionNoRevision {
		t.Fatalf("garbled snapshot = %+v", s)
	}
}

// A non-array status.conditions is a read failure, not a silent skip.
func TestCollectConditionsWrongTypeConditions(t *testing.T) {
	obj := testCR("wp-ai", "wrongtype")
	obj.Object["status"] = map[string]any{"conditions": "oops"}
	k := testKubeApplier(t, obj)
	snaps := k.CollectConditions(context.Background(), 41, []string{"agents.weftplane.io/AgentRelease/wp-ai/wrongtype"})
	if len(snaps) != 1 || snaps[0].Status != "Unknown" || snaps[0].Reason != reasonConditionReadFailed {
		t.Fatalf("wrong-type snapshot = %+v", snaps)
	}
}

// nil RESTMapper ⇒ collector unavailable (nil), never a panic.
func TestCollectConditionsNilMapper(t *testing.T) {
	k := &KubeApplier{Clients: &KubeClients{Dynamic: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(), map[schema.GroupVersionResource]string{
			{Group: "agents.weftplane.io", Version: "v1alpha1", Resource: "agentreleases"}: "AgentReleaseList",
		})}}
	if got := k.CollectConditions(context.Background(), 41, []string{"agents.weftplane.io/AgentRelease/wp-ai/x"}); got != nil {
		t.Fatalf("nil mapper returned %+v", got)
	}
}

// sendStatus carries the set-level Verified attestation plus the collector's
// per-CR snapshots; nothing applied ⇒ no conditions at all. A nil-collector
// applier reports gate-closed-only — the hub BLOCKS (never aborts) on it.
func TestSendStatusCarriesConditions(t *testing.T) {
	key := "agents.weftplane.io/AgentRelease/wp-ai/sre-assistant"
	s := &Streamer{
		cfg:     Config{AgentVersion: "test"},
		state:   &State{},
		applier: &collectorApplier{snaps: []*controlstreamv1.ConditionSnapshot{{Type: "Ready", Status: "True", Kind: "AgentRelease", Namespace: "wp-ai", Name: "sre-assistant"}}},
	}
	conn := &recordingConn{}
	if err := s.sendStatus(context.Background(), conn); err != nil {
		t.Fatal(err)
	}
	if got := conn.frames[0].GetStatus().GetConditions(); got != nil {
		t.Fatalf("conditions before any apply = %+v, want nil", got)
	}

	s.setApplied(41, []string{key})
	conn2 := &recordingConn{}
	if err := s.sendStatus(context.Background(), conn2); err != nil {
		t.Fatal(err)
	}
	st := conn2.frames[0].GetStatus()
	if st.GetAppliedFleetRevision() != 41 {
		t.Fatalf("watermark = %d, want 41", st.GetAppliedFleetRevision())
	}
	conds := st.GetConditions()
	if len(conds) != 2 || conds[0].GetType() != "Verified" || conds[0].GetStatus() != "True" ||
		conds[0].GetReason() != reasonDigestSetVerified || conds[1].GetType() != "Ready" {
		t.Fatalf("conditions = %+v", conds)
	}

	plain := &Streamer{cfg: Config{AgentVersion: "test"}, state: &State{}, applier: &recordingApplier{}}
	plain.setApplied(41, []string{key})
	conn3 := &recordingConn{}
	if err := plain.sendStatus(context.Background(), conn3); err != nil {
		t.Fatal(err)
	}
	conds = conn3.frames[0].GetStatus().GetConditions()
	if len(conds) != 1 || conds[0].GetType() != "Verified" {
		t.Fatalf("conditions without collector = %+v, want Verified only", conds)
	}
}

// Applied DesiredState ⇒ status report (mirror + conditions) BEFORE the ack:
// the hub replays against the watermark and fans the per-CR Ready snapshots
// into the wave gate; the ack only frees the window slot.
func TestDispatchStatusBeforeAck(t *testing.T) {
	_, dgst, manifest := testSet(41)
	ap := &collectorApplier{snaps: []*controlstreamv1.ConditionSnapshot{{
		Type: "Ready", Status: "True", Kind: "AgentRelease", Namespace: "wp-ai", Name: "sre-assistant",
	}}}
	s := &Streamer{
		cfg:      Config{AgentVersion: "test"},
		cluster:  "c1",
		store:    NewMemStore(),
		applier:  ap,
		verifier: testVerifier(t),
		chunks:   NewChunkAssembler(),
		state:    &State{},
	}
	conn := &recordingConn{}
	f := &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: 41, Cluster: "c1", DigestSet: dgst, ManifestSet: manifest,
		}},
	}
	f.Envelope = structFromMap(envelope.Build(envelope.TypeDesiredState, envelope.SourceFleet, ""))
	if err := s.dispatch(context.Background(), conn, f); err != nil {
		t.Fatal(err)
	}
	if len(conn.frames) != 2 {
		t.Fatalf("frames = %d, want status report then ack", len(conn.frames))
	}
	st := conn.frames[0].GetStatus()
	if st == nil || st.GetAppliedFleetRevision() != 41 {
		t.Fatalf("frame 0 = %+v, want status report rev 41", conn.frames[0])
	}
	conds := st.GetConditions()
	if len(conds) != 2 || conds[0].GetType() != "Verified" || conds[1].GetType() != "Ready" {
		t.Fatalf("conditions = %+v", conds)
	}
	if a := conn.frames[1].GetAck(); a == nil || a.Outcome != envelope.OutcomeApplied || a.Revision != 41 {
		t.Fatalf("frame 1 = %+v, want applied ack rev 41", conn.frames[1])
	}
	s.mu.Lock()
	rev, set := s.appliedRev, s.appliedSet
	s.mu.Unlock()
	if rev != 41 || len(set) != 1 {
		t.Fatalf("applied mirror rev=%d set=%v", rev, set)
	}
}

// The synthesized Unknown/CRMissing snapshots carry a zero LastTransitionTime
// (no real transition observed) — pinned so a proto default doesn't sneak in.
func TestSynthesizedConditionsOmitTransitionTime(t *testing.T) {
	k := testKubeApplier(t)
	snaps := k.CollectConditions(context.Background(), 41, []string{"agents.weftplane.io/AgentRelease/wp-ai/deleted"})
	if len(snaps) != 1 || snaps[0].LastTransitionTime != nil {
		t.Fatalf("synthesized snapshot = %+v", snaps)
	}
}

// failingSaveStore: the durable persist fails after the apply — the acked
// outcome is still applied (apply.go), so the mirror must track in-memory
// state or the revision would never reach a status report.
type failingSaveStore struct{}

func (failingSaveStore) Load(context.Context) (*State, error) { return nil, nil }
func (failingSaveStore) Save(context.Context, *State) error   { return errors.New("persist down") }

func TestDispatchMirrorsStateOnSaveFailure(t *testing.T) {
	_, dgst, manifest := testSet(41)
	s := &Streamer{
		cfg:      Config{AgentVersion: "test"},
		cluster:  "c1",
		store:    failingSaveStore{},
		applier:  &recordingApplier{},
		verifier: testVerifier(t),
		chunks:   NewChunkAssembler(),
		state:    &State{},
	}
	conn := &recordingConn{}
	f := &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: 41, Cluster: "c1", DigestSet: dgst, ManifestSet: manifest,
		}},
	}
	f.Envelope = structFromMap(envelope.Build(envelope.TypeDesiredState, envelope.SourceFleet, ""))
	if err := s.dispatch(context.Background(), conn, f); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	rev := s.appliedRev
	s.mu.Unlock()
	if rev != 41 {
		t.Fatalf("applied mirror rev = %d, want 41 despite Save failure", rev)
	}
}
