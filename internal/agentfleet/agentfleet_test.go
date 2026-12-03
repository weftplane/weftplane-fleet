package agentfleet

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"
)

// ok-minimal.yaml in testdata is byte-identical to the operator's contract
// fixture (weftplane-operator tests/contract/fixtures/agentfleets) — the
// schema is owned upstream; decoding it here is the co-install drift net.
func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Skipf("fixture not available: %v", err)
	}
	return b
}

// The types must decode the operator's contract fixture (schema-owned
// upstream) and re-serialize to JSON identical to the fixture's canonical
// form — any drift breaks co-install.
func TestFixtureRoundTrip(t *testing.T) {
	raw := fixture(t, "ok-minimal.yaml")
	obj := &AgentFleet{}
	jsonRaw, err := yaml.YAMLToJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.DecodeInto(Codecs.UniversalDeserializer(), jsonRaw, obj); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	if obj.Name != "sample-fleet" || obj.Namespace != "ai-agents" {
		t.Fatalf("metadata = %s/%s", obj.Namespace, obj.Name)
	}
	if obj.Spec.ReleaseRef.Name != "sample-release" {
		t.Fatalf("releaseRef = %+v", obj.Spec.ReleaseRef)
	}
	if got := obj.Spec.Placement.ClusterSelector.MatchLabels["region"]; got != "eu-west" {
		t.Fatalf("clusterSelector = %+v", obj.Spec.Placement.ClusterSelector)
	}
	if obj.Status.ObservedGeneration != 0 {
		t.Fatalf("status = %+v", obj.Status)
	}

	// Re-encode and compare against the fixture's canonical JSON: every
	// json tag must survive, and nothing may be invented.
	encoded, err := runtime.Encode(Codecs.LegacyCodec(GroupVersion), obj)
	if err != nil {
		t.Fatal(err)
	}
	var a, b map[string]any
	if err := json.Unmarshal(jsonRaw, &a); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("re-encoded object drifted from fixture:\n fixture: %s\n typed:   %s", jsonRaw, encoded)
	}
}

func TestGVKAndScheme(t *testing.T) {
	kinds, _, err := Scheme.ObjectKinds(&AgentFleet{})
	if err != nil {
		t.Fatal(err)
	}
	if len(kinds) != 1 || kinds[0] != GroupVersion.WithKind("AgentFleet") {
		t.Fatalf("gvk = %v", kinds)
	}
	if _, _, err := Scheme.ObjectKinds(&AgentFleetList{}); err != nil {
		t.Fatalf("list not registered: %v", err)
	}
	if got := GVK(); got != kinds[0] {
		t.Fatalf("GVK() = %v, want %v", got, kinds[0])
	}
}

// DeepCopy must fully isolate: mutate the copy, original untouched —
// pointers (SecretKeyRef, ClusterSelector, Strategy) and slices/maps are the
// leak points of hand-written copiers.
func TestDeepCopyIsolation(t *testing.T) {
	src := &AgentFleet{
		Spec: AgentFleetSpec{
			ReleaseRef: LocalObjectRef{Name: "rel"},
			Placement: Placement{
				ClusterSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"r": "eu"}},
				Overrides: []ClusterOverride{{
					ClusterName: "t2",
					Values:      map[string]ValueSource{"k": {SecretKeyRef: &SecretKeyRef{Name: "s", Key: "k"}}},
				}},
				Strategy: &RolloutStrategy{Type: "canary", Steps: []RolloutStep{{TargetPercent: 25}}},
			},
		},
		Status: AgentFleetStatus{
			StatusCommon: StatusCommon{ObservedGeneration: 3, Conditions: []metav1.Condition{{Type: "Placed", Status: metav1.ConditionTrue, Reason: "Placed", Message: "m", LastTransitionTime: metav1.Now()}}},
			PerCluster:   []PerClusterStatus{{Cluster: "t2", Revision: 7, Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue, Reason: "R", Message: "m", LastTransitionTime: metav1.Now()}}}},
		},
	}
	cp := src.DeepCopy()
	if !reflect.DeepEqual(src, cp) {
		t.Fatal("deep copy differs from source")
	}

	cp.Spec.Placement.ClusterSelector.MatchLabels["r"] = "us"
	cp.Spec.Placement.Overrides[0].Values["k"].SecretKeyRef.Name = "other"
	cp.Spec.Placement.Strategy.Steps[0].TargetPercent = 90
	cp.Status.Conditions[0].Type = "X"
	cp.Status.PerCluster[0].Conditions[0].Reason = "Y"
	if src.Spec.Placement.ClusterSelector.MatchLabels["r"] != "eu" ||
		src.Spec.Placement.Overrides[0].Values["k"].SecretKeyRef.Name != "s" ||
		src.Spec.Placement.Strategy.Steps[0].TargetPercent != 25 ||
		src.Status.Conditions[0].Type != "Placed" ||
		src.Status.PerCluster[0].Conditions[0].Reason != "R" {
		t.Fatal("copy mutation leaked into the source")
	}
}

// The client is exercised over a real HTTP surface so request shaping
// (path, subresource, content-type, parameter codec) is under test, not a
// fake's assumptions.
func TestClientRequestShaping(t *testing.T) {
	var gotPath, gotCT, gotBody string
	obj := &AgentFleet{Spec: AgentFleetSpec{ReleaseRef: LocalObjectRef{Name: "rel"}}}
	obj.Name = "sample-fleet"
	obj.APIVersion = GroupVersion.String()
	obj.Kind = "AgentFleet"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotCT = r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"AgentFleet","apiVersion":"agents.weftplane.io/v1alpha1","metadata":{"name":"sample-fleet","namespace":"ai-agents"},"spec":{"releaseRef":{"name":"rel"}}}`))
	}))
	defer srv.Close()

	cs, err := NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}

	got, err := cs.AgentFleets("ai-agents").Get(context.Background(), "sample-fleet", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "sample-fleet" {
		t.Fatalf("get returned %+v", got)
	}
	if gotPath != "/apis/agents.weftplane.io/v1alpha1/namespaces/ai-agents/agentfleets/sample-fleet" {
		t.Fatalf("get path = %s", gotPath)
	}

	if _, err := cs.AgentFleets("ai-agents").UpdateStatus(context.Background(), obj, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(gotPath, "/agentfleets/sample-fleet/status") {
		t.Fatalf("updateStatus path = %s", gotPath)
	}
	if gotCT != "application/json" {
		t.Fatalf("content-type = %s", gotCT)
	}
	if !strings.Contains(gotBody, `"releaseRef":{"name":"rel"}`) {
		t.Fatalf("body = %s", gotBody)
	}

	if _, err := cs.AgentFleets("ai-agents").Patch(context.Background(), "sample-fleet", types.StrategicMergePatchType, []byte(`{"status":{"observedGeneration":1}}`), metav1.PatchOptions{}, "status"); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(gotPath, "/agentfleets/sample-fleet/status") {
		t.Fatalf("patch status path = %s", gotPath)
	}
	if gotBody != `{"status":{"observedGeneration":1}}` {
		t.Fatalf("patch body = %s", gotBody)
	}
}

func TestClientWatch(t *testing.T) {
	obj := map[string]any{
		"kind":       "AgentFleet",
		"apiVersion": GroupVersion.String(),
		"metadata":   map[string]any{"name": "sample-fleet", "namespace": "ai-agents"},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"type":"ADDED","object":%s}`+"\n", mustJSON(t, obj))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}))
	defer srv.Close()

	cs, err := NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	w, err := cs.AgentFleets("ai-agents").Watch(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	select {
	case ev, ok := <-w.ResultChan():
		if !ok {
			t.Fatal("watch closed without an event")
		}
		af, ok := ev.Object.(*AgentFleet)
		if !ok {
			t.Fatalf("event object %T", ev.Object)
		}
		if af.Name != "sample-fleet" {
			t.Fatalf("event object name %q", af.Name)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no watch event")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestWatchConfigDropsTimeout(t *testing.T) {
	base := &rest.Config{
		Host:        "https://hub.example",
		BearerToken: "tok",
		Timeout:     30 * time.Second,
	}
	w := WatchConfig(base)
	if w.Timeout != 0 {
		t.Fatalf("watch config timeout = %v, want 0 (open streams must survive)", w.Timeout)
	}
	if w.Host != base.Host || w.BearerToken != base.BearerToken {
		t.Fatal("watch config lost transport settings")
	}
	if base.Timeout != 30*time.Second {
		t.Fatal("base config mutated")
	}
}
