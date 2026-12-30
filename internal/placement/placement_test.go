package placement

import (
	"crypto/rand"
	"k8s.io/apimachinery/pkg/labels"
	"testing"
	"time"

	"github.com/weftplane/weftplane-fleet/internal/render"
)

func snapshot() []Entry {
	return []Entry{
		{Name: "prod-eu-1", Status: StatusConnected, Labels: map[string]string{"env": "prod", "region": "eu"}},
		{Name: "prod-us-2", Status: StatusRegistered, Labels: map[string]string{"env": "prod"}},
		{Name: "dev-1", Status: StatusConnected, Labels: map[string]string{"env": "dev"}},
		{Name: "retired-1", Status: StatusRetired, Labels: map[string]string{"env": "prod"}},
		{Name: "gone-1", Status: StatusUnreachable, UnreachableSince: time.Now().Add(-25 * time.Hour), Labels: map[string]string{"env": "prod"}},
		{Name: "fresh-unreachable", Status: StatusUnreachable, UnreachableSince: time.Now().Add(-1 * time.Hour), Labels: map[string]string{"env": "prod"}},
	}
}

// §3.2 rule 1: only connected/registered participate; unreachable > 24 h is
// excluded from new placements; retired never matches.
func TestResolveSelectorAndStatus(t *testing.T) {
	in := Input{Selector: labels.SelectorFromSet(labels.Set{"env": "prod"})}
	got := Resolve(in, snapshot())
	var names []string
	for _, tg := range got {
		names = append(names, tg.Cluster)
	}
	want := []string{"fresh-unreachable", "prod-eu-1", "prod-us-2"}
	if len(names) != len(want) {
		t.Fatalf("targets = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("targets = %v, want %v", names, want)
		}
	}
}

// Determinism (§3.2 rule 3): placement is a pure function — same snapshot
// twice ⇒ identical targets and merged values.
func TestResolveDeterministic(t *testing.T) {
	in := Input{
		Selector: labels.SelectorFromSet(labels.Set{"env": "prod"}),
		Source:   Source{Values: map[string]any{"model": "claude-sonnet-5-5", "limits": map[string]any{"cpu": "500m"}}},
		Overrides: []Override{
			{ClusterName: "prod-eu-1", Values: map[string]any{"limits": map[string]any{"cpu": "1"}}},
		},
	}
	a := Resolve(in, snapshot())
	b := Resolve(in, snapshot())
	if len(a) != len(b) {
		t.Fatal("target count differs")
	}
	for i := range a {
		if a[i].Cluster != b[i].Cluster {
			t.Fatalf("order differs: %s vs %s", a[i].Cluster, b[i].Cluster)
		}
		if marshalValue(a[i].Values) != marshalValue(b[i].Values) {
			t.Fatalf("merged values differ for %s", a[i].Cluster)
		}
	}
}

// Override merge: by key into spec.values, deep for nested maps (§3.2 rule 3);
// keys the override omits pass through.
func TestOverrideMergeDeep(t *testing.T) {
	merged := mergeValues(
		map[string]any{"model": "sonnet", "limits": map[string]any{"cpu": "500m", "memory": "256Mi"}},
		map[string]any{"limits": map[string]any{"cpu": "1"}},
	)
	if merged["model"] != "sonnet" {
		t.Fatalf("base key lost: %v", merged["model"])
	}
	lim := merged["limits"].(map[string]any)
	if lim["cpu"] != "1" || lim["memory"] != "256Mi" {
		t.Fatalf("deep merge wrong: %v", lim)
	}
}

func marshalValue(v any) string {
	b, _ := jsonMarshal(v)
	return string(b)
}

// Registry projection: register/label-change/revoke/resync semantics —
// a revoke removes the cluster from placement entirely.
func TestRegistryLifecycle(t *testing.T) {
	r := NewRegistry()
	if err := r.Update(OpRegister, "c1", map[string]string{"env": "prod"}, StatusConnected); err != nil {
		t.Fatal(err)
	}
	if err := r.Update(OpLabelChange, "c1", map[string]string{"env": "dev"}, StatusConnected); err != nil {
		t.Fatal(err)
	}
	snap := r.Snapshot()
	if len(snap) != 1 || snap[0].Labels["env"] != "dev" {
		t.Fatalf("label-change failed: %+v", snap)
	}
	if err := r.Update(OpRevoke, "c1", nil, ""); err != nil {
		t.Fatal(err)
	}
	if len(r.Snapshot()) != 0 {
		t.Fatal("revoke must remove the cluster from placement")
	}
	if err := r.Update(OpRegister, "c2", nil, StatusConnected); err != nil {
		t.Fatal(err)
	}
	if err := r.Update(OpRetire, "c2", nil, StatusRetired); err != nil {
		t.Fatal(err)
	}
	for _, e := range r.Snapshot() {
		if e.Status == StatusRetired && e.Name == "c2" {
			continue
		}
	}
	// Resolve must not match retired.
	got := Resolve(Input{Selector: labels.SelectorFromSet(nil)}, r.Snapshot())
	if len(got) != 0 {
		t.Fatalf("retired cluster resolved: %v", got)
	}
	// Resync rebuilds the disposable cache wholesale.
	r.Resync([]Entry{{Name: "c3", Status: StatusConnected, Labels: map[string]string{"a": "b"}}})
	snap = r.Snapshot()
	if len(snap) != 1 || snap[0].Name != "c3" {
		t.Fatalf("resync failed: %+v", snap)
	}
}

// Compose: merged values land ONLY on the source AgentRelease
// (matched by GVK + namespace/name — the group, not the version), every CR
// carries the revision stamp, and the manifest round-trips to the same
// digest-set.
func TestComposeMergesAndStamps(t *testing.T) {
	srcSet := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "team-a", "name": "sre"},
			"spec": map[string]any{"digest": "sha256:abc",
				"values": map[string]any{"model": "haiku"}}},
		{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"namespace": "team-a", "name": "side"}},
	}
	src := Source{Generation: 1, Namespace: "team-a", Name: "sre", Digest: "sha256:abc",
		Values: map[string]any{"model": "sonnet", "limits": map[string]any{"cpu": "2"}}}
	// Target.Values is the Resolve output: source values overridden by the
	// per-cluster override.
	target := Target{Cluster: "c1", Values: mergeValues(src.Values, map[string]any{"extra": true})}
	manifest, dgst, err := Compose(srcSet, src, target, 7)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var release, side render.CR
	for _, cr := range parsed {
		switch cr.Key() {
		case "agents.weftplane.io/AgentRelease/team-a/sre":
			release = cr
		case "/ConfigMap/team-a/side":
			side = cr
		}
	}
	if release == nil {
		t.Fatal("source AgentRelease missing from composed set")
	}
	spec := release["spec"].(map[string]any)
	vals := spec["values"].(map[string]any)
	if vals["model"] != "sonnet" || vals["extra"] != true {
		t.Fatalf("AgentRelease values not merged: %v", vals)
	}
	if lim := vals["limits"].(map[string]any); lim["cpu"] != "2" {
		t.Fatalf("deep-merged values lost: %v", lim)
	}
	if side == nil {
		t.Fatal("referent CR missing")
	}
	if _, ok := side["spec"]; ok {
		t.Fatal("values must land only on the AgentRelease")
	}
	if redgst, _ := render.DigestSet(parsed); redgst != dgst {
		t.Fatal("composed manifest does not match its claimed digest-set")
	}
	// Render budget: an oversized set fails with RenderBudgetExceeded, no
	// partial output. The pad is random so gzip cannot shrink it under the
	// 1 MiB wire budget.
	pad := make([]byte, 2<<20)
	if _, err := rand.Read(pad); err != nil {
		t.Fatal(err)
	}
	big := render.Set{{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": "team-a", "name": "big"},
		"data":     map[string]any{"pad": string(pad)}}}
	if _, _, err := Compose(big, src, Target{Cluster: "c1"}, 7); err == nil {
		t.Fatal("oversized set must exceed the render budget")
	}
}

func TestComposeStripsServerFields(t *testing.T) {
	srcSet := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{
				"namespace": "team-a", "name": "sre", "generation": int64(3),
				"resourceVersion": "12345", "uid": "u-1", "creationTimestamp": "2026-01-01T00:00:00Z",
				"managedFields":     []any{map[string]any{"manager": "cli"}},
				"ownerReferences":   []any{map[string]any{"kind": "AgentFleet", "name": "f"}},
				"finalizers":        []any{"agents.weftplane.io/cleanup"},
				"deletionTimestamp": "2026-11-24T00:00:00Z", "deletionGracePeriodSeconds": int64(0),
				"annotations": map[string]any{
					"kubectl.kubernetes.io/last-applied-configuration": "{}",
					"keep.me": "yes",
				},
			},
			"spec":   map[string]any{"digest": "sha256:abc"},
			"status": map[string]any{"observedGeneration": int64(3), "conditions": []any{map[string]any{"type": "Ready"}}}},
	}
	src := Source{Generation: 1, Namespace: "team-a", Name: "sre", Digest: "sha256:abc"}
	manifest, dgst, err := Compose(srcSet, src, Target{Cluster: "c1"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	meta := parsed[0]["metadata"].(map[string]any)
	for _, k := range []string{"managedFields", "resourceVersion", "uid", "creationTimestamp", "generation", "ownerReferences", "finalizers", "deletionTimestamp", "deletionGracePeriodSeconds"} {
		if _, dirty := meta[k]; dirty {
			t.Fatalf("composed CR carries server-populated %s", k)
		}
	}
	if _, dirty := parsed[0]["status"]; dirty {
		t.Fatal("composed CR carries source-cluster status")
	}
	if _, ok := parsed[0]["spec"]; !ok {
		t.Fatal("strip must not touch spec")
	}
	ann := meta["annotations"].(map[string]any)
	if _, dirty := ann["kubectl.kubernetes.io/last-applied-configuration"]; dirty {
		t.Fatal("last-applied-configuration survived compose")
	}
	if ann["keep.me"] != "yes" {
		t.Fatal("legitimate annotations must survive")
	}
	if redgst, _ := render.DigestSet(parsed); redgst != dgst {
		t.Fatal("digest-set must cover the sanitized set")
	}
}

// Annotations holding ONLY server bookkeeping vanish with the map — an empty
// annotations key on the delivered manifest is noise the apply does not need.
func TestComposeDropsEmptyAnnotations(t *testing.T) {
	srcSet := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{
				"namespace": "team-a", "name": "sre",
				"annotations": map[string]any{"kubectl.kubernetes.io/last-applied-configuration": "{}"},
			},
			"spec": map[string]any{"digest": "sha256:abc"}},
	}
	src := Source{Generation: 1, Namespace: "team-a", Name: "sre", Digest: "sha256:abc"}
	manifest, _, err := Compose(srcSet, src, Target{Cluster: "c1"}, 1)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := render.ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	meta := parsed[0]["metadata"].(map[string]any)
	// stripServerFields drops the last-applied-only map; StampRevision then
	// recreates annotations with exactly the fleet-revision stamp.
	ann, ok := meta["annotations"].(map[string]any)
	if !ok {
		t.Fatal("revision stamp missing")
	}
	if _, dirty := ann["kubectl.kubernetes.io/last-applied-configuration"]; dirty {
		t.Fatal("last-applied-configuration survived compose")
	}
	if len(ann) != 1 {
		t.Fatalf("annotations must carry only the revision stamp: %v", ann)
	}
}

func fingerprintFixture() (Source, render.Set) {
	src := Source{
		Generation: 1,
		Namespace:  "team-a",
		Name:       "sre",
		Digest:     "sha256:abc",
		Runtime:    "kagent",
		Values:     map[string]any{"model": "sonnet", "limits": map[string]any{"cpu": "1"}},
	}
	srcSet := render.Set{
		{
			"apiVersion": "agents.weftplane.io/v1alpha1",
			"kind":       "AgentRelease",
			"metadata": map[string]any{
				"namespace": "team-a", "name": "sre", "resourceVersion": "1", "uid": "r-1",
				"annotations": map[string]any{
					"kubectl.kubernetes.io/last-applied-configuration": "{}",
					"weftplane.io/workspace":                           "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa",
				},
			},
			"spec":   map[string]any{"artifact": map[string]any{"digest": "sha256:abc"}, "values": map[string]any{"model": "sonnet"}},
			"status": map[string]any{"observedGeneration": int64(1)},
		},
		{
			"apiVersion": "agents.weftplane.io/v1alpha1",
			"kind":       "AgentDefinition",
			"metadata":   map[string]any{"namespace": "team-a", "name": "def-a", "resourceVersion": "2"},
			"spec":       map[string]any{"prompt": "v1"},
		},
	}
	return src, srcSet
}

func TestSourceFingerprintStripsServerFieldsAndDetectsChanges(t *testing.T) {
	src, set := fingerprintFixture()
	base, err := SourceFingerprint(src, set)
	if err != nil {
		t.Fatal(err)
	}
	if base == "" {
		t.Fatal("empty fingerprint")
	}

	// Server-populated fields and CR order must not change the fingerprint.
	ephemeralSrc, ephemeralSet := fingerprintFixture()
	rel := ephemeralSet[0]
	relMeta := rel["metadata"].(map[string]any)
	relMeta["resourceVersion"] = "99"
	relMeta["uid"] = "r-9"
	relMeta["generation"] = int64(7)
	relMeta["creationTimestamp"] = "2026-12-01T00:00:00Z"
	relMeta["managedFields"] = []any{map[string]any{"manager": "fleet"}}
	relMeta["ownerReferences"] = []any{map[string]any{"kind": "AgentFleet", "name": "f"}}
	relMeta["finalizers"] = []any{"agents.weftplane.io/cleanup"}
	relMeta["deletionTimestamp"] = "2026-12-02T00:00:00Z"
	relMeta["annotations"].(map[string]any)["kubectl.kubernetes.io/last-applied-configuration"] = `{"changed":true}`
	rel["status"] = map[string]any{"observedGeneration": int64(9)}
	ephemeralSet[1]["metadata"].(map[string]any)["resourceVersion"] = "8"
	ephemeralSet[0], ephemeralSet[1] = ephemeralSet[1], ephemeralSet[0]
	got, err := SourceFingerprint(ephemeralSrc, ephemeralSet)
	if err != nil {
		t.Fatal(err)
	}
	if got != base {
		t.Fatalf("ephemeral fields/order changed fingerprint: %s vs %s", got, base)
	}

	cases := []struct {
		name   string
		mutate func(*Source, render.Set)
	}{
		{"namespace", func(s *Source, _ render.Set) { s.Namespace = "team-b" }},
		{"name", func(s *Source, _ render.Set) { s.Name = "other" }},
		{"digest", func(s *Source, _ render.Set) { s.Digest = "sha256:def" }},
		{"runtime", func(s *Source, _ render.Set) { s.Runtime = "other" }},
		{"values", func(s *Source, _ render.Set) { s.Values["model"] = "opus" }},
		{"referent", func(_ *Source, set render.Set) { set[1]["spec"].(map[string]any)["prompt"] = "v2" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ss := fingerprintFixture()
			tc.mutate(&s, ss)
			changed, err := SourceFingerprint(s, ss)
			if err != nil {
				t.Fatal(err)
			}
			if changed == base {
				t.Fatalf("%s change did not change fingerprint", tc.name)
			}
		})
	}
}

func TestRefreshTargetsPreservesMembershipAndRefreshesValues(t *testing.T) {
	targets := []Target{
		{Cluster: "beta", Values: map[string]any{"old": true}},
		{Cluster: "alpha", Values: map[string]any{"old": true}},
	}
	src := Source{Values: map[string]any{
		"model":  "new",
		"limits": map[string]any{"cpu": "1", "memory": "1Gi"},
	}}
	overrides := []Override{{ClusterName: "alpha", Values: map[string]any{"limits": map[string]any{"cpu": "2"}}}}
	got := RefreshTargets(targets, src, overrides)
	if len(got) != 2 || got[0].Cluster != "beta" || got[1].Cluster != "alpha" {
		t.Fatalf("membership/order changed: %+v", got)
	}
	if _, stale := got[0].Values["old"]; stale {
		t.Fatalf("beta kept stale target value: %v", got[0].Values)
	}
	if got[0].Values["model"] != "new" {
		t.Fatalf("beta did not receive refreshed source values: %v", got[0].Values)
	}
	if lim := got[0].Values["limits"].(map[string]any); lim["cpu"] != "1" || lim["memory"] != "1Gi" {
		t.Fatalf("beta source values wrong: %v", lim)
	}
	if lim := got[1].Values["limits"].(map[string]any); lim["cpu"] != "2" || lim["memory"] != "1Gi" {
		t.Fatalf("alpha override merge wrong: %v", lim)
	}
	if targets[0].Values["old"] != true {
		t.Fatal("RefreshTargets mutated the input targets")
	}
}
