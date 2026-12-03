package render

import (
	"strings"
	"testing"
)

func sampleSet() Set {
	return Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "wp-ai", "name": "sre-assistant"},
			"spec":     map[string]any{"digest": "sha256:abc", "runtime": "kagent"}},
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentDefinition",
			"metadata": map[string]any{"namespace": "wp-ai", "name": "sre-def"},
			"spec":     map[string]any{"model": "claude-sonnet-5-5"}},
	}
}

// Determinism: rendering the same set twice yields byte-identical
// manifest_set — GetCurrent's contract (§5.9).
func TestManifestDeterministic(t *testing.T) {
	a, err := Manifest(sampleSet())
	if err != nil {
		t.Fatal(err)
	}
	b, err := Manifest(sampleSet())
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatalf("manifest not deterministic:\n%s\n---\n%s", a, b)
	}
	if !strings.Contains(string(GunzipMust(t, a)), "sre-assistant") {
		t.Fatal("manifest missing release")
	}
}

// Digest-set: SHA-256 over each CR's canonical serialization, sorted by
// GVK+name, joined (design-operator §5.5). Sorting must not depend on input
// order, and any byte change must move the digest.
func TestDigestSetStableAndTamperSensitive(t *testing.T) {
	set := sampleSet()
	d1, err := DigestSet(set)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := DigestSet(sampleSet())
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 {
		t.Fatalf("digest-set unstable: %q vs %q", d1, d2)
	}
	tampered := sampleSet()
	tampered[1]["spec"].(map[string]any)["model"] = "claude-opus-5-5"
	d3, err := DigestSet(tampered)
	if err != nil {
		t.Fatal(err)
	}
	if d3 == d1 {
		t.Fatal("tampered set produced identical digest-set")
	}
	// Input order must not matter: canonical order is by GVK+name.
	rev := sampleSet()
	rev[0], rev[1] = rev[1], rev[0]
	d4, err := DigestSet(rev)
	if err != nil {
		t.Fatal(err)
	}
	if d4 != d1 {
		t.Fatal("digest-set depends on input order")
	}
}

func TestStampRevision(t *testing.T) {
	cr := CR{"apiVersion": "v1", "kind": "X", "metadata": map[string]any{"name": "x"}}
	if err := cr.StampRevision(41); err != nil {
		t.Fatal(err)
	}
	ann := cr["metadata"].(map[string]any)["annotations"].(map[string]any)
	if ann[FleetRevisionAnnotation] != "41" {
		t.Fatalf("annotation = %v", ann[FleetRevisionAnnotation])
	}
	// Stamping twice is idempotent (the agent never strips it, §5.6).
	if err := cr.StampRevision(41); err != nil {
		t.Fatal(err)
	}
	if got := len(cr["metadata"].(map[string]any)["annotations"].(map[string]any)); got != 1 {
		t.Fatalf("annotation map grew: %d", got)
	}
}

func TestParseManifestRoundTrip(t *testing.T) {
	set := sampleSet()
	set.Sort()
	for i := range set {
		if err := set[i].StampRevision(7); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := Manifest(set)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != len(set) {
		t.Fatalf("parsed %d docs, want %d", len(parsed), len(set))
	}
	// Round-trip must re-digest identically: the agent's verification depends
	// on Fleet-render → agent-parse canonical equivalence.
	d1, err := DigestSet(set)
	if err != nil {
		t.Fatal(err)
	}
	d2, err := DigestSet(parsed)
	if err != nil {
		t.Fatal(err)
	}
	if d1 != d2 {
		t.Fatalf("digest-set changed across round trip:\n%s\n---\n%s", d1, d2)
	}
}

func GunzipMust(t *testing.T, b []byte) []byte {
	t.Helper()
	out, err := Gunzip(b)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
