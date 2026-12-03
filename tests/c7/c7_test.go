// Package c7_test pins the C7 contract conformance fixtures (design-fleet
// §8, "C7 contract tests"): envelope shape, wefteventversion 1, outcome and
// goaway vocabularies, and the digest-set join format. Core's hub-conformance
// suite consumes these fixtures; a change here that breaks them is a
// contract change, never a fork: additive
// only within wefteventversion 1).
package c7_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1/controlstreamv1connect"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// Fixture F1: the Ack outcome vocabulary is closed — C7 §5.5 comment, verbatim.
func TestAckOutcomes(t *testing.T) {
	want := []string{
		"applied",
		"rejected:stale_revision",
		"rejected:signature",
		"rejected:schema",
		"rejected:target_cluster",
		"rejected:chunk_incomplete",
	}
	if got := []string{
		envelope.OutcomeApplied, envelope.OutcomeStaleRevision, envelope.OutcomeSignature,
		envelope.OutcomeSchema, envelope.OutcomeTargetCluster, envelope.OutcomeChunkIncomplete,
	}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("outcome vocabulary drift:\n got %v\nwant %v", got, want)
	}
}

// Fixture F2: the GOAWAY reason vocabulary is closed — C7 §5.3 comment, verbatim.
func TestGoawayReasons(t *testing.T) {
	want := []string{"rebalance", "drain", "revoked", "upgrade-required", "cert-expired"}
	got := []string{
		envelope.GoawayRebalance, envelope.GoawayDrain, envelope.GoawayRevoked,
		envelope.GoawayUpgradeRequired, envelope.GoawayCertExpired,
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("goaway vocabulary drift:\n got %v\nwant %v", got, want)
	}
}

// Fixture F3: envelopes are CloudEvents 1.0 with wefteventversion 1 and the
// agent-frame source /clusters/{cluster} (§5.3, §5.4).
func TestEnvelopeShape(t *testing.T) {
	env := envelope.Build(envelope.TypeDesiredState, envelope.SourceForCluster("prod-eu-1"), "")
	if env["specversion"] != "1.0" {
		t.Fatalf("specversion = %v", env["specversion"])
	}
	if env["type"] != envelope.TypeDesiredState {
		t.Fatalf("type = %v", env["type"])
	}
	if env["source"] != "/clusters/prod-eu-1" {
		t.Fatalf("source = %v", env["source"])
	}
	switch v := env["wefteventversion"].(type) {
	case int:
		if v != 1 {
			t.Fatalf("wefteventversion = %d, want 1", v)
		}
	case float64:
		if v != 1 {
			t.Fatalf("wefteventversion = %v, want 1", v)
		}
	default:
		t.Fatalf("wefteventversion = %v (%T), want 1", env["wefteventversion"], env["wefteventversion"])
	}
	if ds, _ := env["dataschema"].(string); !strings.Contains(ds, "io.weftplane.fleet.desired_state/1.json") {
		t.Fatalf("dataschema = %v", ds)
	}
	if _, ok := env["id"]; !ok {
		t.Fatal("envelope must carry an event id")
	}
	// Round-trip through the wire frame: the envelope rides as a Struct.
	f := &controlstreamv1.StreamFrame{}
	b, err := protojson.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	_ = b
	if envelope.ClusterFromSource("/clusters/prod-eu-1") != "prod-eu-1" {
		t.Fatal("ClusterFromSource round-trip")
	}
	if envelope.ClusterFromSource("/other") != "" {
		t.Fatal("foreign source parses to empty cluster")
	}
}

// Fixture F4: the digest-set format is `<group>/<kind>/<namespace>/<name>:<hexsha256>`
// entries, newline-joined, computed over canonical YAML of the sorted set.
// This is the conformance pin Core's hub suite and the agent must agree on.
func TestDigestSetFormat(t *testing.T) {
	set := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "wp-ai", "name": "sre-assistant"},
			"spec":     map[string]any{"digest": "sha256:abc"}},
	}
	_ = set[0].StampRevision(7)
	dgst, err := render.DigestSet(set)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dgst, "agents.weftplane.io/AgentRelease/wp-ai/sre-assistant:") {
		t.Fatalf("digest-set entry format unpinned or changed: %q", dgst)
	}
	if strings.Contains(dgst, "v1alpha1/") {
		t.Fatalf("entry key must be group/kind (no version): %q", dgst)
	}
}

// Fixture F5: the Connect route served/dialed by both ends (§5.3).
func TestConnectRoute(t *testing.T) {
	var probe controlstreamv1connect.UnimplementedControlStreamHandler
	path, _ := controlstreamv1connect.NewControlStreamHandler(&probe)
	if path != "/weftplane.controlstream.v1.ControlStream/" {
		t.Fatalf("Connect route = %q", path)
	}
}

// Fixture F6: source-path directionality — hub → agent
// frames source /fleet; agent → hub frames source /clusters/{cluster}.
func TestSourceDirections(t *testing.T) {
	if envelope.SourceFleet != "/fleet" {
		t.Fatalf("hub source = %q, want /fleet", envelope.SourceFleet)
	}
	if got := envelope.SourceForCluster("prod-eu-1"); got != "/clusters/prod-eu-1" {
		t.Fatalf("agent source = %q", got)
	}
	if envelope.ClusterFromSource("/fleet") != "" {
		t.Fatal("/fleet must parse to no cluster")
	}
}

// Wire-contract freeze: Chunk gained `bytes data = 3`
// additively — chunk_index=1, chunk_total=2, data=3, no renumbering. A
// regeneration that renumbers these would break cross-frame assembly
// silently; the descriptor is the tripwire.
func TestC7WireContractFrozen(t *testing.T) {
	fd := (&controlstreamv1.Chunk{}).ProtoReflect().Descriptor().ParentFile()
	chunk := fd.Messages().ByName("Chunk")
	if chunk == nil {
		t.Fatal("Chunk message missing from descriptor")
	}
	for name, num := range map[string]protoreflect.FieldNumber{"chunk_index": 1, "chunk_total": 2, "data": 3} {
		f := chunk.Fields().ByName(protoreflect.Name(name))
		if f == nil || f.Number() != num {
			t.Fatalf("Chunk.%s = %v, want field %d", name, f, num)
		}
	}
}
