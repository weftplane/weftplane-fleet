package agent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/fleetctl"
	"github.com/weftplane/weftplane-fleet/internal/render"
	"github.com/weftplane/weftplane-fleet/internal/verify"
)

// fixtureCluster/fixtureRevision pin the committed test vector's binding
// (docs/signature-ref-contract.md §7: one bundle verifies under BOTH the
// vendored verifier and the registry's bundle.Verify).
const (
	fixtureCluster  = "t2"
	fixtureRevision = uint64(7)
	fixtureIdentity = "fleet/wp-e2e/wp-fleet-e2e"
)

// fixtureSet rebuilds the fixture CR set and its digest-set. Any drift in
// render's canonicalization changes the digest-set and fails the fixture
// pins — that failure is the drift alarm, not a bug here.
func fixtureSet(t *testing.T) (render.Set, string) {
	t.Helper()
	set := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "wp-e2e", "name": "wp-fleet-e2e"},
			"spec": map[string]any{
				"artifact": map[string]any{
					"digest":     "sha256:297067b77774e9917a054dabcf24e4818a62c7cc9220c3e059bcdf76250534d5",
					"repository": "weftplane-oci.weftplane.svc.cluster.local/acme/weftplane/agent/hello-sre",
					"version":    "hello-sre-e2e",
				},
			}},
	}
	for i := range set {
		if err := set[i].StampRevision(fixtureRevision); err != nil {
			t.Fatal(err)
		}
	}
	dgst, err := render.DigestSet(set)
	if err != nil {
		t.Fatal(err)
	}
	return set, dgst
}

// fixtureSigningString rebuilds the §2 canonical string from typed values.
func fixtureSigningString(dgst string) string {
	var sb strings.Builder
	sb.WriteString(dgst)
	sb.WriteByte('\n')
	sb.WriteString(strconv.FormatUint(fixtureRevision, 10))
	sb.WriteByte('\n')
	sb.WriteString(fixtureCluster)
	return sb.String()
}

func writeTempKey(t *testing.T, pemBytes []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "trust.pem")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// testSigningKey writes a fresh PKCS8 ed25519 private key (the provisioned
// secret's shape) and returns the signer plus its PKIX public key path.
func testSigningKey(t *testing.T) (*fleetctl.Signer, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := writeTempKey(t, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	signer, err := fleetctl.NewSigner(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubPath := writeTempKey(t, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	return signer, pubPath
}

// pinnedVerifier builds a DigestVerifier enforcing the given public keys.
func pinnedVerifier(t *testing.T, pubPaths ...string) *DigestVerifier {
	t.Helper()
	v, err := NewDigestVerifier(pubPaths)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The MED-1 close end-to-end: a bundle produced by the real fleet signer
// over the exact wire digest-set applies; the ack advances.
func TestSignatureVerifiedApplies(t *testing.T) {
	crs, dgst := fixtureSet(t)
	manifest, err := render.Manifest(crs)
	if err != nil {
		t.Fatal(err)
	}
	signer, pubPath := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	ap := &recordingApplier{}
	res := HandleDesiredState(context.Background(), fixtureCluster,
		&controlstreamv1.DesiredState{Revision: fixtureRevision, Cluster: fixtureCluster, DigestSet: dgst, ManifestSet: manifest, SignatureRef: sigRef},
		&State{}, NewMemStore(), ap, pinnedVerifier(t, pubPath))
	if !res.Applied || res.Ack.Outcome != envelope.OutcomeApplied {
		t.Fatalf("outcome = %q applied=%v violation=%q", res.Ack.Outcome, res.Applied, res.SignatureViolation)
	}
}

// A pinned agent refuses a signatureless delivery: rejected:signature, no
// apply, truthful violation message (§6 fail-closed).
func TestPinnedRootRefusesMissingSignature(t *testing.T) {
	crs, dgst := fixtureSet(t)
	manifest, err := render.Manifest(crs)
	if err != nil {
		t.Fatal(err)
	}
	_, pubPath := testSigningKey(t)
	ap := &recordingApplier{}
	res := HandleDesiredState(context.Background(), fixtureCluster,
		&controlstreamv1.DesiredState{Revision: fixtureRevision, Cluster: fixtureCluster, DigestSet: dgst, ManifestSet: manifest},
		&State{}, NewMemStore(), ap, pinnedVerifier(t, pubPath))
	if res.Ack == nil || res.Ack.Outcome != envelope.OutcomeSignature {
		t.Fatalf("outcome = %v, want rejected:signature", res.Ack)
	}
	if res.SignatureViolation == "" {
		t.Fatal("refusal must carry a truthful violation message")
	}
	if ap.got != nil {
		t.Fatal("refused revision must not apply")
	}
}

// A tampered bundle (one flipped payload byte breaks the signature) is
// refused: the digest binding fails inside the vendored core.
func TestPinnedRootRefusesTamperedBundle(t *testing.T) {
	crs, dgst := fixtureSet(t)
	manifest, err := render.Manifest(crs)
	if err != nil {
		t.Fatal(err)
	}
	signer, pubPath := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(sigRef), &env); err != nil {
		t.Fatal(err)
	}
	dsse := env["dsseEnvelope"].(map[string]any)
	payload, _ := base64.StdEncoding.DecodeString(dsse["payload"].(string))
	payload[0] ^= 0x01
	dsse["payload"] = base64.StdEncoding.EncodeToString(payload)
	tampered, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	ap := &recordingApplier{}
	res := HandleDesiredState(context.Background(), fixtureCluster,
		&controlstreamv1.DesiredState{Revision: fixtureRevision, Cluster: fixtureCluster, DigestSet: dgst, ManifestSet: manifest, SignatureRef: string(tampered)},
		&State{}, NewMemStore(), ap, pinnedVerifier(t, pubPath))
	if res.Ack == nil || res.Ack.Outcome != envelope.OutcomeSignature {
		t.Fatalf("outcome = %v, want rejected:signature", res.Ack)
	}
	if ap.got != nil {
		t.Fatal("tampered bundle must not apply")
	}
}

// A signature bound to a different (cluster, revision) does not verify for
// this one: the §2 no-split rule — the rebuild hashes the typed values.
func TestSignatureBindsClusterAndRevision(t *testing.T) {
	_, dgst := fixtureSet(t)
	signer, pubPath := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, "other-cluster", fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	v := pinnedVerifier(t, pubPath)
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err == nil {
		t.Fatal("a signature over another cluster must not verify")
	}
	sigRef, err = signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision+1, dgst)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err == nil {
		t.Fatal("a signature over another revision must not verify")
	}
}

// R3 observe mode: no root pinned — signature-bearing deliveries pass with
// a WARN, signatureless deliveries stay silent (legacy behavior).
func TestObserveModePasses(t *testing.T) {
	_, dgst := fixtureSet(t)
	signer, _ := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewDigestVerifier(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err != nil {
		t.Fatalf("observe mode must pass signature-bearing deliveries: %v", err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, ""); err != nil {
		t.Fatalf("observe mode must pass signatureless deliveries: %v", err)
	}
}

// Strict-always flip (signature-ref-contract §6): strict + unpinned refuses
// every delivery; pinned strict is identical to pinned.
func TestStrictUnpinnedRefuses(t *testing.T) {
	_, dgst := fixtureSet(t)
	signer, pubPath := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewDigestVerifierMode(nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err == nil {
		t.Fatal("strict unpinned must refuse signature-bearing deliveries")
	}
	if err := v.verifySignature(dgst, fixtureRevision+1, fixtureCluster, ""); err == nil {
		t.Fatal("strict unpinned must refuse signatureless deliveries")
	}
	pinned := pinnedVerifier(t, pubPath)
	if err := pinned.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err != nil {
		t.Fatalf("pinned verifier must still verify: %v", err)
	}
}

// §5 memoize: the outcome is cached per (cluster, revision, digestSet) — a
// re-check with a DIFFERENT signatureRef for the same binding is a cache
// hit, while any new binding re-verifies.
func TestSignatureMemoPerBinding(t *testing.T) {
	_, dgst := fixtureSet(t)
	signer, pubPath := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	v := pinnedVerifier(t, pubPath)
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err != nil {
		t.Fatal(err)
	}
	// Same binding, garbage signature: memo hit (the binding already
	// verified once — the cache is the §5 redelivery/double-call path).
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, "not-a-bundle"); err != nil {
		t.Fatalf("memo hit expected, got %v", err)
	}
	// A different revision is a different binding: fresh verify fails.
	if err := v.verifySignature(dgst, fixtureRevision+1, fixtureCluster, "not-a-bundle"); err == nil {
		t.Fatal("new binding must re-verify")
	}
}

// checkPayloadType rejects a bundle whose signed payload is not a fleet
// digest-set attestation (cross-protocol replay guard, §2 critical.type).
func TestCheckPayloadTypeRejectsForeignType(t *testing.T) {
	crs, dgst := fixtureSet(t)
	_ = crs
	signer, _ := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkPayloadType([]byte(sigRef)); err != nil {
		t.Fatalf("fleet-digest-set payload must pass: %v", err)
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(sigRef), &env); err != nil {
		t.Fatal(err)
	}
	dsse := env["dsseEnvelope"].(map[string]any)
	payload, _ := base64.StdEncoding.DecodeString(dsse["payload"].(string))
	var ss map[string]any
	if err := json.Unmarshal(payload, &ss); err != nil {
		t.Fatal(err)
	}
	ss["critical"].(map[string]any)["type"] = "https://evil.example/other/v1"
	payload, err = json.Marshal(ss)
	if err != nil {
		t.Fatal(err)
	}
	dsse["payload"] = base64.StdEncoding.EncodeToString(payload)
	foreign, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkPayloadType(foreign); err == nil {
		t.Fatal("a foreign critical.type must be refused")
	}
}

// LoadTrustRoot: unpinned observe mode; dual-key rotation overlap; hard
// failure on any configured-but-unloadable path (never a silent partial
// keyring).
func TestLoadTrustRoot(t *testing.T) {
	if _, err := LoadTrustRoot(nil); err != nil {
		t.Fatalf("no paths = observe mode: %v", err)
	}
	_, pubPath := testSigningKey(t)
	tr, err := LoadTrustRoot([]string{pubPath})
	if err != nil || !tr.pinned || len(tr.keys) != 1 {
		t.Fatalf("pinned single key: %+v err=%v", tr, err)
	}
	// Rotation: a second (garbage-but-valid-PEM) key loads alongside.
	_, pub2 := testSigningKey(t)
	tr, err = LoadTrustRoot([]string{pubPath, pub2})
	if err != nil || len(tr.keys) != 2 {
		t.Fatalf("dual-key overlap: %d keys err=%v", len(tr.keys), err)
	}
	if _, err := LoadTrustRoot([]string{filepath.Join(t.TempDir(), "missing.pem")}); err == nil {
		t.Fatal("missing pinned path must fail closed")
	}
	garbage := writeTempKey(t, []byte("not a pem"))
	if _, err := LoadTrustRoot([]string{garbage}); err == nil {
		t.Fatal("non-PEM pinned path must fail closed")
	}
	garbageKey := writeTempKey(t, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("junk")}))
	if _, err := LoadTrustRoot([]string{garbageKey}); err == nil {
		t.Fatal("unparseable pinned key must fail closed")
	}
}

// §7 cross-verifier fixture: the committed bundle verifies under the
// vendored core (raw verify.Verify call — the registry bundle.Verify
// contract on identical bytes) AND through the full DigestVerifier path,
// against a trust root derived independently of the signing key. The
// digest-set is re-derived from the fixture manifest, so any render
// canonicalization drift fails here first.
func TestCrossVerifierFixture(t *testing.T) {
	crs, dgst := fixtureSet(t)
	bundle, err := os.ReadFile(filepath.Join("testdata", "fleet-digest-set-bundle.json"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(fixtureSigningString(dgst)))
	manifestDigest := "sha256:" + hex.EncodeToString(sum[:])

	pubPath := filepath.Join("testdata", "fixture-public-key.pem")
	tr, err := LoadTrustRoot([]string{pubPath})
	if err != nil {
		t.Fatal(err)
	}
	status, details := verify.Verify(&verify.Material{Bundles: [][]byte{bundle}},
		manifestDigest, &verify.Roots{Keyring: tr.keys})
	if status != verify.StatusVerified {
		t.Fatalf("vendored core status = %s (%s)", status, details)
	}

	v, err := NewDigestVerifier([]string{pubPath})
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := render.Manifest(crs)
	if err != nil {
		t.Fatal(err)
	}
	ap := &recordingApplier{}
	res := HandleDesiredState(context.Background(), fixtureCluster,
		&controlstreamv1.DesiredState{Revision: fixtureRevision, Cluster: fixtureCluster, DigestSet: dgst, ManifestSet: manifest, SignatureRef: string(bundle)},
		&State{}, NewMemStore(), ap, v)
	if !res.Applied {
		t.Fatalf("fixture must apply through the verifier: %+v", res)
	}
}

// TestRegenerateCrossVerifierFixture regenerates the committed vector;
// run with FLEET_REGEN_FIXTURE=1 (uses testdata/fixture-signing-key.pem —
// a test-only key, safe to commit).
func TestRegenerateCrossVerifierFixture(t *testing.T) {
	if os.Getenv("FLEET_REGEN_FIXTURE") == "" {
		t.Skip("set FLEET_REGEN_FIXTURE=1 to regenerate testdata/fleet-digest-set-bundle.json")
	}
	_, dgst := fixtureSet(t)
	signer, err := fleetctl.NewSigner(filepath.Join("testdata", "fixture-signing-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("testdata", "fleet-digest-set-bundle.json"), []byte(sigRef), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Dispatch-level §6 pin: a signature refusal is reported on the violation
// channel (SignatureUnverified condition) AND acked rejected:signature —
// without dropping the stream (the window slot frees, the hub re-ships
// after a fix).
func TestDispatchSignatureRefusalReportsAndAcks(t *testing.T) {
	crs, dgst := fixtureSet(t)
	manifest, err := render.Manifest(crs)
	if err != nil {
		t.Fatal(err)
	}
	_, pubPath := testSigningKey(t)
	verifier, err := NewDigestVerifier([]string{pubPath})
	if err != nil {
		t.Fatal(err)
	}
	s := &Streamer{
		cfg:      Config{AgentVersion: "test", ManagedNamespacePrefix: "wp-"},
		cluster:  fixtureCluster,
		state:    &State{},
		store:    NewMemStore(),
		applier:  &recordingApplier{},
		verifier: verifier,
		chunks:   NewChunkAssembler(),
	}
	conn := &recordingConn{}
	frame := &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: fixtureRevision, Cluster: fixtureCluster, DigestSet: dgst, ManifestSet: manifest,
		}},
	}
	frame.Envelope = structFromMap(envelope.Build(envelope.TypeDesiredState, envelope.SourceForCluster(fixtureCluster), ""))
	if err := s.dispatch(context.Background(), conn, frame); err != nil {
		t.Fatalf("refusal must not drop the stream: %v", err)
	}
	var sawViolation, sawAck bool
	for _, f := range conn.frames {
		if st := f.GetStatus(); st != nil {
			for _, c := range st.Conditions {
				if c.Type == "Violation" && c.Reason == "SignatureUnverified" {
					sawViolation = true
				}
			}
		}
		if a := f.GetAck(); a != nil && a.Outcome == envelope.OutcomeSignature {
			sawAck = true
		}
	}
	if !sawViolation || !sawAck {
		t.Fatalf("want SignatureUnverified violation + rejected:signature ack, got violation=%v ack=%v", sawViolation, sawAck)
	}
}

// The observe-mode WARN fires on signature-bearing deliveries only.
func TestObserveModeWarnsOnSignatureBearing(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	_, dgst := fixtureSet(t)
	signer, _ := testSigningKey(t)
	sigRef, err := signer.Sign(fixtureIdentity, fixtureCluster, fixtureRevision, dgst)
	if err != nil {
		t.Fatal(err)
	}
	v, err := NewDigestVerifier(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, sigRef); err != nil {
		t.Fatal(err)
	}
	if err := v.verifySignature(dgst, fixtureRevision, fixtureCluster, ""); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "observe mode") {
		t.Fatalf("want the observe-mode WARN, got %q", buf.String())
	}
	if n := strings.Count(buf.String(), "observe mode"); n != 1 {
		t.Fatalf("signatureless delivery must stay silent, got %d warns", n)
	}
}
