package fleetctl

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/weftplane/weftplane-fleet/internal/placement"
)

// testKeyPEM writes an unencrypted PKCS8 ed25519 key (the provisioned
// secret's shape) to a temp file and returns its path plus the public key.
func testKeyPEM(t *testing.T) (string, ed25519.PublicKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cosign.key")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, pub
}

// testBundle mirrors verify.sigstoreBundle: the test parses the signer's
// output exactly the way the registry verifier (and the agent's vendored
// copy) does — any shape drift fails here before it can ship.
type testBundle struct {
	MediaType            string `json:"mediaType"`
	VerificationMaterial struct {
		PublicKey struct {
			ID string `json:"id"`
		} `json:"publicKey"`
	} `json:"verificationMaterial"`
	DSSEEnvelope struct {
		PayloadType string `json:"payloadType"`
		Payload     string `json:"payload"`
		Signatures  []struct {
			Sig   string `json:"sig"`
			KeyID string `json:"keyid"`
		} `json:"signatures"`
	} `json:"dsseEnvelope"`
}

type testPayload struct {
	Critical struct {
		Identity struct {
			DockerReference string `json:"docker-reference"`
		} `json:"identity"`
		Image struct {
			DockerManifestDigest string `json:"docker-manifest-digest"`
		} `json:"image"`
		Type string `json:"type"`
	} `json:"critical"`
}

// parseBundle decodes the envelope the way verifyDSSE does and returns the
// raw payload and signature.
func parseBundle(t *testing.T, sigRef string) (testBundle, []byte, []byte) {
	t.Helper()
	var b testBundle
	if err := json.Unmarshal([]byte(sigRef), &b); err != nil {
		t.Fatalf("bundle is not JSON: %v", err)
	}
	payload, err := base64.StdEncoding.DecodeString(b.DSSEEnvelope.Payload)
	if err != nil {
		t.Fatalf("payload is not std base64: %v", err)
	}
	if len(b.DSSEEnvelope.Signatures) != 1 {
		t.Fatalf("bundle must carry exactly one signature, got %d", len(b.DSSEEnvelope.Signatures))
	}
	sig, err := base64.StdEncoding.DecodeString(b.DSSEEnvelope.Signatures[0].Sig)
	if err != nil {
		t.Fatalf("signature is not std base64: %v", err)
	}
	return b, payload, sig
}

var testDigestSet = "/ConfigMap/wp/cm:" + strings.Repeat("ab", 32) + "\n" +
	"agents.weftplane.io/AgentRelease/wp/rel:" + strings.Repeat("cd", 32)

const (
	testRev     = uint64(7)
	testCluster = "t2"
	testIdent   = "fleet/wp/wp-fleet-e2e"
)

// signingString rebuilds the canonical string per docs/signature-ref-contract.md
// §2 — independently of the signer's internals, pinning the exact bytes.
func signingString(digestSet string, rev uint64, cluster string) string {
	return digestSet + "\n" + strconv.FormatUint(rev, 10) + "\n" + cluster
}

func TestSignBundleBytePins(t *testing.T) {
	path, pub := testKeyPEM(t)
	s, err := NewSigner(path)
	if err != nil {
		t.Fatal(err)
	}
	sigRef, err := s.Sign(testIdent, testCluster, testRev, testDigestSet)
	if err != nil {
		t.Fatal(err)
	}
	b, payload, sig := parseBundle(t, sigRef)

	if b.MediaType != bundleMediaTypeV03 {
		t.Fatalf("mediaType = %q", b.MediaType)
	}
	if b.DSSEEnvelope.PayloadType != simpleSigningPayloadType {
		t.Fatalf("payloadType = %q", b.DSSEEnvelope.PayloadType)
	}
	if b.VerificationMaterial.PublicKey.ID != "" || b.DSSEEnvelope.Signatures[0].KeyID != "" {
		t.Fatalf("hint/keyid must stay empty (keyring matches by content), got hint=%q keyid=%q",
			b.VerificationMaterial.PublicKey.ID, b.DSSEEnvelope.Signatures[0].KeyID)
	}
	if !ed25519.Verify(pub, dssePAE(b.DSSEEnvelope.PayloadType, payload), sig) {
		t.Fatal("ed25519 verify over PAE failed")
	}

	var p testPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(signingString(testDigestSet, testRev, testCluster)))
	if got, want := p.Critical.Image.DockerManifestDigest, "sha256:"+hex.EncodeToString(sum[:]); got != want {
		t.Fatalf("critical digest = %q, want %q (canonical signing string drift)", got, want)
	}
	if p.Critical.Type != fleetDigestSetType {
		t.Fatalf("critical.type = %q", p.Critical.Type)
	}
	if p.Critical.Identity.DockerReference != testIdent {
		t.Fatalf("critical.identity.docker-reference = %q", p.Critical.Identity.DockerReference)
	}
}

func TestSignTamperedPAEFails(t *testing.T) {
	path, pub := testKeyPEM(t)
	s, err := NewSigner(path)
	if err != nil {
		t.Fatal(err)
	}
	sigRef, err := s.Sign(testIdent, testCluster, testRev, testDigestSet)
	if err != nil {
		t.Fatal(err)
	}
	b, payload, sig := parseBundle(t, sigRef)
	pae := dssePAE(b.DSSEEnvelope.PayloadType, payload)
	pae[len(pae)-1] ^= 0x01
	if ed25519.Verify(pub, pae, sig) {
		t.Fatal("tampered PAE verified — the pin is not load-bearing")
	}
}

func TestSignRSAKeyRoundTrip(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cosign.key")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := NewSigner(path)
	if err != nil {
		t.Fatal(err)
	}
	sigRef, err := s.Sign(testIdent, testCluster, testRev, testDigestSet)
	if err != nil {
		t.Fatal(err)
	}
	b, payload, sig := parseBundle(t, sigRef)
	digest := sha256.Sum256(dssePAE(b.DSSEEnvelope.PayloadType, payload))
	if err := rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("rsa verify over PAE digest failed: %v", err)
	}
}

func TestNewSignerRejectsBadKeys(t *testing.T) {
	if _, err := NewSigner(filepath.Join(t.TempDir(), "absent.key")); err == nil {
		t.Fatal("missing key file must error")
	}
	garbage := filepath.Join(t.TempDir(), "garbage.key")
	if err := os.WriteFile(garbage, []byte("not a pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSigner(garbage); err == nil {
		t.Fatal("garbage key must error")
	}
	encrypted := filepath.Join(t.TempDir(), "encrypted.key")
	if err := os.WriteFile(encrypted, []byte("-----BEGIN ENCRYPTED COSIGN PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED COSIGN PRIVATE KEY-----\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSigner(encrypted); err == nil {
		t.Fatal("cosign-encrypted key must error (fleet has no passphrase flow)")
	}
}

func TestControllerSignNilWarnsOnce(t *testing.T) {
	c := &Controller{opts: Options{}}
	if got := c.sign("ns/f", testCluster, testRev, testDigestSet); got != "" {
		t.Fatalf("nil signer must ship an empty signature_ref, got %q", got)
	}
	if !c.warnedNoSigner {
		t.Fatal("nil signer must warn")
	}
	if got := c.sign("ns/f", testCluster, testRev, testDigestSet); got != "" {
		t.Fatalf("nil signer must ship an empty signature_ref, got %q", got)
	}
}

func TestControllerSignWithSigner(t *testing.T) {
	path, _ := testKeyPEM(t)
	s, err := NewSigner(path)
	if err != nil {
		t.Fatal(err)
	}
	c := &Controller{opts: Options{Signer: s}}
	sigRef := c.sign("wp/wp-fleet-e2e", testCluster, testRev, testDigestSet)
	if sigRef == "" {
		t.Fatal("signer configured but signature_ref empty")
	}
	var b testBundle
	if err := json.Unmarshal([]byte(sigRef), &b); err != nil || b.MediaType != bundleMediaTypeV03 {
		t.Fatalf("sign() output is not a bundle v0.3: %v %q", err, sigRef)
	}
}

func TestPersistenceSignatureRefRoundTrip(t *testing.T) {
	p, _ := newFakePersist()
	const sigRef = `{"mediaType":"application/vnd.dev.sigstore.bundle.v0.3+json"}`
	p.SaveStoreEntry("t2", entry{revision: testRev, manifest: []byte("m"), digestSet: testDigestSet, signature: sigRef})

	st := NewStore()
	fresh := &Persistence{api: p.api, ns: "wp", name: "fleet-state", store: map[string]persistedEntry{}, runs: map[string]persistedRun{}}
	if err := fresh.Load(context.Background(), placement.NewRegistry(), st); err != nil {
		t.Fatal(err)
	}
	rev, manifest, ds, got, err := st.Current("t2")
	if err != nil {
		t.Fatal(err)
	}
	if rev != testRev || string(manifest) != "m" || ds != testDigestSet {
		t.Fatalf("payload did not round-trip: rev=%d manifest=%q ds=%q", rev, manifest, ds)
	}
	if got != sigRef {
		t.Fatalf("signature_ref did not round-trip: got %q", got)
	}
}
