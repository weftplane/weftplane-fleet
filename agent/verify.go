package agent

// The signature-ref close (docs/signature-ref-contract.md): cosign verification of
// the fleet digest-set at the apply path, keyed by
// DesiredState.signature_ref, against the chart-pinned trust root. The
// verify core is the registry's live-proven implementation vendored
// verbatim from the registry — a byte-identical
// copy, keyring mode only, no Rekor/tlog/network (air-gapped mode). A committed
// test-vector bundle (verify_test.go) verifies under BOTH this copy and the
// registry's bundle.Verify, making drift visible.

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/weftplane/weftplane-fleet/internal/render"
	"github.com/weftplane/weftplane-fleet/internal/verify"
)

// fleetDigestSetType is the critical.type the fleet signer emits (§2); the
// verifier refuses bundles attesting any other payload type.
const fleetDigestSetType = "https://weftplane.io/fleet-digest-set/v1"

// TrustRoot is the pinned verification keyring: the chart's
// primary + secondary public keys (30-day rotation overlap — a signature
// under either key verifies). File-loaded, never hub-delivered: the hub
// channel is the attack surface (same posture as the pinned CA, NEW-2).
type TrustRoot struct {
	pinned bool               // a root was configured at boot
	keys   []crypto.PublicKey // valid parsed keys (verifySignature's algorithm set)
}

// LoadTrustRoot parses each path as a standalone PEM PUBLIC KEY (PKIX).
// No paths = no root pinned (R3 observe mode). Any configured path that
// fails to read or parse is a hard error — a pinned agent must never run
// with a partial or empty keyring (rotation would weaken silently), so it
// fails closed at boot instead.
func LoadTrustRoot(paths []string) (*TrustRoot, error) {
	if len(paths) == 0 {
		return &TrustRoot{}, nil
	}
	t := &TrustRoot{pinned: true}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("trust root %s: %w", p, err)
		}
		block, _ := pem.Decode(raw)
		if block == nil {
			return nil, fmt.Errorf("trust root %s: no PEM block", p)
		}
		key, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("trust root %s: %w", p, err)
		}
		switch key.(type) {
		case ed25519.PublicKey, *ecdsa.PublicKey, *rsa.PublicKey:
		default:
			return nil, fmt.Errorf("trust root %s: unsupported key type %T", p, key)
		}
		t.keys = append(t.keys, key)
	}
	return t, nil
}

// sigMemoKey identities one signature check: the memo is per (cluster,
// revision, digestSet) — hub redeliveries and the pre/post-apply
// double-call hit the cache (§5). The digestSet rides as its hash so the
// key stays bounded.
type sigMemoKey struct {
	cluster       string
	revision      uint64
	digestSetHash [sha256.Size]byte
}

// DigestVerifier is the verification layer: recompute the canonical
// digest-set over the parsed CR set (tamper detection) and — when
// a trust root is pinned — verify the fleet signature_ref over the
// canonical signing string rebuilt from the three typed wire values (§2
// no-split rule). Fail-closed: a pinned agent refuses signatureless or
// unverifiable deliveries (R3 enforce-when-pinned); an unpinned agent
// observes and warns on signature-bearing deliveries.
type DigestVerifier struct {
	trust  *TrustRoot
	strict bool // strict-always flip: unpinned refuses deliveries instead of observing
	mu     sync.Mutex
	memo   map[sigMemoKey]error
}

// NewDigestVerifier loads the pinned trust root; nil/empty signerPaths is
// the unpinned observe mode.
func NewDigestVerifier(signerPaths []string) (*DigestVerifier, error) {
	return NewDigestVerifierMode(signerPaths, false)
}

// NewDigestVerifierMode is NewDigestVerifier with the strict-always values
// flip (signature-ref-contract §6): strict + unpinned refuses every delivery
// instead of observing, since no signature can verify without a pinned root.
func NewDigestVerifierMode(signerPaths []string, strict bool) (*DigestVerifier, error) {
	trust, err := LoadTrustRoot(signerPaths)
	if err != nil {
		return nil, err
	}
	return &DigestVerifier{trust: trust, strict: strict, memo: map[sigMemoKey]error{}}, nil
}

// Verify guards one apply (F-fleet-3 steps 3–4): digest-set recompute over
// the (pre- or post-apply) CR set, plus the signature layer keyed by the
// delivery's signature_ref. The signature outcome is memoized per
// (cluster, revision, digestSet) — the applied-set re-check after a
// successful apply is a cache hit by construction (§5).
func (v *DigestVerifier) Verify(digestSet string, revision uint64, cluster, signatureRef string, crs render.Set) error {
	if err := v.VerifySet(digestSet, crs); err != nil {
		return err
	}
	return v.verifySignature(digestSet, revision, cluster, signatureRef)
}

// VerifySet recomputes the canonical digest-set over the parsed set and
// compares (tamper detection).
func (v *DigestVerifier) VerifySet(digestSet string, crs render.Set) error {
	got, err := render.DigestSet(crs)
	if err != nil {
		return fmt.Errorf("digest-set recompute: %w", err)
	}
	if got != digestSet {
		return fmt.Errorf("digest-set mismatch: applied %q != signed %q", got, digestSet)
	}
	return nil
}

func (v *DigestVerifier) verifySignature(digestSet string, revision uint64, cluster, signatureRef string) error {
	key := sigMemoKey{cluster: cluster, revision: revision, digestSetHash: sha256.Sum256([]byte(digestSet))}
	v.mu.Lock()
	cached, ok := v.memo[key]
	v.mu.Unlock()
	if ok {
		return cached
	}
	err := v.verifySignatureUncached(digestSet, revision, cluster, signatureRef)
	v.mu.Lock()
	v.memo[key] = err
	v.mu.Unlock()
	return err
}

func (v *DigestVerifier) verifySignatureUncached(digestSet string, revision uint64, cluster, signatureRef string) error {
	if !v.trust.pinned {
		if v.strict {
			return errors.New("no trust root pinned while strict signature enforcement is enabled")
		}
		if signatureRef != "" {
			slog.Warn("signature_ref on delivery but no trust root pinned — observe mode (R3 enforce-when-pinned)",
				"cluster", cluster, "revision", revision)
		}
		return nil
	}
	if len(v.trust.keys) == 0 {
		return errors.New("trust root pinned but no keys loaded")
	}
	if signatureRef == "" {
		return errors.New("no signature_ref on the delivery while a trust root is pinned")
	}
	// §2 no-split rule: rebuild the signing string from the three typed
	// values — the wire digestSet, the wire revision, the registered
	// cluster identity — and hash the rebuild. Nothing parses the
	// concatenation, so any byte-shift between fields fails the hash.
	var sb strings.Builder
	sb.WriteString(digestSet)
	sb.WriteByte('\n')
	sb.WriteString(strconv.FormatUint(revision, 10))
	sb.WriteByte('\n')
	sb.WriteString(cluster)
	sum := sha256.Sum256([]byte(sb.String()))
	manifestDigest := "sha256:" + hex.EncodeToString(sum[:])

	status, _ := verify.Verify(&verify.Material{Bundles: [][]byte{[]byte(signatureRef)}},
		manifestDigest, &verify.Roots{Keyring: v.trust.keys})
	if status != verify.StatusVerified {
		return fmt.Errorf("signature_ref did not verify against the pinned trust root (status %s)", status)
	}
	return checkPayloadType([]byte(signatureRef))
}

// checkPayloadType pins the signed payload to the fleet-digest-set
// critical.type: the digest binding proves the signature covers the signing
// string; this proves the signed payload is a fleet digest-set attestation
// (cross-protocol replay guard). critical.identity is informational (§2).
func checkPayloadType(bundle []byte) error {
	var env struct {
		DSSEEnvelope struct {
			Payload string `json:"payload"`
		} `json:"dsseEnvelope"`
	}
	if err := json.Unmarshal(bundle, &env); err != nil {
		return fmt.Errorf("signature_ref is not a sigstore bundle: %w", err)
	}
	payload, err := base64.StdEncoding.DecodeString(env.DSSEEnvelope.Payload)
	if err != nil {
		payload, err = base64.URLEncoding.DecodeString(env.DSSEEnvelope.Payload)
		if err != nil {
			return errors.New("signature_ref payload is not base64")
		}
	}
	var ss struct {
		Critical struct {
			Type string `json:"type"`
		} `json:"critical"`
	}
	if err := json.Unmarshal(payload, &ss); err != nil {
		return fmt.Errorf("signed payload is not simple-signing JSON: %w", err)
	}
	if ss.Critical.Type != fleetDigestSetType {
		return fmt.Errorf("signed payload type %q is not %q", ss.Critical.Type, fleetDigestSetType)
	}
	return nil
}
