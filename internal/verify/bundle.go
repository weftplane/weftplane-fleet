package verify

import (
	"crypto"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Roots bundles the operator-configured trust anchors (§7.1): a Fulcio root
// pool, Rekor log public keys, and self-hosted verification keys (air-gapped
// mode uses the keyring only — no network).
type Roots struct {
	CertPool  *x509.CertPool
	RekorKeys []crypto.PublicKey
	Keyring   []crypto.PublicKey
	// Identity, if set, is a regexp the signing certificate's SANs must
	// match (§7.1 step 2 allowlist).
	Identity *regexp.Regexp
}

// Empty reports whether no trust anchors are configured at all; safe on a
// nil receiver.
func (r *Roots) Empty() bool {
	return r == nil || (r.CertPool == nil && len(r.RekorKeys) == 0 && len(r.Keyring) == 0)
}

// Material is the signature attachment located by the backend adapter
// (§7.1 step 1): sigstore bundles and/or legacy payload+signature pairs
// from a .sig artifact.
type Material struct {
	Bundles    [][]byte
	Payloads   [][]byte
	Signatures [][]byte
}

// Empty reports whether any signature material is present.
func (m *Material) Empty() bool {
	return m == nil || (len(m.Bundles) == 0 && len(m.Payloads) == 0)
}

type rawCert struct {
	RawBytes []byte `json:"rawBytes"`
}

type rawCertChain struct {
	Certificates []rawCert `json:"certificates"`
}

type rawKeyHint struct {
	ID string `json:"id"`
}

type rawInclusionProof struct {
	LogIndex   uint64   `json:"logIndex"`
	RootHash   []byte   `json:"rootHash"`
	TreeSize   uint64   `json:"treeSize"`
	Hashes     [][]byte `json:"hashes"`
	Checkpoint *struct {
		Envelope string `json:"envelope"`
	} `json:"checkpoint"`
}

type tlogEntry struct {
	LogIndex          uint64             `json:"logIndex"`
	CanonicalizedBody []byte             `json:"canonicalizedBody"`
	InclusionProof    *rawInclusionProof `json:"inclusionProof"`
}

type sigstoreBundle struct {
	MediaType            string `json:"mediaType"`
	VerificationMaterial struct {
		X509CertificateChain *rawCertChain `json:"x509CertificateChain"`
		PublicKey            *rawKeyHint   `json:"publicKey"`
		TlogEntries          []tlogEntry   `json:"tlogEntries"`
	} `json:"verificationMaterial"`
	DSSEEnvelope dsselEnvelope `json:"dsseEnvelope"`
}

const simpleSigningPayloadType = "application/vnd.dev.cosign.simplesigning.v1+json"

const bundleMediaType = "application/vnd.dev.sigstore.bundle.v0.3+json"

// bundleMediaTypes are the formats the cosign SDK emits and verifies
// (v0.1-v0.3); the DSSE envelope and verification-material
// fields this verifier consumes are structurally identical across them.
var bundleMediaTypes = map[string]bool{
	"application/vnd.dev.sigstore.bundle.v0.1+json": true,
	"application/vnd.dev.sigstore.bundle.v0.2+json": true,
	bundleMediaType: true,
}

// Verify runs §7.1: any bundle or payload+signature pair that passes
// chain (or keyring), payload-digest, and (when Rekor keys are configured)
// tlog checks yields verified. Material present but failing is untrusted —
// a recorded fact, never silently dropped.
func Verify(m *Material, manifestDigest string, roots *Roots) (status string, details []byte) {
	if m.Empty() {
		return StatusUnsigned, detailJSON(nil)
	}
	if roots.Empty() {
		return StatusUntrusted, detailJSON([]string{"no verification roots configured"})
	}
	var findings []string
	for _, raw := range m.Bundles {
		if st, note := verifyBundle(raw, manifestDigest, roots); st == StatusVerified {
			return StatusVerified, detailJSON([]string{note})
		} else if note != "" {
			findings = append(findings, note)
		}
	}
	for i, payload := range m.Payloads {
		if i >= len(m.Signatures) {
			break
		}
		if !payloadAttests(payload, manifestDigest) {
			findings = append(findings, "signed payload does not attest the manifest digest")
			continue
		}
		for _, key := range roots.Keyring {
			if err := verifySignature(key, m.Signatures[i], PAE(simpleSigningPayloadType, payload)); err == nil {
				return StatusVerified, detailJSON([]string{"operator keyring"})
			}
		}
		findings = append(findings, "payload+signature did not verify against the keyring")
	}
	if len(findings) == 0 {
		findings = []string{"no signature material could be evaluated"}
	}
	return StatusUntrusted, detailJSON(findings)
}

func verifyBundle(raw []byte, manifestDigest string, roots *Roots) (string, string) {
	var bundle sigstoreBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		return StatusUntrusted, "bundle is not valid JSON: " + err.Error()
	}
	if !bundleMediaTypes[bundle.MediaType] {
		return StatusUntrusted, fmt.Sprintf("unsupported bundle mediaType %q", bundle.MediaType)
	}
	if bundle.DSSEEnvelope.PayloadType != simpleSigningPayloadType {
		return StatusUntrusted, fmt.Sprintf("unsupported DSSE payloadType %q", bundle.DSSEEnvelope.PayloadType)
	}
	// The tlog gate runs before any trust decision: when Rekor keys are
	// configured, some entry must carry a valid inclusion proof AND bind
	// this envelope's signature (a stapled entry for a different envelope
	// is not evidence); its integrated time anchors historical chain
	// validation below.
	var tlogAt time.Time
	if len(roots.RekorKeys) > 0 {
		sig, err := envelopeSig(&bundle.DSSEEnvelope)
		if err != nil {
			return StatusUntrusted, "dsse: " + err.Error()
		}
		ts, err := verifyTlog(bundle.VerificationMaterial.TlogEntries, sig, roots)
		if err != nil {
			return StatusUntrusted, "transparency log: " + err.Error()
		}
		tlogAt = ts
	}
	var note string
	var payload []byte
	switch {
	case bundle.VerificationMaterial.X509CertificateChain != nil && len(bundle.VerificationMaterial.X509CertificateChain.Certificates) > 0:
		// Chain validation happens at the bound entry's integrated time
		// (cosign parity for historical bundles): a leaf valid when the
		// log integrated THIS signature verifies even if expired now. The
		// time rides in the canonicalized body the inclusion proof covers,
		// so a fabricated integratedTime cannot rescue an invalid chain.
		at := time.Now()
		if !tlogAt.IsZero() {
			at = tlogAt
		}
		leaf, err := verifyChain(bundle.VerificationMaterial.X509CertificateChain.Certificates, roots, at)
		if err != nil {
			return StatusUntrusted, "certificate chain: " + err.Error()
		}
		payload, err = verifyDSSE(&bundle.DSSEEnvelope, leaf.PublicKey)
		if err != nil {
			return StatusUntrusted, "dsse: " + err.Error()
		}
		note = "chain to configured root"
	case bundle.VerificationMaterial.PublicKey != nil:
		if len(roots.Keyring) == 0 {
			return StatusUntrusted, "bundle carries a key hint but no keyring is configured"
		}
		// Same try-all semantics as the payload+signature path: any
		// keyring key may be the signer (multi-key operators).
		var err error
		for _, key := range roots.Keyring {
			payload, err = verifyDSSE(&bundle.DSSEEnvelope, key)
			if err == nil {
				break
			}
		}
		if err != nil {
			return StatusUntrusted, "dsse: bundle signature did not verify against any keyring key"
		}
		note = "operator keyring"
	default:
		return StatusUntrusted, "bundle has neither a certificate chain nor a key hint"
	}
	if !payloadAttests(payload, manifestDigest) {
		return StatusUntrusted, fmt.Sprintf("signed payload does not attest the manifest digest %s", manifestDigest)
	}
	return StatusVerified, note
}

// verifyChain validates leaf→(intermediates)→configured root at the given
// instant and, when set, the SAN identity allowlist.
func verifyChain(certs []rawCert, roots *Roots, at time.Time) (*x509.Certificate, error) {
	if roots.CertPool == nil {
		return nil, errors.New("no certificate roots configured")
	}
	parsed := make([]*x509.Certificate, 0, len(certs))
	for _, c := range certs {
		cert, err := x509.ParseCertificate(c.RawBytes)
		if err != nil {
			return nil, err
		}
		parsed = append(parsed, cert)
	}
	leaf := parsed[0]
	intermediates := x509.NewCertPool()
	for _, c := range parsed[1:] {
		intermediates.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots.CertPool,
		Intermediates: intermediates,
		CurrentTime:   at,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}); err != nil {
		return nil, err
	}
	if roots.Identity != nil && !identityMatches(leaf, roots.Identity) {
		return nil, fmt.Errorf("signer identity %q does not match the allowlist", identityString(leaf))
	}
	return leaf, nil
}

// envelopeSig decodes the envelope's single signature the same way
// verifyDSSE does (standard, then URL-safe, base64).
func envelopeSig(env *dsselEnvelope) ([]byte, error) {
	if len(env.Signatures) != 1 {
		return nil, fmt.Errorf("bundle DSSE envelopes must carry exactly one signature, got %d", len(env.Signatures))
	}
	sig, err := base64.StdEncoding.DecodeString(env.Signatures[0].Sig)
	if err != nil {
		sig, err = base64.URLEncoding.DecodeString(env.Signatures[0].Sig)
		if err != nil {
			return nil, errors.New("bundle signature is not base64")
		}
	}
	return sig, nil
}

// integratedTime extracts the rekor entry's integrated time from the
// canonicalized body; ok is false when it carries none.
func integratedTime(e tlogEntry) (time.Time, bool) {
	var body struct {
		Spec struct {
			IntegratedTime int64 `json:"integratedTime"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(e.CanonicalizedBody, &body); err == nil && body.Spec.IntegratedTime > 0 {
		return time.Unix(body.Spec.IntegratedTime, 0).UTC(), true
	}
	return time.Time{}, false
}

// entrySignature extracts the signature recorded in a rekor entry's
// canonicalized body (hashedrekord spec.sign.content, base64-decoded by
// encoding/json); ok is false for bodies that do not carry one.
func entrySignature(e tlogEntry) ([]byte, bool) {
	var body struct {
		Kind string `json:"kind"`
		Spec struct {
			Sign struct {
				Content []byte `json:"content"`
			} `json:"sign"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(e.CanonicalizedBody, &body); err != nil || body.Kind != "hashedrekord" {
		return nil, false
	}
	if len(body.Spec.Sign.Content) == 0 {
		return nil, false
	}
	return body.Spec.Sign.Content, true
}

func identityMatches(cert *x509.Certificate, re *regexp.Regexp) bool {
	for _, dns := range cert.DNSNames {
		if re.MatchString(dns) {
			return true
		}
	}
	for _, email := range cert.EmailAddresses {
		if re.MatchString(email) {
			return true
		}
	}
	for _, uri := range cert.URIs {
		if re.MatchString(uri.String()) {
			return true
		}
	}
	return false
}

func identityString(cert *x509.Certificate) string {
	if len(cert.DNSNames) > 0 {
		return cert.DNSNames[0]
	}
	if len(cert.EmailAddresses) > 0 {
		return cert.EmailAddresses[0]
	}
	return cert.Subject.String()
}

// verifyTlog checks the inclusion proofs and requires the validated entry
// to bind sig — the bundle's own DSSE signature (§7.1 step 2): a valid log
// entry for a different envelope proves nothing about this bundle. It
// returns the bound entry's integrated time, zero when the bound entry
// records none (chain validation then falls back to wall-clock). With no
// Rekor keys configured (air-gapped deployments), tlog checking is skipped.
func verifyTlog(entries []tlogEntry, sig []byte, roots *Roots) (time.Time, error) {
	if len(roots.RekorKeys) == 0 {
		return time.Time{}, nil
	}
	if len(entries) == 0 {
		return time.Time{}, errors.New("no transparency log entries and Rekor keys are configured")
	}
	for _, e := range entries {
		if e.InclusionProof == nil || e.InclusionProof.Checkpoint == nil {
			continue
		}
		size, root, err := verifyCheckpoint(e.InclusionProof.Checkpoint.Envelope, roots.RekorKeys)
		if err != nil {
			return time.Time{}, err
		}
		computed, err := verifyInclusion(leafHash(e.CanonicalizedBody), e.InclusionProof.LogIndex, e.InclusionProof.TreeSize, e.InclusionProof.Hashes)
		if err != nil {
			return time.Time{}, err
		}
		if size < e.InclusionProof.TreeSize {
			return time.Time{}, errors.New("checkpoint tree size predates the proof")
		}
		if !equalBytes(computed, root) {
			return time.Time{}, errors.New("inclusion proof root does not match the checkpoint")
		}
		// The proof binds the body; the body must carry this bundle's
		// signature — otherwise the entry says nothing about this
		// envelope, so keep looking.
		if bodySig, ok := entrySignature(e); !ok || !equalBytes(bodySig, sig) {
			continue
		}
		ts, _ := integratedTime(e)
		return ts, nil
	}
	return time.Time{}, errors.New("no tlog entry binds this bundle's signature")
}

// payloadAttests checks §7.1 step 3: the signed simple-signing payload must
// carry critical.image.docker-manifest-digest equal to the manifest digest.
func payloadAttests(payload []byte, manifestDigest string) bool {
	var ss struct {
		Critical struct {
			Image struct {
				DockerManifestDigest string `json:"docker-manifest-digest"`
			} `json:"image"`
		} `json:"critical"`
	}
	if err := json.Unmarshal(payload, &ss); err != nil {
		return false
	}
	return manifestDigest != "" && ss.Critical.Image.DockerManifestDigest == manifestDigest
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func detailJSON(findings []string) []byte {
	out, _ := json.Marshal(map[string]any{
		"checked_at": time.Now().UTC().Format(time.RFC3339),
		"findings":   findings,
	})
	return out
}
