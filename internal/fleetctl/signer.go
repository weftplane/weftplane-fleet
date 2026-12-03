package fleetctl

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// The signer implements docs/signature-ref-contract.md: fleet
// signs the canonical signing string — digestSet || 0x0A || revision-ascii
// || 0x0A || cluster — and its sha256 rides the cosign simple-signing
// critical section inside a sigstore bundle v0.3 (DSSE over PAE). The agent
// never parses the concatenation: it rebuilds the string from three typed
// values (wire digestSet, wire revision, its registered cluster identity)
// and compares the critical digest. The payload/PAE/bundle shapes here are
// the exact input shapes of the registry's verifier — the single
// shared byte-tested path; the live signer reference is the cli's
// SignManifest.

const (
	simpleSigningPayloadType = "application/vnd.dev.cosign.simplesigning.v1+json"
	bundleMediaTypeV03       = "application/vnd.dev.sigstore.bundle.v0.3+json"
	// critical.type marks the payload a fleet digest-set attestation, not a
	// container-image signature (contract §2).
	fleetDigestSetType = "https://weftplane.io/fleet-digest-set/v1"
)

// Signer produces the per-ship signature_ref. The key is a volume-mounted
// file path — never a body, never argv (§7.7 argv hygiene). ed25519 is the
// preferred key; ECDSA-P256 and RSA-PKCS1v15 mirror the verifier's accepted
// set so the signer can never emit a signature the verifier refuses.
type Signer struct {
	priv crypto.Signer
}

// NewSigner loads an unencrypted PEM private key (PKCS8/SEC1/PKCS1). The
// fleet key is provisioned unencrypted — cosign-encrypted shapes take a
// passphrase flow fleet does not have and are refused loudly at boot.
func NewSigner(path string) (*Signer, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read signing key: %w", err)
	}
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("signing key %s: no PEM block found", path)
	}
	var k any
	switch block.Type {
	case "PRIVATE KEY":
		k, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		k, err = x509.ParseECPrivateKey(block.Bytes)
	case "RSA PRIVATE KEY":
		k, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	default:
		return nil, fmt.Errorf("signing key %s: unsupported PEM type %q", path, block.Type)
	}
	if err != nil {
		return nil, fmt.Errorf("parse signing key: %w", err)
	}
	priv, ok := k.(crypto.Signer)
	if !ok {
		return nil, fmt.Errorf("signing key %s: key is not usable for signing", path)
	}
	return &Signer{priv: priv}, nil
}

// Sign returns the bundle v0.3 JSON for one ship: sha256 over the canonical
// signing string in critical.image.docker-manifest-digest, the fleet
// identity informational. The digestSet argument is the exact string the
// ship published (the same string VerifySet re-checks at the agent), so any
// byte-shift between signature and payload fails the hash.
func (s *Signer) Sign(identity, cluster string, revision uint64, digestSet string) (string, error) {
	var sb strings.Builder
	sb.WriteString(digestSet)
	sb.WriteByte('\n')
	sb.WriteString(strconv.FormatUint(revision, 10))
	sb.WriteByte('\n')
	sb.WriteString(cluster)
	sum := sha256.Sum256([]byte(sb.String()))
	payload, err := json.Marshal(map[string]any{
		"critical": map[string]any{
			"identity": map[string]string{"docker-reference": identity},
			"image":    map[string]string{"docker-manifest-digest": "sha256:" + hex.EncodeToString(sum[:])},
			"type":     fleetDigestSetType,
		},
		"optional": nil,
	})
	if err != nil {
		return "", err
	}
	sig, err := signMessage(s.priv, dssePAE(simpleSigningPayloadType, payload))
	if err != nil {
		return "", err
	}
	return marshalBundle(payload, sig)
}

// signMessage mirrors verify.Signature: ed25519 signs the message directly,
// ECDSA/RSA sign its SHA-256 digest.
func signMessage(priv crypto.Signer, msg []byte) ([]byte, error) {
	switch k := priv.(type) {
	case ed25519.PrivateKey:
		return ed25519.Sign(k, msg), nil
	case *ecdsa.PrivateKey:
		digest := sha256.Sum256(msg)
		return ecdsa.SignASN1(rand.Reader, k, digest[:])
	case *rsa.PrivateKey:
		digest := sha256.Sum256(msg)
		return rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, digest[:])
	default:
		return nil, fmt.Errorf("unsupported signing key type %T", priv)
	}
}

// dssePAE is the DSSE pre-authentication encoding:
// "DSSEv1" SP LEN(type) SP type SP LEN(payload) SP payload — byte-identical
// to verify.PAE (the agent's vendored copy) and the cli's pae.
func dssePAE(payloadType string, payload []byte) []byte {
	out := []byte("DSSEv1 ")
	out = append(out, strconv.Itoa(len(payloadType))...)
	out = append(out, ' ')
	out = append(out, payloadType...)
	out = append(out, ' ')
	out = append(out, strconv.Itoa(len(payload))...)
	out = append(out, ' ')
	return append(out, payload...)
}

// Bundle v0.3 JSON shapes — exactly what verify.sigstoreBundle parses. The
// public-key hint and DSSE keyid stay EMPTY: the keyring path tries every
// trust-root key and never reads the hint (the canonical form — a
// resolvable hint makes DSSE envelope verifiers drop the signature).
type bundleJSON struct {
	MediaType            string           `json:"mediaType"`
	VerificationMaterial verificationMat  `json:"verificationMaterial"`
	DSSEEnvelope         dsseEnvelopeJSON `json:"dsseEnvelope"`
}

type verificationMat struct {
	PublicKey publicKeyHint `json:"publicKey"`
}

type publicKeyHint struct {
	ID string `json:"id,omitempty"`
}

type dsseEnvelopeJSON struct {
	PayloadType string          `json:"payloadType"`
	Payload     string          `json:"payload"`
	Signatures  []dsseSignature `json:"signatures"`
}

type dsseSignature struct {
	Sig   string `json:"sig"`
	KeyID string `json:"keyid,omitempty"`
}

func marshalBundle(payload, sig []byte) (string, error) {
	b := bundleJSON{
		MediaType: bundleMediaTypeV03,
		VerificationMaterial: verificationMat{
			PublicKey: publicKeyHint{},
		},
		DSSEEnvelope: dsseEnvelopeJSON{
			PayloadType: simpleSigningPayloadType,
			Payload:     base64.StdEncoding.EncodeToString(payload),
			Signatures:  []dsseSignature{{Sig: base64.StdEncoding.EncodeToString(sig)}},
		},
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}
