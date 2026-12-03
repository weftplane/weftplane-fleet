package agent

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testCredential(t *testing.T) (certPEM, keyPEM string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "agent/test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
}

// The issued credential persists 0600 and the restart path
// detects it (§3.4.1) — a restart must reconnect with the persisted cert,
// never re-present the burned one-time bootstrap token.
func TestPersistIssuedAndCredentialReady(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		CertPath:     filepath.Join(dir, "agent", "tls.crt"),
		KeyPath:      filepath.Join(dir, "agent", "tls.key"),
		IssuedCAPath: filepath.Join(dir, "agent", "ca.crt"),
		CAPath:       filepath.Join(dir, "pinned", "ca.crt"),
	}
	if CredentialReady(cfg) {
		t.Fatal("no credential persisted yet")
	}
	if CredentialReady(Config{}) {
		t.Fatal("empty paths must not report ready")
	}
	certPEM, keyPEM := testCredential(t)
	if err := PersistIssued(cfg, certPEM, keyPEM, certPEM); err != nil {
		t.Fatal(err)
	}
	if !CredentialReady(cfg) {
		t.Fatal("persisted credential not detected")
	}
	for _, p := range []string{cfg.CertPath, cfg.KeyPath} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %v, want 0600", p, fi.Mode().Perm())
		}
	}
	exp, err := CertExpiry([]byte(certPEM))
	if err != nil {
		t.Fatal(err)
	}
	if exp <= time.Now().Unix() {
		t.Fatalf("cert expiry %d is not in the future", exp)
	}
	caFi, err := os.Stat(cfg.IssuedCAPath)
	if err != nil {
		t.Fatal(err)
	}
	if caFi.Mode().Perm() != 0o644 {
		t.Fatalf("issued CA mode = %v, want 0644", caFi.Mode().Perm())
	}
	if _, err := os.Stat(cfg.CAPath); !os.IsNotExist(err) {
		t.Fatal("the pinned bundle must never be written (read-only mount)")
	}
}

// A hub-side field swap or truncation must never overwrite a working
// credential — the dial path has no re-bootstrap fallback, so a mismatched
// on-disk pair bricks the agent permanently.
func TestPersistIssuedRefusesInvalidPair(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		CertPath: filepath.Join(dir, "tls.crt"),
		KeyPath:  filepath.Join(dir, "tls.key"),
	}
	goodCert, goodKey := testCredential(t)
	if err := PersistIssued(cfg, goodCert, goodKey, ""); err != nil {
		t.Fatal(err)
	}
	badCert, _ := testCredential(t)

	if err := PersistIssued(cfg, badCert, goodKey+"garbage", ""); err == nil {
		t.Fatal("mismatched/truncated pair must be refused")
	}
	if err := PersistIssued(cfg, "", goodKey, ""); err == nil {
		t.Fatal("missing cert must be refused")
	}
	if err := PersistIssued(cfg, goodCert, "", ""); err == nil {
		t.Fatal("missing key must be refused")
	}
	got, err := os.ReadFile(cfg.CertPath)
	if err != nil || string(got) != goodCert {
		t.Fatalf("working cert overwritten by refusal: %v", err)
	}
	got, err = os.ReadFile(cfg.KeyPath)
	if err != nil || string(got) != goodKey {
		t.Fatalf("working key overwritten by refusal: %v", err)
	}
	if !CredentialReady(cfg) {
		t.Fatal("refusal must leave a usable credential")
	}
}
