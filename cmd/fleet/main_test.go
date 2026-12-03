package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The dev allow is gated on the EXACT value "1": absent or any other value
// must stay nil (the controller's DenyAll fail-closed default) so a
// typo'd or leaked env can never open the gate.
func TestPreflightFromEnvGate(t *testing.T) {
	for _, val := range []string{"", "0", "true", "yes", "1 ", " 1", "11"} {
		if pf := preflightFromEnv(func(string) string { return val }); pf != nil {
			t.Fatalf("value %q must stay nil (DenyAll), got %T", val, pf)
		}
	}
	if pf := preflightFromEnv(func(string) string { return "1" }); pf == nil {
		t.Fatal("exact value \"1\" must enable the dev allow")
	}
}

// writeCertPEM mints a minimal self-signed cert so the env loader is pinned
// against real PEM, not fixtures.
func writeCertPEM(t *testing.T, dir, name string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, name+".crt")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if name == "server" {
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		if err := os.WriteFile(filepath.Join(dir, name+".key"), keyPEM, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// The internal listener is plaintext by default OUTSIDE a cluster: all envs
// absent → nil config. In-cluster (KUBERNETES_SERVICE_HOST set) the same
// absence is a hard error — the sa/core channel never serves plaintext. A
// partial cert/key pair is a hard error, never a silent downgrade.
func TestInternalTLSFromEnv(t *testing.T) {
	if cfg, err := internalTLSFromEnv(func(string) string { return "" }); cfg != nil || err != nil {
		t.Fatalf("all-absent must be nil/nil, got %v/%v", cfg, err)
	}
	inCluster := func(k string) string {
		if k == "KUBERNETES_SERVICE_HOST" {
			return "10.96.0.1"
		}
		return ""
	}
	if _, err := internalTLSFromEnv(inCluster); err == nil || !strings.Contains(err.Error(), "in-cluster") {
		t.Fatalf("all-absent in-cluster must name the hard failure, got %v", err)
	}
	partial := func(name, val string) func(string) string {
		return func(k string) string {
			if k == name {
				return val
			}
			return ""
		}
	}
	if _, err := internalTLSFromEnv(partial("FLEET_API_TLS_CERT", "/tmp/x.crt")); err == nil {
		t.Fatal("cert without key must error")
	}
	// A client CA alone is not a listener: name the missing keypair instead
	// of surfacing the wrapped keypair-load ENOENT.
	if _, err := internalTLSFromEnv(partial("FLEET_API_CLIENT_CA", "/tmp/ca.crt")); err == nil || !strings.Contains(err.Error(), "FLEET_API_CLIENT_CA requires") {
		t.Fatalf("CA-only config must name the real problem, got %v", err)
	}
	dir := t.TempDir()
	writeCertPEM(t, dir, "server")
	getenv := func(k string) string {
		switch k {
		case "FLEET_API_TLS_CERT":
			return filepath.Join(dir, "server.crt")
		case "FLEET_API_TLS_KEY":
			return filepath.Join(dir, "server.key")
		}
		return ""
	}
	// TLS without a client CA is a guaranteed-dead boot: the in-process pin
	// refuses every caller on a NoClientCert listener (no VerifiedChains) —
	// refuse to start rather than look healthy while serving nothing.
	if _, err := internalTLSFromEnv(getenv); err == nil || !strings.Contains(err.Error(), "FLEET_API_CLIENT_CA is required") {
		t.Fatalf("keypair without client CA must refuse to boot, got %v", err)
	}
	// A client CA upgrades the posture to require-and-verify; a garbage CA is
	// an error, never a silently-unverified listener.
	if _, err := internalTLSFromEnv(func(k string) string {
		if k == "FLEET_API_CLIENT_CA" {
			return filepath.Join(dir, "server.key")
		}
		return getenv(k)
	}); err == nil {
		t.Fatal("non-PEM client CA must error")
	}
	writeCertPEM(t, dir, "client")
	cfg, err := internalTLSFromEnv(func(k string) string {
		if k == "FLEET_API_CLIENT_CA" {
			return filepath.Join(dir, "client.crt")
		}
		return getenv(k)
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ClientAuth != tls.RequireAndVerifyClientCert || cfg.ClientCAs == nil {
		t.Fatalf("client CA must force RequireAndVerifyClientCert, got %v", cfg.ClientAuth)
	}
}
