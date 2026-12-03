package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// mintCA mints a self-signed test CA so the pin is exercised over real
// verified chains, not mocks.
func mintCA(t *testing.T) (cert *x509.Certificate, key *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

// mintLeaf mints a client/server leaf signed by the test CA with the given
// CN, URI SANs, and IP SANs.
func mintLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, uris []string, ips []net.IP) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		URIs:         parseURIs(t, uris),
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

func parseURIs(t *testing.T, raw []string) []*url.URL {
	t.Helper()
	var out []*url.URL
	for _, r := range raw {
		u, err := url.Parse(r)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, u)
	}
	return out
}

// pinnedServer starts a RequireAndVerifyClientCert listener behind the pin,
// the production wiring. The returned hit pointer flips only when a request
// reaches the wrapped handler.
func pinnedServer(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey) (*httptest.Server, *bool) {
	t.Helper()
	hit := new(bool)
	var next http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		*hit = true
		w.WriteHeader(http.StatusOK)
	})
	next = RequireCoreCaller(next)
	srv := httptest.NewUnstartedServer(next)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		// The server leaf carries 127.0.0.1 so the client verifies it for real
		// against the same test CA — no InsecureSkipVerify anywhere.
		Certificates: []tls.Certificate{mintLeaf(t, ca, caKey, "server", nil, []net.IP{net.ParseIP("127.0.0.1")})},
		ClientCAs:    x509.NewCertPool(),
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	srv.TLS.ClientCAs.AddCert(ca)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, hit
}

func pinClient(t *testing.T, srv *httptest.Server, ca *x509.Certificate, caKey *ecdsa.PrivateKey, cn string, uris []string) *http.Client {
	t.Helper()
	cert := mintLeaf(t, ca, caKey, cn, uris, nil)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
	}}}
}

// The pinned caller passes: a CN=sa/core client cert signed by the listener's
// CA reaches the wrapped handler.
func TestPinAdmitsCoreCaller(t *testing.T) {
	ca, caKey := mintCA(t)
	srv, hit := pinnedServer(t, ca, caKey)
	res, err := pinClient(t, srv, ca, caKey, "sa/core", nil).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK || !*hit {
		t.Fatalf("sa/core caller must reach the handler, got %v hit=%v", res.StatusCode, *hit)
	}
}

// A foreign identity from the SAME CA is refused generically: 401, no echo
// of the presented identity, and the handler never runs.
func TestPinRefusesForeignCallerSameCA(t *testing.T) {
	ca, caKey := mintCA(t)
	srv, hit := pinnedServer(t, ca, caKey)
	res, err := pinClient(t, srv, ca, caKey, "attacker", nil).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	bodyBytes, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || *hit {
		t.Fatalf("wrong-CN cert from the same CA must be refused, got %v hit=%v", res.StatusCode, *hit)
	}
	if !strings.Contains(string(bodyBytes), "client-identity-required") || strings.Contains(string(bodyBytes), "attacker") {
		t.Fatalf("refusal must be generic without echoing the identity, got %s", bodyBytes)
	}
}

// The URI SAN is the principal when present: a cert pairing a non-matching
// URI SAN with an allowlisted CN is the URI SAN principal, full stop.
func TestPinRefusesURISANOverCN(t *testing.T) {
	ca, caKey := mintCA(t)
	srv, hit := pinnedServer(t, ca, caKey)
	res, err := pinClient(t, srv, ca, caKey, "sa/core", []string{"spiffe://dev/attacker"}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || *hit {
		t.Fatalf("URI SAN must win over an allowlisted CN, got %v hit=%v", res.StatusCode, *hit)
	}
}

// A plaintext listener cannot present a verified chain: the pin refuses
// everything (fail-closed), never silently admits cert-less callers.
func TestPinRefusesPlaintext(t *testing.T) {
	hit := new(bool)
	srv := httptest.NewServer(RequireCoreCaller(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		*hit = true
	})))
	defer srv.Close()
	res, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized || *hit {
		t.Fatalf("plaintext caller must be refused, got %v hit=%v", res.StatusCode, *hit)
	}
}

// The extractor is nil/empty-state safe: no connection state or an unverified
// handshake yields no principal.
func TestCallerIdentityEmptyStates(t *testing.T) {
	if p, ok := callerIdentity(nil); ok {
		t.Fatalf("nil state must yield no principal, got %q", p)
	}
	if p, ok := callerIdentity(&tls.ConnectionState{}); ok {
		t.Fatalf("state without verified chains must yield no principal, got %q", p)
	}
}
