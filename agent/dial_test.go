package agent

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1/controlstreamv1connect"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
)

// testCA generates one self-signed CA.
func testCA(t *testing.T, cn string) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	crt, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return crt, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// testLeafSigned returns a server leaf for 127.0.0.1 signed by the CA.
func testLeafSigned(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "hub"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

// startHubWithLeaf mounts the stub hub over h2 with a caller-controlled leaf
// (newTestHubServer always uses httptest's self-signed pair).
func startHubWithLeaf(t *testing.T, hub *stubHub, leaf tls.Certificate) (addr string, shutdown func()) {
	t.Helper()
	path, handler := controlstreamv1connect.NewControlStreamHandler(hub)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		Handler: mux,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{leaf},
			NextProtos:   []string{"h2", "http/1.1"},
		},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.ServeTLS(l, "", "")
	}()
	return l.Addr().String(), func() {
		_ = srv.Close()
		<-done
	}
}

func writeTestFiles(t *testing.T, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// snapshotTestFiles reads the credential inputs back for the no-persist check.
func snapshotTestFiles(t *testing.T, paths ...string) [][]byte {
	t.Helper()
	var out [][]byte
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
	}
	return out
}

// A refreshed bundle that fails hub-chain verification must fall back
// to the pinned bundle for the dial, report the violation over the stream,
// and persist nothing — the next dial prefers the refreshed bundle again.
func TestDialFallbackOnRefreshedCAVerifyError(t *testing.T) {
	ca, caKey, pinnedPEM := testCA(t, "weftplane-pinned")
	_, _, wrongPEM := testCA(t, "weftplane-wrong")
	leaf := testLeafSigned(t, ca, caKey)

	hub := newStubHub()
	addr, shutdown := startHubWithLeaf(t, hub, leaf)
	defer shutdown()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	issuedCAPath := filepath.Join(dir, "issued-ca.crt")
	pinnedPath := filepath.Join(dir, "pinned-ca.crt")
	agentCert, agentKey := testCredential(t)
	writeTestFiles(t, map[string][]byte{
		certPath:     []byte(agentCert),
		keyPath:      []byte(agentKey),
		issuedCAPath: wrongPEM,
		pinnedPath:   pinnedPEM,
	})
	before := snapshotTestFiles(t, certPath, keyPath, issuedCAPath, pinnedPath)

	cfg := Config{
		HubEndpoint:  addr,
		CertPath:     certPath,
		KeyPath:      keyPath,
		IssuedCAPath: issuedCAPath,
		CAPath:       pinnedPath,
		AgentVersion: "test",
	}
	d := DialHub(cfg)
	tr, err := NewStreamer(cfg, "c1", NewMemStore(), &recordingApplier{}, testVerifier(t), nil, d.Dial)
	if err != nil {
		t.Fatal(err)
	}
	tr.SetDeviationProbe(d.Deviation)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	sawViolation := false
	deadline := time.After(5 * time.Second)
	for !sawViolation {
		select {
		case f := <-hub.inbound:
			st := f.GetStatus()
			if st == nil {
				continue
			}
			for _, c := range st.Conditions {
				if c.Type == "Violation" {
					sawViolation = true
				}
			}
		case <-deadline:
			t.Fatal("no fallback violation report received")
		}
	}
	if d.Deviation() != DeviationPinnedFallback {
		t.Fatalf("deviation = %q, want %q", d.Deviation(), DeviationPinnedFallback)
	}
	after := snapshotTestFiles(t, certPath, keyPath, issuedCAPath, pinnedPath)
	for i := range before {
		if !bytes.Equal(before[i], after[i]) {
			t.Fatal("fallback dial persisted a credential or CA change")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("streamer did not stop")
	}
}

// An unreadable refreshed bundle is not a verify error, but the
// hub must still learn the rotation is not live — one IssuedCAUnreadable
// violation, pinned dial, nothing persisted.
func TestDialUnreadableRefreshedCAReportsViolation(t *testing.T) {
	ca, caKey, pinnedPEM := testCA(t, "weftplane-pinned")
	leaf := testLeafSigned(t, ca, caKey)

	hub := newStubHub()
	addr, shutdown := startHubWithLeaf(t, hub, leaf)
	defer shutdown()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	issuedCAPath := filepath.Join(dir, "issued-ca.crt")
	pinnedPath := filepath.Join(dir, "pinned-ca.crt")
	agentCert, agentKey := testCredential(t)
	writeTestFiles(t, map[string][]byte{
		certPath:     []byte(agentCert),
		keyPath:      []byte(agentKey),
		issuedCAPath: []byte("this is not a PEM bundle"),
		pinnedPath:   pinnedPEM,
	})
	before := snapshotTestFiles(t, certPath, keyPath, issuedCAPath, pinnedPath)

	cfg := Config{
		HubEndpoint:  addr,
		CertPath:     certPath,
		KeyPath:      keyPath,
		IssuedCAPath: issuedCAPath,
		CAPath:       pinnedPath,
		AgentVersion: "test",
	}
	d := DialHub(cfg)
	tr, err := NewStreamer(cfg, "c1", NewMemStore(), &recordingApplier{}, testVerifier(t), nil, d.Dial)
	if err != nil {
		t.Fatal(err)
	}
	tr.SetDeviationProbe(d.Deviation)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	sawViolation := false
	deadline := time.After(5 * time.Second)
	for !sawViolation {
		select {
		case f := <-hub.inbound:
			for _, c := range f.GetStatus().GetConditions() {
				if c.Reason == DeviationIssuedCAUnreadable {
					sawViolation = true
				}
			}
		case <-deadline:
			t.Fatal("no IssuedCAUnreadable violation report received")
		}
	}
	if d.Deviation() != DeviationIssuedCAUnreadable {
		t.Fatalf("deviation = %q, want %q", d.Deviation(), DeviationIssuedCAUnreadable)
	}
	after := snapshotTestFiles(t, certPath, keyPath, issuedCAPath, pinnedPath)
	for i := range before {
		if !bytes.Equal(before[i], after[i]) {
			t.Fatal("unreadable-refreshed dial persisted a credential or CA change")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("streamer did not stop")
	}
}

// A network-fault dial must return the error untouched — no
// pinned attempt, no deviation, no anchor switch.
func TestDialNetworkErrorNeverSwitchesAnchor(t *testing.T) {
	_, _, refreshedPEM := testCA(t, "weftplane-refreshed")
	_, _, wrongPEM := testCA(t, "weftplane-wrong")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	issuedCAPath := filepath.Join(dir, "issued-ca.crt")
	pinnedPath := filepath.Join(dir, "pinned-ca.crt")
	agentCert, agentKey := testCredential(t)
	// The pinned bundle is VALID but wrong: a regression that fell through to
	// the pinned pool would lazily return a conn (nil error) instead of the
	// network fault, so the net.OpError assertion catches the anchor switch.
	writeTestFiles(t, map[string][]byte{
		certPath:     []byte(agentCert),
		keyPath:      []byte(agentKey),
		issuedCAPath: refreshedPEM,
		pinnedPath:   wrongPEM,
	})
	d := DialHub(Config{
		HubEndpoint:  closedAddr,
		CertPath:     certPath,
		KeyPath:      keyPath,
		IssuedCAPath: issuedCAPath,
		CAPath:       pinnedPath,
	})
	if _, err := d.Dial(context.Background()); err == nil {
		t.Fatal("dial to a closed listener succeeded")
	} else if isCertVerifyError(err) {
		t.Fatalf("network fault misclassified as a verify error: %v", err)
	} else {
		var oe *net.OpError
		if !errors.As(err, &oe) {
			t.Fatalf("dial error is not the network fault itself: %v", err)
		}
	}
	if d.Deviation() != "" {
		t.Fatalf("deviation set on a failed dial: %q", d.Deviation())
	}
}

// Only certificate-verification failure classes may trigger
// the pinned-CA fallback.
func TestIsCertVerifyError(t *testing.T) {
	trueCases := []error{
		&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}},
		fmt.Errorf("wrapped: %w", x509.UnknownAuthorityError{}),
		fmt.Errorf("wrapped: %w", x509.HostnameError{Host: "hub.example"}),
		fmt.Errorf("wrapped: %w", x509.CertificateInvalidError{Reason: x509.Expired}),
		fmt.Errorf("wrapped: %w", x509.ConstraintViolationError{}),
		fmt.Errorf("wrapped: %w", x509.InsecureAlgorithmError(0)),
	}
	for _, err := range trueCases {
		if !isCertVerifyError(err) {
			t.Fatalf("%T should be a verify error", err)
		}
	}
	falseCases := []error{
		fmt.Errorf("wrapped: %w", &net.OpError{Op: "dial", Err: errors.New("connection refused")}),
		errors.New("EOF"),
		context.Canceled,
		nil,
	}
	for _, err := range falseCases {
		if isCertVerifyError(err) {
			t.Fatalf("%T should not be a verify error", err)
		}
	}
}

// The refreshed bundle verifying cleanly is the normal path: no violation,
// no fallback, and the stream is fully functional.
func TestDialRefreshedCAVerifiedNoFallback(t *testing.T) {
	ca, caKey, refreshedPEM := testCA(t, "weftplane-refreshed")
	leaf := testLeafSigned(t, ca, caKey)

	hub := newStubHub()
	addr, shutdown := startHubWithLeaf(t, hub, leaf)
	defer shutdown()

	dir := t.TempDir()
	certPath := filepath.Join(dir, "tls.crt")
	keyPath := filepath.Join(dir, "tls.key")
	issuedCAPath := filepath.Join(dir, "issued-ca.crt")
	agentCert, agentKey := testCredential(t)
	writeTestFiles(t, map[string][]byte{
		certPath:     []byte(agentCert),
		keyPath:      []byte(agentKey),
		issuedCAPath: refreshedPEM,
	})
	cfg := Config{
		HubEndpoint:  addr,
		CertPath:     certPath,
		KeyPath:      keyPath,
		IssuedCAPath: issuedCAPath,
		CAPath:       filepath.Join(dir, "pinned-ca.crt"),
		AgentVersion: "test",
	}
	d := DialHub(cfg)
	tr, err := NewStreamer(cfg, "c1", NewMemStore(), &recordingApplier{}, testVerifier(t), nil, d.Dial)
	if err != nil {
		t.Fatal(err)
	}
	tr.SetDeviationProbe(d.Deviation)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	_, dgst, manifest := testSet(41)
	hub.push(envelope.TypeDesiredState, &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: 41, Cluster: "c1", DigestSet: dgst, ManifestSet: manifest,
		}},
	})
	// Every status crossing the inbound channel must be violation-free until
	// the ack proves the stream functional on the refreshed CA.
	deadline := time.After(5 * time.Second)
	for {
		select {
		case f := <-hub.inbound:
			if a := f.GetAck(); a != nil {
				if a.Outcome != envelope.OutcomeApplied {
					t.Fatalf("ack outcome = %q, want %q", a.Outcome, envelope.OutcomeApplied)
				}
				if d.Deviation() != "" {
					t.Fatalf("unexpected deviation on a verified refreshed CA: %q", d.Deviation())
				}
				cancel()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatal("streamer did not stop")
				}
				return
			}
			for _, c := range f.GetStatus().GetConditions() {
				if c.Type == "Violation" {
					t.Fatalf("unexpected violation: %s", c.Message)
				}
			}
		case <-deadline:
			t.Fatal("no applied ack")
		}
	}
}

// Live-hub integration, skipped unless the real hub is wired:
// proves the production dialer negotiates TLS + HTTP/2 over mTLS and that
// frames round-trip into the hub handler. Two sends landing cleanly is the
// pass condition; hub-side GOAWAY arrives as a frame, not a send error.
func TestLiveHubDialTLSH2(t *testing.T) {
	endpoint := os.Getenv("HUB_ENDPOINT")
	caPath := os.Getenv("HUB_CA_BUNDLE")
	certPath := os.Getenv("HUB_CERT_PATH")
	keyPath := os.Getenv("HUB_KEY_PATH")
	if endpoint == "" || caPath == "" || certPath == "" || keyPath == "" {
		t.Skip("live hub not configured (HUB_ENDPOINT, HUB_CA_BUNDLE, HUB_CERT_PATH, HUB_KEY_PATH)")
	}
	cfg := Config{HubEndpoint: endpoint, CAPath: caPath, CertPath: certPath, KeyPath: keyPath, AgentVersion: "itest"}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := DialHub(cfg).Dial(ctx)
	if err != nil {
		t.Fatalf("live dial: %v", err)
	}
	defer conn.CloseSend()
	for i, f := range []*controlstreamv1.StreamFrame{
		{Payload: &controlstreamv1.StreamFrame_Status{Status: &controlstreamv1.StatusReport{AgentVersion: "itest"}}},
		{Payload: &controlstreamv1.StreamFrame_Heartbeat{Heartbeat: &controlstreamv1.Heartbeat{State: "connected"}}},
	} {
		if err := conn.Send(f); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
}

// The register path mirrors the dial path — refreshed when it
// verifies, pinned on a verification failure or an unreadable bundle, and a
// network error returned as-is (no anchor switch).
func TestRegisterPoolVerifyThenFallback(t *testing.T) {
	ca, caKey, pinnedPEM := testCA(t, "weftplane-pinned")
	_, _, wrongPEM := testCA(t, "weftplane-wrong")
	leaf := testLeafSigned(t, ca, caKey)
	hub := newStubHub()
	addr, shutdown := startHubWithLeaf(t, hub, leaf)
	defer shutdown()

	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if data == nil {
			return p // deliberately absent
		}
		writeTestFiles(t, map[string][]byte{p: data})
		return p
	}
	ctx := context.Background()

	t.Run("refreshed verifies", func(t *testing.T) {
		cfg := Config{HubEndpoint: addr, IssuedCAPath: write("ok-ca.crt", pinnedPEM), CAPath: write("pin-a.crt", pinnedPEM)}
		if _, err := registerPool(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("wrong refreshed falls back to pinned", func(t *testing.T) {
		cfg := Config{HubEndpoint: addr, IssuedCAPath: write("wrong-ca.crt", wrongPEM), CAPath: write("pin-b.crt", pinnedPEM)}
		if _, err := registerPool(ctx, cfg); err != nil {
			t.Fatalf("registerPool should fall back to pinned: %v", err)
		}
	})
	t.Run("absent refreshed uses pinned silently", func(t *testing.T) {
		cfg := Config{HubEndpoint: addr, IssuedCAPath: write("absent-ca.crt", nil), CAPath: write("pin-c.crt", pinnedPEM)}
		if _, err := registerPool(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("network error returned as-is", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		closed := l.Addr().String()
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := Config{HubEndpoint: closed, IssuedCAPath: write("ok2-ca.crt", pinnedPEM), CAPath: write("pin-d.crt", pinnedPEM)}
		_, err = registerPool(ctx, cfg)
		var oe *net.OpError
		if !errors.As(err, &oe) {
			t.Fatalf("network error not returned as-is: %v", err)
		}
	})
}
