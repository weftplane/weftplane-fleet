package agent

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"connectrpc.com/connect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1/controlstreamv1connect"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
)

// bearerTransport adds the one-time bootstrap token as a bearer credential
// (§5.2: TLS with bootstrap token). Used only for the Register call.
type bearerTransport struct {
	rt    http.RoundTripper
	token string
}

func (b *bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+b.token)
	return b.rt.RoundTrip(clone)
}

func withBearer(rt http.RoundTripper, token string) http.RoundTripper {
	return &bearerTransport{rt: rt, token: token}
}

// Bootstrapper runs the §5.2 registration handshake: load the one-time
// bootstrap token (kubelet-mounted volume — the agent never API-reads
// Secrets), verify the hub chain against a locally-stored platform bundle
// (refreshed preferred, pinned fallback) BEFORE any token leaves, send
// RegisterRequest with a client-generated nonce, persist the issued cert +
// watermark (S2.8).
type Bootstrapper struct {
	cfg     Config
	cluster string
	tokens  TokenSource
}

// TokenSource reads the bootstrap token. Production source is the mounted
// Secret file; tests inject.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// FileTokenSource reads the token from its mounted path.
type FileTokenSource struct{ Path string }

func (f FileTokenSource) Token(_ context.Context) (string, error) {
	b, err := os.ReadFile(f.Path)
	if err != nil {
		return "", fmt.Errorf("bootstrap token: %w", err)
	}
	return string(b), nil
}

func NewBootstrapper(cfg Config, cluster string) *Bootstrapper {
	return &Bootstrapper{cfg: cfg, cluster: cluster, tokens: FileTokenSource{Path: cfg.BootstrapTokenPath}}
}

// Bootstrap performs the handshake against hubEndpoint and returns the
// response. The TLS client verifies the server chain against a locally
// stored platform bundle; the token rides only that verified channel.
func (b *Bootstrapper) Bootstrap(ctx context.Context) (*controlstreamv1.RegisterResponse, error) {
	token, err := b.tokens.Token(ctx)
	if err != nil {
		return nil, err
	}
	pool, err := registerPool(ctx, b.cfg)
	if err != nil {
		return nil, err
	}
	// No redirects: the bearer token must ride only the verified pinned-CA
	// channel (S2.8) — a redirect would re-present it to another host. The
	// timeout bounds a hung Register instead of blocking the boot loop.
	httpClient := &http.Client{
		Transport:     withBearer(&http.Transport{TLSClientConfig: tlsConfigFor(pool, nil)}, token),
		Timeout:       30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	client := controlstreamv1connect.NewControlStreamClient(httpClient, "https://"+b.cfg.HubEndpoint)
	nonce, err := newNonce()
	if err != nil {
		return nil, err
	}
	resp, err := client.Register(ctx, connect.NewRequest(&controlstreamv1.RegisterRequest{
		Nonce:                     nonce,
		AgentVersion:              b.cfg.AgentVersion,
		Capabilities:              b.cfg.Capabilities,
		SupportedWefteventversion: envelope.Wefteventversion,
		Cluster:                   b.cluster,
	}))
	if err != nil {
		return nil, fmt.Errorf("register: %w", err)
	}
	if resp.Msg.Nonce != nonce {
		return nil, fmt.Errorf("register: nonce not reflected (got %q)", resp.Msg.Nonce)
	}
	return resp.Msg, nil
}

// registerPool picks the register call's trust bundle like the dial path
// does: refreshed when it verifies against the hub, pinned on a verification
// failure (a wrong refreshed bundle must not brick re-registration)
// or when unreadable. Network errors are returned as-is — no anchor
// switch. Either way the token never leaves unless a locally-stored bundle
// verified the chain (S2.8).
func registerPool(ctx context.Context, cfg Config) (*x509.CertPool, error) {
	if cfg.IssuedCAPath != "" {
		if pool, perr := caPool(cfg.IssuedCAPath); perr == nil {
			if verr := verifyChain(ctx, cfg.HubEndpoint, pool, nil); verr == nil {
				return pool, nil
			} else if isCertVerifyError(verr) {
				slog.Warn("refreshed CA failed to verify the hub chain; using the pinned bundle for register", "refreshed_ca", cfg.IssuedCAPath, "err", verr)
			} else {
				return nil, verr
			}
		} else if !errors.Is(perr, fs.ErrNotExist) {
			slog.Warn("refreshed CA bundle is unreadable or unparseable; using the pinned bundle", "refreshed_ca", cfg.IssuedCAPath, "err", perr)
		}
	}
	if cfg.CAPath == "" {
		return nil, fmt.Errorf("no pinned CA bundle configured")
	}
	pool, err := caPool(cfg.CAPath)
	if err != nil {
		return nil, err
	}
	if verr := verifyChain(ctx, cfg.HubEndpoint, pool, nil); verr != nil {
		return nil, verr
	}
	return pool, nil
}

// caPool reads and parses one PEM CA bundle.
func caPool(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("CA bundle %s: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("CA bundle %s contains no certificates", path)
	}
	return pool, nil
}

// tlsConfigFor builds the client TLS config for one trust pool.
func tlsConfigFor(pool *x509.CertPool, clientCert *tls.Certificate) *tls.Config {
	return &tls.Config{
		RootCAs:            pool,
		MinVersion:         tls.VersionTLS12,
		Certificates:       certList(clientCert),
		InsecureSkipVerify: false,
	}
}

func certList(c *tls.Certificate) []tls.Certificate {
	if c == nil {
		return nil
	}
	return []tls.Certificate{*c}
}

// newNonce returns a 256-bit client-generated single-use nonce (§5.2 rule 1).
func newNonce() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// CertFromFile parses a PEM cert+key pair into a tls.Certificate.
func CertFromFile(certPath, keyPath string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	return &cert, nil
}

// CredentialReady reports whether a usable client credential is already
// persisted at cfg.CertPath/KeyPath — the restart path (§3.4.1): skip
// bootstrap, the one-time token is long burned.
func CredentialReady(cfg Config) bool {
	if cfg.CertPath == "" || cfg.KeyPath == "" {
		return false
	}
	_, err := CertFromFile(cfg.CertPath, cfg.KeyPath)
	return err == nil
}

// PersistIssued validates the issued pair, then atomically replaces the
// credential files (0600) and the refreshed CA bundle (0644) on the
// credential volume: a restart must reconnect with the
// persisted cert, never re-present the burned one-time token.
//
// Validation precedes ANY write: a hub-side field swap or truncation must
// never overwrite a working credential (the dial path has no re-bootstrap
// fallback, so a mismatched on-disk pair bricks the agent). An incomplete
// frame (empty cert or key) is refused and the existing pair kept — the
// caller's stream tears down and the hub re-delivers over the reconnect.
func PersistIssued(cfg Config, certPEM, keyPEM, caPEM string) error {
	if certPEM == "" || keyPEM == "" {
		return errors.New("issued credential incomplete: refusing to overwrite")
	}
	if _, err := tls.X509KeyPair([]byte(certPEM), []byte(keyPEM)); err != nil {
		return fmt.Errorf("issued credential invalid, keeping existing: %w", err)
	}
	oldCert, oldKey := readIfExists(cfg.CertPath), readIfExists(cfg.KeyPath)
	if err := writeFileAtomic(cfg.KeyPath, []byte(keyPEM), 0o600); err != nil {
		return err
	}
	if err := writeFileAtomic(cfg.CertPath, []byte(certPEM), 0o600); err != nil {
		// The key already moved: restore the old one, else the disk holds a
		// mixed pair no dial can use.
		if oldCert != nil {
			_ = writeFileAtomic(cfg.KeyPath, oldKey, 0o600)
		} else {
			_ = os.Remove(cfg.KeyPath)
		}
		return err
	}
	// Verify the pair that actually landed; restore rather than brick the
	// next dial. Best-effort restore — the original write error is reported.
	if _, err := CertFromFile(cfg.CertPath, cfg.KeyPath); err != nil {
		if oldCert != nil {
			_ = writeFileAtomic(cfg.KeyPath, oldKey, 0o600)
			_ = writeFileAtomic(cfg.CertPath, oldCert, 0o600)
		} else {
			_ = os.Remove(cfg.CertPath)
			_ = os.Remove(cfg.KeyPath)
		}
		return fmt.Errorf("persisted pair failed verification, previous restored: %w", err)
	}
	if cfg.IssuedCAPath != "" && caPEM != "" {
		if err := writeFileAtomic(cfg.IssuedCAPath, []byte(caPEM), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func readIfExists(path string) []byte {
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	return b
}

// writeFileAtomic replaces path via temp-file+rename so a crash mid-write
// cannot leave a truncated credential; the temp is chmod'd because the
// rename carries its mode (WriteFile's mode applies only at creation).
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("credential dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".")
	if err != nil {
		return fmt.Errorf("persist %s: %w", path, err)
	}
	name := tmp.Name()
	defer os.Remove(name) // no-op once renamed
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("persist %s: %w", path, err)
	}
	if err := tmp.Chmod(mode); err != nil {
		tmp.Close()
		return fmt.Errorf("persist %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("persist %s: %w", path, err)
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("persist %s: %w", path, err)
	}
	return nil
}

// CertExpiry returns the leaf NotAfter of a PEM cert bundle.
func CertExpiry(certPEM []byte) (int64, error) {
	rest := certPEM
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return 0, fmt.Errorf("no certificate in PEM bundle")
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		crt, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return 0, err
		}
		return crt.NotAfter.Unix(), nil
	}
}
