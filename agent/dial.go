package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"sync/atomic"

	"connectrpc.com/connect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1/controlstreamv1connect"
)

// Deviation reasons reported over the stream when a dial did not use the
// preferred trust bundle. "" (no deviation) is never stored here — the
// Streamer reports one Violation condition per deviating connection.
const (
	DeviationPinnedFallback     = "PinnedCAFallback"
	DeviationIssuedCAUnreadable = "IssuedCAUnreadable"
)

func deviationMessage(reason string) string {
	if reason == DeviationIssuedCAUnreadable {
		return "refreshed CA bundle is unreadable or unparseable; dialed on the pinned bundle"
	}
	return "refreshed CA failed hub-chain verification; dialed on the pinned bundle"
}

// DialHub returns the production dialer: mTLS with the issued client cert
// (§5.1 authn mode 2) against the platform CA. The refreshed bundle is
// preferred (§5.10); on a certificate-verification failure the dial falls
// back to the pinned bundle ONCE — a wrong refreshed bundle must not brick
// the dial loop while a working pinned anchor sits mounted.
// The deviation is loud, reported over the stream by the Streamer
// (Deviation), and never persisted: the next dial prefers the refreshed
// bundle again. TLS-passthrough ingress terminates at Core — no
// re-encryption hop.
func DialHub(cfg Config) *HubDialer {
	return &HubDialer{cfg: cfg}
}

// HubDialer is the production dial loop's trust-rotation state. Dial is a
// DialFunc; Deviation reports the most recent successful dial's trust
// deviation ("" = preferred bundle used) to the Streamer.
type HubDialer struct {
	cfg       Config
	deviation atomic.Value // string
}

// Deviation returns the deviation reason of the most recent successful dial,
// "" when it used the preferred bundle.
func (d *HubDialer) Deviation() string {
	if v, ok := d.deviation.Load().(string); ok {
		return v
	}
	return ""
}

// Dial opens one hub connection (§5.3), reloading the credential and trust
// bundles from disk each call.
func (d *HubDialer) Dial(ctx context.Context) (HubConn, error) {
	cert, err := CertFromFile(d.cfg.CertPath, d.cfg.KeyPath)
	if err != nil {
		return nil, err
	}
	var deviation string
	if d.cfg.IssuedCAPath != "" {
		if pool, perr := caPool(d.cfg.IssuedCAPath); perr == nil {
			// The Connect bidi stream is lazy — a trust-anchor failure would
			// otherwise surface only at first Send, after the fallback
			// decision point. One synchronous handshake classifies the
			// refreshed bundle.
			if verr := verifyChain(ctx, d.cfg.HubEndpoint, pool, cert); verr == nil {
				conn, cerr := d.connect(ctx, cert, pool)
				if cerr != nil {
					return nil, cerr
				}
				d.deviation.Store("")
				return conn, nil
			} else if !isCertVerifyError(verr) {
				return nil, verr
			} else {
				slog.Warn("refreshed CA failed to verify the hub chain; falling back to the pinned bundle", "refreshed_ca", d.cfg.IssuedCAPath, "err", verr)
				deviation = DeviationPinnedFallback
			}
		} else if !errors.Is(perr, fs.ErrNotExist) {
			// An unparseable refreshed bundle is not a verify error, but the
			// hub must learn its rotation is not live (review LOW-2); keep a
			// merely-absent file silent — the normal pre-issuance state.
			slog.Warn("refreshed CA bundle is unreadable or unparseable; using the pinned bundle", "refreshed_ca", d.cfg.IssuedCAPath, "err", perr)
			deviation = DeviationIssuedCAUnreadable
		}
	}
	pool, err := caPool(d.cfg.CAPath)
	if err != nil {
		return nil, err
	}
	conn, err := d.connect(ctx, cert, pool)
	if err != nil {
		return nil, err
	}
	d.deviation.Store(deviation)
	return conn, nil
}

// verifyChain performs one synchronous handshake to endpoint with the given
// trust pool, closing the connection on success.
func verifyChain(ctx context.Context, endpoint string, pool *x509.CertPool, cert *tls.Certificate) error {
	conn, err := (&tls.Dialer{Config: tlsConfigFor(pool, cert)}).DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return err
	}
	return conn.Close()
}

// connect opens the Connect bidi stream over an mTLS client trusting pool.
// ForceAttemptHTTP2 is required: with TLSClientConfig set, http.Transport
// would otherwise negotiate HTTP/1.1 and the bidi stream 505s.
func (d *HubDialer) connect(ctx context.Context, cert *tls.Certificate, pool *x509.CertPool) (HubConn, error) {
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfigFor(pool, cert), ForceAttemptHTTP2: true}}
	client := controlstreamv1connect.NewControlStreamClient(httpClient, "https://"+d.cfg.HubEndpoint)
	return &bidiConn{stream: client.Connect(ctx)}, nil
}

// isCertVerifyError reports whether err is a TLS certificate-verification
// failure — the ONLY dial failure class that may trigger the pinned-CA
// fallback (refused, timed out, or reset dials retry normally, never
// switching trust anchors).
func isCertVerifyError(err error) bool {
	var tve *tls.CertificateVerificationError
	if errors.As(err, &tve) {
		return true
	}
	var (
		uaa  x509.UnknownAuthorityError
		he   x509.HostnameError
		cie  x509.CertificateInvalidError
		cve  x509.ConstraintViolationError
		inse x509.InsecureAlgorithmError
	)
	return errors.As(err, &uaa) || errors.As(err, &he) ||
		errors.As(err, &cie) || errors.As(err, &cve) || errors.As(err, &inse)
}

// bidiConn adapts the generated bidi stream to HubConn.
type bidiConn struct {
	stream *connect.BidiStreamForClient[controlstreamv1.StreamFrame, controlstreamv1.StreamFrame]
}

func (b *bidiConn) Send(f *controlstreamv1.StreamFrame) error { return b.stream.Send(f) }
func (b *bidiConn) Receive() (*controlstreamv1.StreamFrame, error) {
	return b.stream.Receive()
}
func (b *bidiConn) CloseSend() error { return b.stream.CloseRequest() }
