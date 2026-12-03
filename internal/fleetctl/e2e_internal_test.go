package fleetctl

// The internal-API boundary as cmd/fleet wires it: delivery-pull
// through the real DesiredStateServer backed by the controller's Store,
// and fan-in through the real StatusIngestServer backed by Controller.Sink
// — driven over HTTP, the seam Core calls, with no Core required.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/weftplane/weftplane-fleet/internal/fleetinternalv1"
	"github.com/weftplane/weftplane-fleet/internal/fleetinternalv1/fleetinternalv1connect"
	"github.com/weftplane/weftplane-fleet/internal/server"
)

func newInternalAPI(t *testing.T, fleet string) (*testEnv, fleetinternalv1connect.DesiredStateClient, fleetinternalv1connect.StatusIngestClient) {
	t.Helper()
	e := newTestEnv(t, fleet)
	mux := http.NewServeMux()
	mux.Handle(fleetinternalv1connect.NewDesiredStateHandler(&server.DesiredStateServer{Source: e.ctl.Store()}))
	mux.Handle(fleetinternalv1connect.NewStatusIngestHandler(&server.StatusIngestServer{Sink: e.ctl.Sink}))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	client := &http.Client{Timeout: 10 * time.Second}
	return e,
		fleetinternalv1connect.NewDesiredStateClient(client, ts.URL),
		fleetinternalv1connect.NewStatusIngestClient(client, ts.URL)
}

func getCurrent(t *testing.T, ds fleetinternalv1connect.DesiredStateClient, cluster string) (*fleetinternalv1.GetCurrentResponse, error) {
	t.Helper()
	resp, err := ds.GetCurrent(context.Background(), connect.NewRequest(&fleetinternalv1.GetCurrentRequest{Cluster: cluster}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func TestInternalBoundaryDeliveryPullAndFanIn(t *testing.T) {
	rolling := map[string]any{"type": "rolling", "steps": []any{map[string]any{"targetPercent": 50}}}
	e, ds, si := newInternalAPI(t, fleetBody(1, nil, rolling, nil, nil))
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}

	// Delivery pull serves wave0 exactly as shipped, and nothing past the gate.
	resp, err := getCurrent(t, ds, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	rev, manifest, digestSet, _, err := e.ctl.Store().Current("alpha")
	if err != nil {
		t.Fatal(err)
	}
	if resp.Revision != rev || resp.DigestSet != digestSet {
		t.Fatalf("served rev/digest = %d/%q, want %d/%q", resp.Revision, resp.DigestSet, rev, digestSet)
	}
	if !bytes.Equal(resp.ManifestSet, manifest) {
		t.Fatal("served manifest differs from the shipped payload")
	}
	if _, err := getCurrent(t, ds, "beta"); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("beta before the gate: %v, want NotFound", err)
	}

	// §5.9: byte-identical until the controller publishes a new revision.
	again, err := getCurrent(t, ds, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(again.ManifestSet, resp.ManifestSet) {
		t.Fatal("delivery pull is not byte-stable between ships")
	}

	// Fan-in through the wire: two sustained Ready reports advance the wave.
	report := readyReport(1, cond("Ready", "True"), cond("Verified", "True"))
	for i := 0; i < 2; i++ {
		if _, err := si.Report(ctx, connect.NewRequest(&fleetinternalv1.StatusReportRequest{Cluster: "alpha", Report: report})); err != nil {
			t.Fatal(err)
		}
	}
	beta, err := getCurrent(t, ds, "beta")
	if err != nil {
		t.Fatalf("beta not served after the sustained-Ready advance: %v", err)
	}
	if beta.Revision != 1 {
		t.Fatalf("beta rev = %d, want 1", beta.Revision)
	}

	// The reports fanned into the sole-writer status surface.
	_, sts, _ := e.snapshot()
	if len(sts) == 0 {
		t.Fatal("no status writes from fan-in")
	}
	var betaRow bool
	for _, pc := range sts[len(sts)-1].PerCluster {
		if pc.Cluster == "beta" && pc.Revision == 1 {
			betaRow = true
		}
	}
	if !betaRow {
		t.Fatalf("beta missing from status perCluster: %+v", sts[len(sts)-1].PerCluster)
	}
}

func TestInternalBoundaryAbortBeforeFirstShip(t *testing.T) {
	e, ds, _ := newInternalAPI(t, fleetBody(1, nil, nil, nil, nil))
	e.ctl.opts.Preflight = nil // DenyAll: the blocked first ship (D-fleet-04)
	ctx := context.Background()
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := e.ctl.Store().Current("alpha"); err == nil {
		t.Fatal("DenyAll ship published")
	}

	// Abort before the first successful ship: honored — nothing is served.
	e.setFleet(fleetBody(1, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if _, err := getCurrent(t, ds, "alpha"); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("alpha served despite a pre-ship abort: %v", err)
	}

	// A digest change with nothing shipped is still the first-ship path.
	e.setRelease(releaseBody(digestB))
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	if _, err := getCurrent(t, ds, "alpha"); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("alpha served after digest change on a pre-ship halt: %v", err)
	}

	// Generation bump: the escape — the fresh rollout ships and is served.
	e.setFleet(fleetBody(2, map[string]string{abortAnnot: "1"}, nil, nil, nil))
	e.ctl.opts.Preflight = &preflightStub{}
	if err := e.ctl.Reconcile(ctx, testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}
	resp, err := getCurrent(t, ds, "alpha")
	if err != nil {
		t.Fatalf("alpha not served after the gen-bump escape: %v", err)
	}
	if resp.Revision != 1 {
		t.Fatalf("alpha rev = %d, want 1", resp.Revision)
	}
}

// TestInternalBoundarySignatureRefOverTheWire pins the signature-ref close over the
// real delivery-pull seam: a signed ship serves the bundle v0.3 on
// GetCurrent.signature_ref, and the agent's no-split procedure (§2) —
// rebuild the signing string from the three TYPED wire values and compare
// the critical digest — binds exactly what was served.
func TestInternalBoundarySignatureRefOverTheWire(t *testing.T) {
	e, ds, _ := newInternalAPI(t, fleetBody(1, nil, nil, nil, nil))
	path, pub := testKeyPEM(t)
	s, err := NewSigner(path)
	if err != nil {
		t.Fatal(err)
	}
	e.ctl.opts.Signer = s
	if err := e.ctl.Reconcile(context.Background(), testNS, "sample-fleet"); err != nil {
		t.Fatal(err)
	}

	resp, err := getCurrent(t, ds, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if resp.SignatureRef == "" {
		t.Fatal("signed ship served an empty signature_ref")
	}
	b, payload, sig := parseBundle(t, resp.SignatureRef)
	if !ed25519.Verify(pub, dssePAE(b.DSSEEnvelope.PayloadType, payload), sig) {
		t.Fatal("served signature does not verify over PAE")
	}
	var p testPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Critical.Type != fleetDigestSetType {
		t.Fatalf("wire critical.type = %q", p.Critical.Type)
	}
	sum := sha256.Sum256([]byte(signingString(resp.DigestSet, resp.Revision, "alpha")))
	if p.Critical.Image.DockerManifestDigest != "sha256:"+hex.EncodeToString(sum[:]) {
		t.Fatalf("wire critical digest does not bind (digestSet, revision, cluster): %q", p.Critical.Image.DockerManifestDigest)
	}
}
