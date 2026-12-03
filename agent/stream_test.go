package agent

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/controlstreamv1/controlstreamv1connect"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// stubHub is the C7 stub-hub direction: real Connect frames over the wire,
// frames controlled channel-side by the test. Bidi streaming requires
// HTTP/2 — the test server is started with EnableHTTP2.
type stubHub struct {
	outbound chan *controlstreamv1.StreamFrame
	inbound  chan *controlstreamv1.StreamFrame
}

func newStubHub() *stubHub {
	return &stubHub{outbound: make(chan *controlstreamv1.StreamFrame, 16), inbound: make(chan *controlstreamv1.StreamFrame, 16)}
}

func (h *stubHub) Connect(_ context.Context, b *connect.BidiStream[controlstreamv1.StreamFrame, controlstreamv1.StreamFrame]) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			f, err := b.Receive()
			if err != nil {
				return
			}
			h.inbound <- f
		}
	}()
	for {
		select {
		case f, ok := <-h.outbound:
			if !ok {
				<-done
				return nil
			}
			if err := b.Send(f); err != nil {
				<-done
				return err
			}
		case <-done:
			return nil
		}
	}
}

func (h *stubHub) Register(_ context.Context, req *connect.Request[controlstreamv1.RegisterRequest]) (*connect.Response[controlstreamv1.RegisterResponse], error) {
	return connect.NewResponse(&controlstreamv1.RegisterResponse{Nonce: req.Msg.Nonce}), nil
}

func (h *stubHub) push(envType string, payload *controlstreamv1.StreamFrame) {
	payload.Envelope = structFromMap(envelope.Build(envType, envelope.SourceForCluster("c1"), ""))
	h.outbound <- payload
}

func (h *stubHub) awaitAck(t *testing.T, want string) *controlstreamv1.Ack {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case f := <-h.inbound:
			if a := f.GetAck(); a != nil {
				if a.Outcome != want {
					t.Fatalf("ack outcome = %q, want %q", a.Outcome, want)
				}
				return a
			}
		case <-deadline:
			t.Fatalf("no ack with outcome %q", want)
		}
	}
}

// newTestHubServer mounts the stub over TLS+HTTP/2 (connect bidi needs h2).
func newTestHubServer(hub *stubHub) *httptest.Server {
	path, handler := controlstreamv1connect.NewControlStreamHandler(hub)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	return srv
}

func newAgent(t *testing.T, hub *stubHub, srv *httptest.Server) (*Streamer, *MemStore) {
	t.Helper()
	store := NewMemStore()
	cluster := "c1"
	cfg := Config{AgentVersion: "test", ManagedNamespacePrefix: "wp-"}
	tr, err := NewStreamer(cfg, cluster, store, &recordingApplier{}, testVerifier(t), nil, func(ctx context.Context) (HubConn, error) {
		client := controlstreamv1connect.NewControlStreamClient(srv.Client(), srv.URL)
		return &bidiConn{stream: client.Connect(ctx)}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tr, store
}

// Deliver → ack applied, end-to-end over real Connect frames.
func TestStreamApplyAck(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, store := newAgent(t, hub, srv)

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
	ack := hub.awaitAck(t, envelope.OutcomeApplied)
	if ack.Revision != 41 {
		t.Fatalf("ack revision = %d", ack.Revision)
	}
	st, _ := store.Load(context.Background())
	if st.LastApplied != 41 {
		t.Fatalf("durable watermark = %d", st.LastApplied)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("run loop did not stop")
	}
}

// Crash-mid-apply replay over the stream: same revision+digest re-acks
// applied; a regression acks stale without applying.
func TestStreamReplayAndStale(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, _ := newAgent(t, hub, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = tr.Run(ctx) }()

	_, dgst42, m42 := testSet(42)
	deliver := func(rev uint64, dgst string, m []byte) {
		hub.push(envelope.TypeDesiredState, &controlstreamv1.StreamFrame{
			Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
				Revision: rev, Cluster: "c1", DigestSet: dgst, ManifestSet: m,
			}},
		})
	}
	deliver(42, dgst42, m42)
	hub.awaitAck(t, envelope.OutcomeApplied)
	deliver(42, dgst42, m42) // replay: idempotent no-op
	hub.awaitAck(t, envelope.OutcomeApplied)
	deliver(41, dgst42, m42) // regression
	hub.awaitAck(t, envelope.OutcomeStaleRevision)
	cancel()
}

// S1.3 over the wire: a frame whose source cluster ≠ the authenticated
// identity is dropped and reported (§5.4).
func TestStreamViolationReport(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, _ := newAgent(t, hub, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = tr.Run(ctx) }()

	_, dgst, manifest := testSet(9)
	f := &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: 9, Cluster: "other-cluster", DigestSet: dgst, ManifestSet: manifest,
		}},
	}
	f.Envelope = structFromMap(envelope.Build(envelope.TypeDesiredState, envelope.SourceForCluster("other-cluster"), ""))
	hub.outbound <- f

	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-hub.inbound:
			rep := got.GetStatus()
			if rep != nil && len(rep.Conditions) > 0 && rep.Conditions[0].Reason == "S1.3IdentityMismatch" {
				cancel()
				return
			}
		case <-deadline:
			t.Fatal("no violation report")
		}
	}
}

// Revocation mid-stream: GOAWAY revoked ⇒ dormant, run loop exits with
// ErrDormant, state persisted (§3.4, F-fleet-6).
func TestStreamRevokedDormant(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, store := newAgent(t, hub, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	hub.push(envelope.TypeFleetGoaway, &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_Goaway{Goaway: &controlstreamv1.Goaway{Reason: envelope.GoawayRevoked}},
	})
	select {
	case err := <-done:
		if err != ErrDormant {
			t.Fatalf("err = %v, want ErrDormant", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run loop did not exit dormant")
	}
	st, _ := store.Load(context.Background())
	if !st.Dormant {
		t.Fatal("dormant not persisted")
	}
	if tr.State() != envelope.StateDormant {
		t.Fatalf("state = %q", tr.State())
	}
}

// GOAWAY cert-expired: the machine state reads cert-expired (the probe
// payload); the only exit is the rotate-token re-bootstrap, driven in
// runCertExpired.
func TestStreamCertExpiredState(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, _ := newAgent(t, hub, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = tr.Run(ctx) }()

	hub.push(envelope.TypeFleetGoaway, &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_Goaway{Goaway: &controlstreamv1.Goaway{Reason: envelope.GoawayCertExpired}},
	})
	close(hub.outbound)
	deadline := time.After(5 * time.Second)
	for {
		if tr.State() == envelope.StateCertExpired {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("state = %q, want cert-expired", tr.State())
		case <-time.After(50 * time.Millisecond):
		}
	}
	cancel()
}

// Chunked delivery over the wire: fragments arrive out of order and stay
// unacked until the set assembles; exactly one ack applied follows (§5.6
// rule 1 — one delivery-window slot per chunked revision).
func TestStreamChunkedApply(t *testing.T) {
	hub := newStubHub()
	srv := newTestHubServer(hub)
	defer srv.Close()
	tr, store := newAgent(t, hub, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	_, dgst, manifest := testSet(50)
	half := len(manifest) / 2
	pushChunk := func(idx uint32, data []byte) {
		hub.push(envelope.TypeDesiredState, &controlstreamv1.StreamFrame{
			Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
				Revision: 50, Cluster: "c1", DigestSet: dgst,
				Chunks: []*controlstreamv1.Chunk{{ChunkIndex: idx, ChunkTotal: 2, Data: data}},
			}},
		})
	}
	pushChunk(1, manifest[half:])
	pushChunk(0, manifest[:half])
	ack := hub.awaitAck(t, envelope.OutcomeApplied)
	if ack.Revision != 50 {
		t.Fatalf("ack revision = %d", ack.Revision)
	}
	st, _ := store.Load(context.Background())
	if st.LastApplied != 50 {
		t.Fatalf("durable watermark = %d", st.LastApplied)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("run loop did not stop")
	}
}

// recordingConn captures sent frames for direct Streamer unit tests.
type recordingConn struct {
	frames []*controlstreamv1.StreamFrame
}

func (c *recordingConn) Send(f *controlstreamv1.StreamFrame) error {
	c.frames = append(c.frames, f)
	return nil
}
func (c *recordingConn) Receive() (*controlstreamv1.StreamFrame, error) {
	<-make(chan struct{}) // block forever; direct unit tests never call it
	return nil, nil
}
func (c *recordingConn) CloseSend() error { return nil }

// cert_expires_in comes from the persisted leaf expiry (§5.10 renewal
// telemetry) — a sentinel CertRef can never carry it, and the read is
// s.mu-guarded against the receive goroutine's writes.
func TestHeartbeatCertExpiresIn(t *testing.T) {
	now := func() time.Time { return time.Unix(1000, 0) }
	s := &Streamer{cfg: Config{AgentVersion: "test"}, state: &State{}, now: now}
	s.setCert("renewed", 4000)
	conn := &recordingConn{}
	if err := s.sendHeartbeat(conn); err != nil {
		t.Fatal(err)
	}
	if hb := conn.frames[0].GetHeartbeat(); hb == nil || hb.CertExpiresIn != 3000 {
		t.Fatalf("cert_expires_in = %+v, want 3000", hb)
	}
	fresh := &Streamer{cfg: Config{AgentVersion: "test"}, state: &State{}, now: now}
	conn2 := &recordingConn{}
	if err := fresh.sendHeartbeat(conn2); err != nil {
		t.Fatal(err)
	}
	if got := conn2.frames[0].GetHeartbeat().CertExpiresIn; got != 0 {
		t.Fatalf("cert_expires_in without persisted expiry = %d, want 0", got)
	}
}

func newTestStreamer(dial DialFunc) (*Streamer, *MemStore, error) {
	store := NewMemStore()
	cfg := Config{AgentVersion: "test", ManagedNamespacePrefix: "wp-"}
	if dial == nil {
		dial = func(context.Context) (HubConn, error) { return newFakeConn(), nil }
	}
	verifier, err := NewDigestVerifier(nil)
	if err != nil {
		return nil, nil, err
	}
	tr, err := NewStreamer(cfg, "c1", store, &recordingApplier{}, verifier, nil, dial)
	return tr, store, err
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitForWatermark(t *testing.T, store *MemStore, rev uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if st, _ := store.Load(context.Background()); st != nil && st.LastApplied == rev {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("watermark never reached %d", rev)
}

// fakeConn is a concurrency-safe HubConn for direct serve/dispatch unit
// tests: Send records under a mutex and can be failed atomically; Receive
// parks on a channel the test drives.
type fakeConn struct {
	mu      sync.Mutex
	frames  []*controlstreamv1.StreamFrame
	sendErr atomic.Bool
	recv    chan *controlstreamv1.StreamFrame
}

func newFakeConn() *fakeConn { return &fakeConn{recv: make(chan *controlstreamv1.StreamFrame, 8)} }

func (c *fakeConn) Send(f *controlstreamv1.StreamFrame) error {
	if c.sendErr.Load() {
		return errors.New("send failed")
	}
	c.mu.Lock()
	c.frames = append(c.frames, f)
	c.mu.Unlock()
	return nil
}

func (c *fakeConn) Receive() (*controlstreamv1.StreamFrame, error) {
	f, ok := <-c.recv
	if !ok {
		return nil, io.EOF
	}
	return f, nil
}

func (c *fakeConn) CloseSend() error { return nil }

func (c *fakeConn) sent() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.frames)
}

func desiredFrame(rev uint64) *controlstreamv1.StreamFrame {
	_, dgst, manifest := testSet(rev)
	f := &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_DesiredState{DesiredState: &controlstreamv1.DesiredState{
			Revision: rev, Cluster: "c1", DigestSet: dgst, ManifestSet: manifest,
		}},
	}
	f.Envelope = structFromMap(envelope.Build(envelope.TypeDesiredState, envelope.SourceFleet, ""))
	return f
}

// reportViolation reads the applied mirror, never s.state directly — the
// deviation-probe path calls it from the run-loop goroutine while the
// receive goroutine writes s.state.
func TestReportViolationUsesMirror(t *testing.T) {
	s := &Streamer{cfg: Config{AgentVersion: "test"}, state: &State{}, cluster: "c1"}
	s.setApplied(9, []string{"g/k/ns/n"})
	conn := &recordingConn{}
	if err := s.reportViolation(conn, "S1.3IdentityMismatch", "x"); err != nil {
		t.Fatal(err)
	}
	if got := conn.frames[0].GetStatus().GetAppliedFleetRevision(); got != 9 {
		t.Fatalf("violation AppliedFleetRevision = %d, want 9 (mirror)", got)
	}
}

// A frame delivered to a superseded connection's recv goroutine is dropped,
// not dispatched: the generation check exits the stale goroutine before it
// can race the newer connection over shared state.
func TestStaleRecvGoroutineDropsFrames(t *testing.T) {
	tr, store, err := newTestStreamer(nil)
	if err != nil {
		t.Fatal(err)
	}
	c1, c2 := newFakeConn(), newFakeConn()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done1 := make(chan error, 1)
	go func() { done1 <- tr.serve(ctx1, c1) }()

	c1.recv <- desiredFrame(42)
	waitForWatermark(t, store, 42)

	// A superseding serve bumps the generation.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() { done2 <- tr.serve(ctx2, c2) }()
	waitFor(t, 5*time.Second, "serve-2 entry status", func() bool { return c2.sent() >= 1 })

	// A late frame on the superseded connection must not apply.
	c1.recv <- desiredFrame(43)
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if st, _ := store.Load(context.Background()); st != nil && st.LastApplied != 42 {
			t.Fatalf("stale connection applied revision %d", st.LastApplied)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel1()
	cancel2()
	<-done1
	<-done2
}

// gateApplier parks every ApplySet until released and records peak
// concurrency — the observable for cross-generation dispatch serialization.
type gateApplier struct {
	entered  chan struct{}
	release  chan struct{}
	inFlight atomic.Int32
	peak     atomic.Int32
}

func (g *gateApplier) ApplySet(_ context.Context, crs []render.CR, _ uint64) ([]string, error) {
	n := g.inFlight.Add(1)
	for {
		old := g.peak.Load()
		if n <= old || g.peak.CompareAndSwap(old, n) {
			break
		}
	}
	keys := make([]string, 0, len(crs))
	for _, cr := range crs {
		keys = append(keys, cr.Key())
	}
	g.entered <- struct{}{}
	<-g.release
	g.inFlight.Add(-1)
	return keys, nil
}

// A dispatch in flight when serve() returns outlives the serveCtx; the next
// connection's dispatch must wait for it, or the two race over *State.
func TestDispatchSerializedAcrossGenerations(t *testing.T) {
	tr, store, err := newTestStreamer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gate := &gateApplier{entered: make(chan struct{}, 4), release: make(chan struct{})}
	tr.applier = gate

	c1, c2 := newFakeConn(), newFakeConn()
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	go tr.serve(ctx1, c1)

	c1.recv <- desiredFrame(41)
	<-gate.entered // apply-1 parked mid-dispatch

	// A superseding connection dispatches while apply-1 is still in flight.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	go tr.serve(ctx2, c2)
	c2.recv <- desiredFrame(42)

	// Serialized: apply-2 cannot enter until apply-1's dispatch returns.
	select {
	case <-gate.entered:
		t.Fatal("applies overlapped across generations (dispatch not serialized)")
	case <-time.After(300 * time.Millisecond):
	}
	gate.release <- struct{}{}
	<-gate.entered // apply-2 entered only after apply-1's dispatch returned
	gate.release <- struct{}{}
	waitForWatermark(t, store, 42)
	if peak := gate.peak.Load(); peak != 1 {
		t.Fatalf("peak concurrent applies = %d, want 1 (dispatch must serialize across generations)", peak)
	}
}

// The generation re-check must happen under the dispatch lock: a frame whose
// connection was superseded while its dispatch waited on the lock is
// dropped, not applied into state the newer goroutine owns.
func TestStaleDispatchDroppedAfterLockWait(t *testing.T) {
	tr, store, err := newTestStreamer(nil)
	if err != nil {
		t.Fatal(err)
	}
	c1 := newFakeConn()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go tr.serve(ctx, c1)

	// Hold the lock, supersede the generation, then let a frame through:
	// the waiting dispatch must acquire, re-check, and drop.
	tr.dispatchMu.Lock()
	c1.recv <- desiredFrame(43)
	time.Sleep(50 * time.Millisecond) // the recv goroutine parks on the lock
	tr.nextGen()
	tr.dispatchMu.Unlock()

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if st, _ := store.Load(context.Background()); st != nil && st.LastApplied == 43 {
			t.Fatal("stale frame applied after the lock wait (generation must be re-checked under the lock)")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Run cancels each connection's dial context when serve returns, so a recv
// goroutine parked in Receive on a superseded conn cannot outlive it.
func TestRunCancelsSupersededConn(t *testing.T) {
	conns := make(chan *fakeConn, 8)
	dialCtx := make(chan context.Context, 8)
	tr, _, err := newTestStreamer(func(ctx context.Context) (HubConn, error) {
		c := newFakeConn()
		c.sendErr.Store(true) // every serve exits at the entry status send
		conns <- c
		dialCtx <- ctx
		return c, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tr.Run(ctx) }()

	<-conns
	ctx1 := <-dialCtx
	var ctx2 context.Context
	waitFor(t, 5*time.Second, "redial", func() bool {
		select {
		case ctx2 = <-dialCtx:
			return true
		default:
			return false
		}
	})
	if err := ctx1.Err(); err != context.Canceled {
		t.Fatalf("dial-1 ctx = %v, want canceled once superserved", err)
	}
	_ = ctx2
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit on cancel")
	}
}

// The heartbeat ticker's status path and the receive goroutine's dispatch
// run concurrently for the life of the connection: everything they share
// (the applied mirror, stateName, cert fields) must be mu-guarded.
func TestTickerVsDispatchMirrorConcurrency(t *testing.T) {
	tr, store, err := newTestStreamer(nil)
	if err != nil {
		t.Fatal(err)
	}
	conn := newFakeConn()
	dispErr := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			if err := tr.dispatch(context.Background(), conn, desiredFrame(uint64(41+i))); err != nil {
				dispErr <- err
				return
			}
		}
		dispErr <- nil
	}()
	for i := 0; i < 100; i++ {
		if err := tr.sendStatus(context.Background(), conn); err != nil {
			t.Fatal(err)
		}
		if err := tr.sendHeartbeat(conn); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-dispErr; err != nil {
		t.Fatal(err)
	}
	if st, _ := store.Load(context.Background()); st == nil || st.LastApplied != 140 {
		t.Fatalf("watermark = %+v, want 140", st)
	}
}
