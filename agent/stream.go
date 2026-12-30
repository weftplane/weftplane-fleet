package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
)

// HubConn is one live control stream (§5.3: one stream per agent; the stream
// identity is the client certificate).
type HubConn interface {
	Send(*controlstreamv1.StreamFrame) error
	Receive() (*controlstreamv1.StreamFrame, error)
	CloseSend() error
}

// DialFunc opens a HubConn. Production dials the hub over mTLS (authn mode 2);
// tests dial an in-process stub hub over the same frames.
type DialFunc func(ctx context.Context) (HubConn, error)

// Backoff bounds (§5.6.2): exponential with jitter, capped at 5 s,
// indefinitely — the agent never gives up and never falls back.
const (
	backoffBase    = 1 * time.Second
	backoffCap     = 5 * time.Second
	heartbeatEvery = 15 * time.Second
	// maxLogChunkBytes caps one LogChunk payload; the
	// streamer emits 64 KiB chunks, so exceeding this must stop the stream
	// rather than truncate silently.
	maxLogChunkBytes = 256 << 10
)

// goawayResult is how serve() reports stream termination to the run loop.
type goawayResult struct {
	reason string
}

func (g *goawayResult) Error() string { return "goaway: " + g.reason }

// Streamer runs the agent control-stream loop over a State machine (§3.4):
// bootstrapping → connected → (syncing|disconnected|dormant|cert-expired).
type Streamer struct {
	cfg      Config
	cluster  string // authenticated identity agent/{cluster-id} — the cluster name
	store    StateStore
	applier  Applier
	verifier Verifier
	logs     LogStreamer
	dial     DialFunc
	// deviationProbe reports the last dial's trust deviation ("" = preferred
	// bundle used); nil when the dialer does not track it (tests).
	deviationProbe func() string
	// defenseProbe reports enforcement presence (§5.8) as a status
	// condition; nil unless the defense profile is enabled. Set before Run.
	defenseProbe PolicyProbe
	now          func() time.Time
	state        *State
	stateName    string
	chunks       *ChunkAssembler

	// applied mirror under mu: s.state is written by the receive goroutine
	// without a lock; the heartbeat ticker's status reports read this copy.
	appliedRev uint64
	appliedSet []string

	// recvGen is the connection generation: serve() bumps it at entry, and a
	// receive goroutine from a superserved connection drops its frames
	// instead of dispatching into state a newer goroutine owns.
	recvGen uint64

	mu     sync.Mutex // guards stateName + applied mirror + recvGen
	sendMu sync.Mutex // serializes conn.Send across the receive goroutine and the heartbeat ticker
	// dispatchMu serializes frame dispatch across connection generations: a
	// dispatch already in flight when serve() returns outlives the serveCtx
	// and must complete before the next connection's dispatch begins, or the
	// two race over *State.
	dispatchMu sync.Mutex
}

func NewStreamer(cfg Config, cluster string, store StateStore, applier Applier, verifier Verifier, logs LogStreamer, dial DialFunc) (*Streamer, error) {
	st, err := store.Load(context.Background())
	if err != nil {
		return nil, err
	}
	if st == nil {
		st = &State{}
	}
	return &Streamer{
		cfg:        cfg,
		cluster:    cluster,
		store:      store,
		applier:    applier,
		verifier:   verifier,
		logs:       logs,
		dial:       dial,
		now:        time.Now,
		state:      st,
		stateName:  envelope.StateDisconnected,
		chunks:     NewChunkAssembler(),
		appliedRev: st.LastApplied,
		appliedSet: append([]string(nil), st.AppliedSet...),
	}, nil
}

// State reports the current machine state (exec probe payload, §3.4.6).
func (s *Streamer) State() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stateName
}

// SetDeviationProbe wires the dialer's trust-deviation reporter; call once
// before Run. The Streamer emits one Violation condition per connection that
// did not dial on the preferred bundle, but never persists the switch.
func (s *Streamer) SetDeviationProbe(p func() string) { s.deviationProbe = p }

// SetDefenseProbe wires the enforcement-presence probe (§5.8); call once
// before Run. Nil leaves the probe disabled (no PolicyEnforced condition).
func (s *Streamer) SetDefenseProbe(p PolicyProbe) { s.defenseProbe = p }

func (s *Streamer) setState(name string) {
	s.mu.Lock()
	s.stateName = name
	s.mu.Unlock()
}

// setCert records credential provenance + leaf expiry under s.mu: the
// heartbeat ticker reads these concurrently with the receive goroutine.
func (s *Streamer) setCert(ref string, expiresAt int64) {
	s.mu.Lock()
	s.state.CertRef = ref
	s.state.CertExpiresAt = expiresAt
	s.mu.Unlock()
}

// setApplied refreshes the mu-guarded applied mirror after a successful
// apply; the ticker goroutine's status reports read the mirror, never
// s.state directly.
func (s *Streamer) setApplied(rev uint64, set []string) {
	s.mu.Lock()
	s.appliedRev = rev
	s.appliedSet = append([]string(nil), set...)
	s.mu.Unlock()
}

// nextGen opens a new connection generation; genStale reports whether the
// named generation has been superseded.
func (s *Streamer) nextGen() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recvGen++
	return s.recvGen
}

func (s *Streamer) genStale(gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recvGen != gen
}

// Run drives the stream until ctx is done or the agent goes dormant. Every
// disconnect path retries with backoff+jitter ≤ 5 s (§5.6.2); the last
// verified revision keeps running throughout — disconnect never rolls back
// applied state.
func (s *Streamer) Run(ctx context.Context) error {
	if s.state.Dormant {
		return ErrDormant
	}
	backoff := backoffBase
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.state.Dormant {
			return ErrDormant
		}
		serveCtx, cancel := context.WithCancel(ctx)
		conn, err := s.dial(serveCtx)
		if err != nil {
			cancel()
			s.setState(envelope.StateDisconnected)
			if waitErr := sleepCtx(ctx, jitter(backoff)); waitErr != nil {
				return waitErr
			}
			backoff = min(backoff*2, backoffCap)
			continue
		}
		backoff = backoffBase
		err = s.serve(serveCtx, conn)
		// The dial ctx owns the connection: canceling it unblocks a recv
		// goroutine still parked in Receive on the superseded conn.
		cancel()
		// Half-close whatever ended the stream so the hub handler returns
		// promptly (dormant exit, goaway, stream error) — no lingering
		// duplex call.
		_ = conn.CloseSend()
		if err == nil || ctx.Err() != nil {
			return ctx.Err()
		}
		var g *goawayResult
		if errors.As(err, &g) {
			switch g.reason {
			case envelope.GoawayRebalance, envelope.GoawayDrain:
				// Ring rebalance or replica drain: reconnect immediately,
				// any replica, no sticky sessions (§5.6.3).
				continue
			case envelope.GoawayRevoked:
				s.state.Dormant = true
				_ = s.store.Save(ctx, s.state)
				s.setState(envelope.StateDormant)
				return ErrDormant
			case envelope.GoawayUpgradeRequired:
				// Compatibility floor (§9.4): last verified state keeps
				// running; no applies. Retry dial on the normal backoff —
				// the floor clears when the chart is upgraded.
				s.setState(envelope.StateDisconnected)
				continue
			case envelope.GoawayCertExpired:
				// §5.10: no applies; the only exit is a fresh
				// :rotate-token re-bootstrap (RunCertExpired loop).
				s.setState(envelope.StateCertExpired)
				if err := s.runCertExpired(ctx); err != nil {
					return err
				}
				continue
			default:
				s.setState(envelope.StateDisconnected)
				continue
			}
		}
		s.setState(envelope.StateDisconnected)
		if waitErr := sleepCtx(ctx, jitter(backoff)); waitErr != nil {
			return waitErr
		}
		backoff = min(backoff*2, backoffCap)
	}
}

// runCertExpired waits for a rotated bootstrap token, then re-bootstraps
// (§5.10: the :rotate-token replacement is the only exit from cert-expired).
// The old token is burned, so attempts with an unrotated token fail and the
// loop retries; a rotated token re-registers and the caller resumes Run.
func (s *Streamer) runCertExpired(ctx context.Context) error {
	b := NewBootstrapper(s.cfg, s.cluster)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		resp, err := b.Bootstrap(ctx)
		if err == nil {
			if perr := PersistIssued(s.cfg, resp.ClientCertPem, resp.ClientKeyPem, resp.CaBundle); perr != nil {
				return perr
			}
			exp, _ := CertExpiry([]byte(resp.ClientCertPem))
			s.setCert("re-issued", exp)
			_ = s.store.Save(ctx, s.state)
			s.setState(envelope.StateBootstrapping)
			return nil
		}
		if waitErr := sleepCtx(ctx, 30*time.Second); waitErr != nil {
			return waitErr
		}
	}
}

// serve runs one connection: watermark report, optional pinned-fallback
// violation, heartbeat ticker, frame dispatch, until a stream error or
// GOAWAY.
func (s *Streamer) serve(ctx context.Context, conn HubConn) error {
	gen := s.nextGen()
	s.setState(envelope.StateConnected)
	if err := s.sendStatus(ctx, conn); err != nil {
		return err
	}
	// A dial that landed on the pinned bundle after a
	// refreshed-CA deviation is loud and reported — but never persisted, so
	// the next dial prefers the refreshed bundle again.
	if s.deviationProbe != nil {
		if r := s.deviationProbe(); r != "" {
			if err := s.reportViolation(conn, r, deviationMessage(r)); err != nil {
				return err
			}
		}
	}
	ticker := time.NewTicker(heartbeatEvery)
	defer ticker.Stop()

	errCh := make(chan error, 2)
	go func() {
		for {
			in, err := conn.Receive()
			if err != nil {
				errCh <- err
				return
			}
			// A frame landing on a superseded connection is dropped: its
			// generation is stale, and dispatching would race the newer
			// connection's receive goroutine over shared state.
			s.dispatchMu.Lock()
			stale := s.genStale(gen)
			if !stale {
				err = s.dispatch(ctx, conn, in)
			}
			s.dispatchMu.Unlock()
			if stale {
				return
			}
			if err != nil {
				errCh <- err
				return
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			_ = conn.CloseSend()
			return ctx.Err()
		case err := <-errCh:
			return err
		case <-ticker.C:
			if err := s.sendHeartbeat(conn); err != nil {
				return err
			}
			// Conditions refresh each tick: wave advance needs two
			// consecutive Ready reports (RF-5), and CR readiness changes
			// after the apply as operators reconcile.
			if err := s.sendStatus(ctx, conn); err != nil {
				return err
			}
		}
	}
}

// sendStatus reports durable state (§5.6.4: the watermark the hub replays
// unacked revisions against) plus the conditions relay: the set
// stays fresh via connect, post-apply, and per-tick emissions. The applied
// revision/set come from the mu-guarded mirror — s.state is written by the
// receive goroutine.
func (s *Streamer) sendStatus(ctx context.Context, conn HubConn) error {
	s.mu.Lock()
	rev := s.appliedRev
	set := s.appliedSet
	s.mu.Unlock()
	conds, probeOK := s.statusConditions(ctx, rev, set)
	return s.send(conn, envelope.TypeAgentStatus, "", &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_Status{Status: &controlstreamv1.StatusReport{
			AppliedFleetRevision: rev,
			AgentVersion:         s.cfg.AgentVersion,
			Conditions:           conds,
			CapabilitiesHealthy:  s.healthyCapabilities(probeOK),
		}},
	})
}

// statusConditions builds the conditions payload for a report about the
// applied revision: the set-level Verified attestation (state advances only
// through S2.2-verified applies) plus the per-CR Ready relay when the
// applier implements ConditionCollector. The defense probe, when enabled,
// reports presence/absence on every report including rev 0. probeOK is true
// when the probe ran and produced a definitive (True/False) result.
func (s *Streamer) statusConditions(ctx context.Context, rev uint64, set []string) (conds []*controlstreamv1.ConditionSnapshot, probeOK bool) {
	if rev != 0 {
		conds = append(conds, &controlstreamv1.ConditionSnapshot{
			Type:    condVerified,
			Status:  "True",
			Reason:  reasonDigestSetVerified,
			Message: fmt.Sprintf("revision %d digest set verified", rev),
		})
		if cc, ok := s.applier.(ConditionCollector); ok {
			cctx, cancel := context.WithTimeout(ctx, collectConditionsTimeout)
			defer cancel()
			conds = append(conds, cc.CollectConditions(cctx, rev, set)...)
		}
	}
	if s.defenseProbe != nil {
		if snap := s.defenseProbe.Probe(ctx); snap != nil {
			conds = append(conds, snap)
			probeOK = snap.GetStatus() != "Unknown"
		}
	}
	return conds, probeOK
}

// healthyCapabilities reports the declared capabilities that are usable on
// this connection (§5.2 rule 3). log-proxy needs a log streamer;
// defense-probe needs an armed probe whose read succeeded; policy-snapshot
// and unknown capabilities are not reported healthy until implemented.
func (s *Streamer) healthyCapabilities(probeOK bool) []string {
	var out []string
	for _, c := range s.cfg.Capabilities {
		switch c {
		case "log-proxy":
			if s.logs != nil {
				out = append(out, c)
			}
		case "defense-probe":
			if s.defenseProbe != nil && probeOK {
				out = append(out, c)
			}
		}
	}
	return out
}

func (s *Streamer) sendHeartbeat(conn HubConn) error {
	s.mu.Lock()
	expiresAt := s.state.CertExpiresAt
	s.mu.Unlock()
	expiresIn := int64(0)
	if expiresAt != 0 {
		expiresIn = expiresAt - s.now().Unix()
	}
	return s.send(conn, envelope.TypeAgentHeartbeat, "", &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_Heartbeat{Heartbeat: &controlstreamv1.Heartbeat{
			State:         s.State(),
			CertExpiresIn: expiresIn,
		}},
	})
}

// send wraps a payload in the platform CloudEvents envelope (§5.3) with the
// agent-frame source /clusters/{cluster}. Serialized: the receive goroutine
// and the heartbeat ticker share one conn.
func (s *Streamer) send(conn HubConn, typ, subject string, f *controlstreamv1.StreamFrame) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	f.Envelope = structFromMap(envelope.Build(typ, envelope.SourceForCluster(s.cluster), subject))
	return conn.Send(f)
}

// dispatch handles one hub frame. Received HUB frames source /fleet;
// agent-sent frames source /clusters/{cluster} (send()).
// S1.3 binds on the payload cluster field == authenticated identity
// (HandleDesiredState / log-request scoping) — a foreign or missing source
// is dropped, reported.
func (s *Streamer) dispatch(ctx context.Context, conn HubConn, f *controlstreamv1.StreamFrame) error {
	env := structToMap(f.GetEnvelope())
	if err := envelope.CheckVersion(env, envelope.Wefteventversion); err != nil {
		return nil // drop silently malformed-version frames
	}
	if src, _ := env["source"].(string); src != envelope.SourceFleet && envelope.ClusterFromSource(src) != s.cluster {
		return s.reportViolation(conn, "S1.3IdentityMismatch", fmt.Sprintf("frame source %q is neither /fleet nor this cluster", src))
	}
	switch p := f.Payload.(type) {
	case *controlstreamv1.StreamFrame_DesiredState:
		ds := p.DesiredState
		if ds.Cluster != s.cluster {
			// Payload-level S1.3 (§5.4): the hub must address this agent.
			return s.reportViolation(conn, "S1.3IdentityMismatch", fmt.Sprintf("desired-state addressed to %q", ds.Cluster))
		}
		// Expired partial sets never apply — ack them chunk_incomplete so
		// the hub's window slot frees (§5.6 rule 1).
		for _, rev := range s.chunks.Expire() {
			if err := s.send(conn, envelope.TypeAck, "", &controlstreamv1.StreamFrame{
				Payload: &controlstreamv1.StreamFrame_Ack{Ack: &controlstreamv1.Ack{Revision: rev, Outcome: envelope.OutcomeChunkIncomplete}},
			}); err != nil {
				return err
			}
		}
		res := HandleDesiredStateWithChunks(ctx, s.cluster, ds, s.state, s.store, s.applier, s.verifier, s.chunks)
		if res.Violation != "" {
			return s.reportViolation(conn, "S1.3IdentityMismatch", res.Violation)
		}
		// MED-1 §6: a signature refusal is reported on the violation
		// channel WITHOUT dropping the stream — the rejected:signature ack
		// below frees the window slot and the hub re-ships after a fix.
		if res.SignatureViolation != "" {
			if err := s.reportViolation(conn, "SignatureUnverified", res.SignatureViolation); err != nil {
				return err
			}
		}
		if res.Pending {
			// Fragments still missing: no ack — the frames stay unacked
			// until assembly (one delivery-window slot per chunked revision).
			return nil
		}
		// Mirror tracks in-memory state after every resolved frame: the
		// Save-failure path applies + acks applied but returns Applied=false,
		// and a skipped mirror would report a stale revision forever.
		s.setApplied(s.state.LastApplied, s.state.AppliedSet)
		if res.Applied {
			// Report before the ack: the hub replays against the watermark
			// and fans the per-CR Ready snapshots into the wave gate.
			// Same goroutine as the s.state writer, so the
			// direct read is race-free.
			if err := s.sendStatus(ctx, conn); err != nil {
				return err
			}
		}
		return s.send(conn, envelope.TypeAck, "", &controlstreamv1.StreamFrame{
			Payload: &controlstreamv1.StreamFrame_Ack{Ack: res.Ack},
		})
	case *controlstreamv1.StreamFrame_LogRequest:
		req := p.LogRequest
		if !s.cfg.ManagedNamespace(req.Namespace) {
			// Denied locally, reported, counted.
			return s.reportViolation(conn, "UnmanagedNamespace", fmt.Sprintf("log request for unmanaged namespace %q", req.Namespace))
		}
		if s.logs == nil {
			return nil
		}
		return s.logs.Stream(ctx, req.Namespace, req.Pod, req.Since, req.TailLines, func(offset uint64, chunk []byte, more bool) error {
			if len(chunk) > maxLogChunkBytes {
				return fmt.Errorf("log chunk %d bytes exceeds the %d byte cap", len(chunk), maxLogChunkBytes)
			}
			return s.send(conn, envelope.TypeAgentLogChunk, "", &controlstreamv1.StreamFrame{
				Payload: &controlstreamv1.StreamFrame_LogChunk{LogChunk: &controlstreamv1.LogChunk{
					Offset: offset,
					Data:   chunk,
					More:   more,
				}},
			})
		})
	case *controlstreamv1.StreamFrame_CertRenewal:
		// §5.10: renewal over the established stream; dual-cert acceptance —
		// the old cert stays valid until expiry, so a lost renewal frame
		// cannot brick the agent. Persisted to the credential volume; the
		// per-dial reload in DialHub picks it up on the next reconnect.
		if err := PersistIssued(s.cfg, p.CertRenewal.ClientCertPem, p.CertRenewal.ClientKeyPem, p.CertRenewal.CaBundlePem); err != nil {
			return err
		}
		exp, _ := CertExpiry([]byte(p.CertRenewal.ClientCertPem))
		s.setCert("renewed", exp)
		return s.store.Save(ctx, s.state)
	case *controlstreamv1.StreamFrame_Goaway:
		return &goawayResult{reason: p.Goaway.Reason}
	default:
		return nil
	}
}

func (s *Streamer) reportViolation(conn HubConn, reason, msg string) error {
	slog.Warn("violation frame reported", "cluster", s.cluster, "reason", reason, "msg", msg)
	// Mirror, not s.state: serve()'s deviation-probe path calls this from the
	// run-loop goroutine while the receive goroutine writes s.state.
	s.mu.Lock()
	rev := s.appliedRev
	s.mu.Unlock()
	return s.send(conn, envelope.TypeAgentStatus, "", &controlstreamv1.StreamFrame{
		Payload: &controlstreamv1.StreamFrame_Status{Status: &controlstreamv1.StatusReport{
			AppliedFleetRevision: rev,
			AgentVersion:         s.cfg.AgentVersion,
			Conditions: []*controlstreamv1.ConditionSnapshot{{
				Type:    "Violation",
				Status:  "True",
				Reason:  reason,
				Message: msg,
			}},
		}},
	})
}

func jitter(d time.Duration) time.Duration {
	if d > backoffCap {
		d = backoffCap
	}
	return d/2 + time.Duration(rand.Int63n(int64(d/2)+1))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
