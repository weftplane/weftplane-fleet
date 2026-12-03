package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"testing"
	"time"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

func testSet(revision uint64) (render.Set, string, []byte) {
	set := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "wp-ai", "name": "sre-assistant"},
			"spec":     map[string]any{"digest": "sha256:abc"}},
	}
	// Digest-set is computed over the rendered set — stamp first, exactly as
	// placement.Compose does.
	for i := range set {
		_ = set[i].StampRevision(revision)
	}
	dgst, _ := render.DigestSet(set)
	manifest, _ := render.Manifest(set)
	return set, dgst, manifest
}

type recordingApplier struct{ got []render.CR }

func (r *recordingApplier) ApplySet(_ context.Context, crs []render.CR, _ uint64) ([]string, error) {
	r.got = crs
	var keys []string
	for _, cr := range crs {
		keys = append(keys, cr.Key())
	}
	return keys, nil
}

// testVerifier is the unpinned (observe-mode) verifier for the apply tests.
func testVerifier(t *testing.T) *DigestVerifier {
	t.Helper()
	v, err := NewDigestVerifier(nil)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// F-fleet-3 happy path: verify → apply → ack applied; watermark advances.
func TestHandleDesiredStateApplied(t *testing.T) {
	_, dgst, manifest := testSet(41)
	store := NewMemStore()
	st := &State{}
	ap := &recordingApplier{}
	res := HandleDesiredState(context.Background(), "prod-eu-1",
		&controlstreamv1.DesiredState{Revision: 41, Cluster: "prod-eu-1", DigestSet: dgst, ManifestSet: manifest},
		st, store, ap, testVerifier(t))
	if !res.Applied || res.Ack.Outcome != envelope.OutcomeApplied {
		t.Fatalf("outcome = %q applied=%v", res.Ack.Outcome, res.Applied)
	}
	if st.LastApplied != 41 {
		t.Fatalf("watermark = %d", st.LastApplied)
	}
	if len(ap.got) != 1 {
		t.Fatalf("applied set size = %d", len(ap.got))
	}
}

// Desired state for another cluster is a violation — dropped, reported,
// never applied (§5.4).
func TestHandleDesiredStateIdentityViolation(t *testing.T) {
	_, dgst, manifest := testSet(41)
	res := HandleDesiredState(context.Background(), "prod-eu-1",
		&controlstreamv1.DesiredState{Revision: 41, Cluster: "prod-us-2", DigestSet: dgst, ManifestSet: manifest},
		&State{}, NewMemStore(), &recordingApplier{}, testVerifier(t))
	if res.Violation == "" {
		t.Fatal("cross-cluster desired state must be a violation")
	}
	if res.Ack != nil {
		t.Fatal("violated frame is dropped, not acked")
	}
}

// Revision monotonicity: revision ≤ last applied is rejected:stale_revision without
// applying (§5.5) — the crash-mid-apply replay (same revision, same
// digest-set) is the idempotent exception and re-acks applied (§5.6.6).
func TestHandleDesiredStateStaleAndReplay(t *testing.T) {
	_, dgst41, m41 := testSet(41)
	_, dgst42, m42 := testSet(42)
	st := &State{LastApplied: 42, LastDigest: dgst42, LastAcked: 41}
	ap := &recordingApplier{}

	// Stale regression.
	res := HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 41, Cluster: "c1", DigestSet: dgst41, ManifestSet: m41},
		st, NewMemStore(), ap, testVerifier(t))
	if res.Ack.Outcome != envelope.OutcomeStaleRevision {
		t.Fatalf("outcome = %q", res.Ack.Outcome)
	}
	if ap.got != nil {
		t.Fatal("stale revision must not apply")
	}

	// Crash-mid-apply replay: same revision + digest-set ⇒ idempotent no-op,
	// ack applied so the hub advances its watermark.
	res = HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 42, Cluster: "c1", DigestSet: dgst42, ManifestSet: m42},
		st, NewMemStore(), ap, testVerifier(t))
	if res.Ack.Outcome != envelope.OutcomeApplied {
		t.Fatalf("replay outcome = %q, want applied", res.Ack.Outcome)
	}

	// Same revision, DIFFERENT digest-set: a genuine conflict — not
	// idempotent, rejected.
	evil := render.Set{
		{"apiVersion": "agents.weftplane.io/v1alpha1", "kind": "AgentRelease",
			"metadata": map[string]any{"namespace": "wp-ai", "name": "sre-assistant"},
			"spec":     map[string]any{"digest": "sha256:evil"}},
	}
	for i := range evil {
		_ = evil[i].StampRevision(42)
	}
	dgstEvil, _ := render.DigestSet(evil)
	if dgstEvil == dgst42 {
		t.Fatal("fixture digests must differ")
	}
	res = HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 42, Cluster: "c1", DigestSet: dgstEvil},
		st, NewMemStore(), ap, testVerifier(t))
	if res.Ack.Outcome != envelope.OutcomeStaleRevision {
		t.Fatalf("same-revision/different-digest outcome = %q", res.Ack.Outcome)
	}
}

// Tamper matrix: digest-set mismatch ⇒ no apply, rejected:signature.
func TestHandleDesiredStateTamper(t *testing.T) {
	_, dgst, manifest := testSet(41)
	tampered, _ := render.ParseManifest(manifest)
	tampered[0]["spec"].(map[string]any)["digest"] = "sha256:EVIL"
	res := HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 41, Cluster: "c1", DigestSet: dgst, ManifestSet: manifest},
		&State{}, NewMemStore(), &recordingApplier{}, testVerifier(t))
	// Manifest itself untampered; verifier must pass and apply.
	if res.Ack.Outcome != envelope.OutcomeApplied {
		t.Fatalf("untampered apply outcome = %q", res.Ack.Outcome)
	}

	// Now a manifest whose bytes do not match its claimed digest-set.
	res = HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 43, Cluster: "c1", DigestSet: dgst, ManifestSet: mustManifest(t, tampered)},
		&State{}, NewMemStore(), &recordingApplier{}, testVerifier(t))
	if res.Ack.Outcome != envelope.OutcomeSignature {
		t.Fatalf("tampered outcome = %q, want rejected:signature", res.Ack.Outcome)
	}
	if res.Applied {
		t.Fatal("tampered set must never apply")
	}
}

// §5.6: a chunked DesiredState on the nil-assembler path (HandleDesiredState
// compat) can never assemble: rejected:chunk_incomplete, never a partial
// apply. The live accumulator path is pinned by TestChunkedAssemblyOutOfOrder.
func TestChunkedDelivery(t *testing.T) {
	_, dgst, _ := testSet(44)
	res := HandleDesiredState(context.Background(), "c1",
		&controlstreamv1.DesiredState{Revision: 44, Cluster: "c1", DigestSet: dgst,
			Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 2}}},
		&State{}, NewMemStore(), &recordingApplier{}, testVerifier(t))
	if res.Ack.Outcome != envelope.OutcomeChunkIncomplete {
		t.Fatalf("outcome = %q", res.Ack.Outcome)
	}
}

func splitFragments(b []byte, n int) [][]byte {
	var out [][]byte
	size := (len(b) + n - 1) / n
	for i := 0; i < len(b); i += size {
		end := min(i+size, len(b))
		out = append(out, b[i:end])
	}
	return out
}

// §5.6 rule 1: fragments accumulate across frames and apply
// only when the complete set is assembled in chunk_index order — arrival
// order is irrelevant; frames stay unacked (Pending) until assembly.
func TestChunkedAssemblyOutOfOrder(t *testing.T) {
	_, dgst, manifest := testSet(44)
	store := NewMemStore()
	st := &State{}
	ap := &recordingApplier{}
	asm := NewChunkAssembler()

	frags := splitFragments(manifest, 3)
	for i, idx := range []uint32{2, 0, 1} {
		res := HandleDesiredStateWithChunks(context.Background(), "c1",
			&controlstreamv1.DesiredState{Revision: 44, Cluster: "c1", DigestSet: dgst,
				Chunks: []*controlstreamv1.Chunk{{ChunkIndex: idx, ChunkTotal: 3, Data: frags[idx]}}},
			st, store, ap, testVerifier(t), asm)
		if i < 2 {
			if !res.Pending || res.Ack != nil {
				t.Fatalf("fragment %d: want pending/no-ack, got %+v", idx, res)
			}
			continue
		}
		if res.Ack == nil || res.Ack.Outcome != envelope.OutcomeApplied || !res.Applied {
			t.Fatalf("complete set: want applied, got %+v", res)
		}
	}
	if len(ap.got) != 1 || ap.got[0].Key() != "agents.weftplane.io/AgentRelease/wp-ai/sre-assistant" {
		t.Fatalf("applied set = %v", ap.got)
	}
	if st.LastApplied != 44 {
		t.Fatalf("watermark = %d", st.LastApplied)
	}
}

// The accumulated-fragment budget (4 MiB) drops the buffer and acks
// chunk_incomplete; duplicate redelivery of an index must not double-count;
// after a drop a fresh set assembles cleanly.
func TestChunkAssemblerBudget(t *testing.T) {
	asm := NewChunkAssembler()
	pad := func(n int) []byte {
		b := make([]byte, n)
		if _, err := rand.Read(b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	frag := func(idx, total uint32, data []byte) *controlstreamv1.DesiredState {
		return &controlstreamv1.DesiredState{Revision: 7,
			Chunks: []*controlstreamv1.Chunk{{ChunkIndex: idx, ChunkTotal: total, Data: data}}}
	}
	if _, err := asm.Feed(frag(0, 3, pad(2<<20))); err != nil {
		t.Fatal(err)
	}
	if _, err := asm.Feed(frag(1, 3, pad(2<<20))); err != nil {
		t.Fatal(err)
	}
	if _, err := asm.Feed(frag(1, 3, pad(2<<20))); err != nil {
		t.Fatal(err) // duplicate index: no budget add
	}
	if _, err := asm.Feed(frag(2, 3, pad(1))); err == nil {
		t.Fatal("over-budget accumulation must error")
	}
	whole := []byte("whole-set")
	got, err := asm.Feed(frag(0, 1, whole))
	if err != nil || !bytes.Equal(got, whole) {
		t.Fatalf("post-drop reassembly = %q, %v", got, err)
	}
}

// Held-bytes accounting: a duplicate index REPLACES its fragment, so the
// budget must count the delta — counting first arrival only would let
// replacements grow held memory past the cap.
func TestChunkAssemblerBudgetReplacement(t *testing.T) {
	asm := NewChunkAssembler()
	frag := func(idx uint32, data []byte) *controlstreamv1.DesiredState {
		return &controlstreamv1.DesiredState{Revision: 11,
			Chunks: []*controlstreamv1.Chunk{{ChunkIndex: idx, ChunkTotal: 3, Data: data}}}
	}
	small := []byte("x")
	big := make([]byte, maxChunkedBytes)
	if _, err := asm.Feed(frag(0, small)); err != nil {
		t.Fatal(err)
	}
	if _, err := asm.Feed(frag(1, small)); err != nil {
		t.Fatal(err)
	}
	if _, err := asm.Feed(frag(0, big)); err == nil {
		t.Fatal("replacement growing held bytes past the budget must error")
	}
	if _, err := asm.Feed(&controlstreamv1.DesiredState{Revision: 12,
		Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 2, Data: []byte{}}}}); err == nil {
		t.Fatal("empty fragment must error (0-byte entries pad the map for free)")
	}
}

// Non-compliant hubs are refused past the §5.6 delivery window (16) rather
// than buffered; expiry frees slots again.
func TestChunkAssemblerPendingCap(t *testing.T) {
	asm := NewChunkAssembler()
	frag := func(rev uint64) *controlstreamv1.DesiredState {
		return &controlstreamv1.DesiredState{Revision: rev,
			Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 2, Data: []byte("x")}}}
	}
	for rev := uint64(1); rev <= 16; rev++ {
		if _, err := asm.Feed(frag(rev)); err != nil {
			t.Fatalf("revision %d refused: %v", rev, err)
		}
	}
	if _, err := asm.Feed(frag(17)); err == nil {
		t.Fatal("revision 17 must be refused at the cap")
	}
	now := time.Now()
	asm.now = func() time.Time { return now }
	now = now.Add(6 * time.Minute)
	if exp := asm.Expire(); len(exp) != 16 {
		t.Fatalf("expire = %d entries, want 16", len(exp))
	}
	if _, err := asm.Feed(frag(17)); err != nil {
		t.Fatalf("post-expiry refeed refused: %v", err)
	}
}

// Corrupt geometry (inconsistent chunk_total, index ≥ total) errors and
// drops the buffer.
func TestChunkAssemblerGeometry(t *testing.T) {
	asm := NewChunkAssembler()
	frag := func(idx, total uint32) *controlstreamv1.DesiredState {
		return &controlstreamv1.DesiredState{Revision: 9,
			Chunks: []*controlstreamv1.Chunk{{ChunkIndex: idx, ChunkTotal: total, Data: []byte("x")}}}
	}
	if _, err := asm.Feed(frag(0, 3)); err != nil {
		t.Fatal(err)
	}
	if _, err := asm.Feed(frag(0, 2)); err == nil {
		t.Fatal("inconsistent chunk_total must error")
	}
	if _, err := asm.Feed(frag(3, 3)); err == nil {
		t.Fatal("index ≥ total must error")
	}
}

// Incomplete sets expire (§5.6: expired partials never apply) — the caller
// acks chunk_incomplete and a redelivery starts fresh.
func TestChunkAssemblerExpiry(t *testing.T) {
	asm := NewChunkAssembler()
	now := time.Now()
	asm.now = func() time.Time { return now }
	if _, err := asm.Feed(&controlstreamv1.DesiredState{Revision: 5,
		Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 2, Data: []byte("x")}}}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(6 * time.Minute)
	if exp := asm.Expire(); len(exp) != 1 || exp[0] != 5 {
		t.Fatalf("expire = %v, want [5]", exp)
	}
	whole := []byte("whole")
	got, err := asm.Feed(&controlstreamv1.DesiredState{Revision: 5,
		Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 1, Data: whole}}})
	if err != nil || !bytes.Equal(got, whole) {
		t.Fatalf("post-expiry refeed = %q, %v", got, err)
	}
}

// Revision monotonicity runs BEFORE chunk buffering: a replayed applied
// revision re-acks applied without its fragments; a regression acks stale.
func TestChunkedReplayResolvesBeforeBuffering(t *testing.T) {
	_, dgst42, _ := testSet(42)
	st := &State{LastApplied: 42, LastDigest: dgst42}
	store := NewMemStore()
	ap := &recordingApplier{}
	frag := &controlstreamv1.DesiredState{Revision: 42, Cluster: "c1", DigestSet: dgst42,
		Chunks: []*controlstreamv1.Chunk{{ChunkIndex: 0, ChunkTotal: 2}}}
	res := HandleDesiredStateWithChunks(context.Background(), "c1", frag, st, store, ap, testVerifier(t), NewChunkAssembler())
	if res.Ack == nil || res.Ack.Outcome != envelope.OutcomeApplied || res.Pending {
		t.Fatalf("replay = %+v, want idempotent applied", res)
	}
	frag.Revision = 41
	res = HandleDesiredStateWithChunks(context.Background(), "c1", frag, st, store, ap, testVerifier(t), NewChunkAssembler())
	if res.Ack == nil || res.Ack.Outcome != envelope.OutcomeStaleRevision {
		t.Fatalf("stale = %+v", res)
	}
}

func mustManifest(t *testing.T, set render.Set) []byte {
	t.Helper()
	b, err := render.Manifest(set)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// errApplier fails ApplySet with a fixed error.
type errApplier struct{ err error }

func (e *errApplier) ApplySet(_ context.Context, _ []render.CR, _ uint64) ([]string, error) {
	return nil, e.err
}

// A canceled mid-apply sends no ack: the hub replays the unacked revision
// after redial (§5.6). rejected:schema would misreport a transient
// cancellation as a manifest fault.
func TestCanceledApplySendsNoAck(t *testing.T) {
	_, dgst, manifest := testSet(7)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"canceled", context.Canceled},
		{"deadline", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &State{}
			res := HandleDesiredState(context.Background(), "prod-eu-1",
				&controlstreamv1.DesiredState{Revision: 7, Cluster: "prod-eu-1", DigestSet: dgst, ManifestSet: manifest},
				st, NewMemStore(), &errApplier{err: tc.err}, testVerifier(t))
			if res.Ack != nil || !res.Pending {
				t.Fatalf("ack = %+v pending = %v, want no ack (replay after redial)", res.Ack, res.Pending)
			}
			if st.LastApplied != 0 {
				t.Fatal("watermark advanced on a canceled apply")
			}
		})
	}
}
