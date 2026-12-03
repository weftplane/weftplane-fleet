package agent

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	controlstreamv1 "github.com/weftplane/weftplane-fleet/internal/controlstreamv1"
	"github.com/weftplane/weftplane-fleet/internal/envelope"
	"github.com/weftplane/weftplane-fleet/internal/render"
)

// ViolationError marks an identity failure: the frame's cluster does not match
// the authenticated identity. The frame is dropped, reported, and hub-side
// denied+audited (§5.4).
type ViolationError struct{ Msg string }

func (e *ViolationError) Error() string { return e.Msg }

// ApplierResult is the outcome of one verify→apply→ack pass.
type ApplierResult struct {
	Ack       *controlstreamv1.Ack
	Violation string // non-empty: S1.3 violation, frame dropped + reported
	Applied   bool
	// Pending: the revision is not yet ackable. Two producers: (1) a
	// chunked revision with fragments still missing — the frames stay
	// unacked until assembly completes (§5.6 rule 1, one delivery-window
	// slot per chunked revision); (2) an apply canceled mid-flight
	// (redial or deadline) — the outcome taxonomy has no cancel label, so
	// the pass reports Pending and the frames stay unacked. In both cases
	// the hub redelivers after the restart.
	Pending bool
	// SignatureViolation, when non-empty, records a rejected:signature
	// refusal (§6): the ack is still delivered — the window slot
	// frees and the hub may re-ship after a key fix — and the refusal is
	// reported on the violation channel without dropping the stream.
	SignatureViolation string
}

// maxChunkedBytes is the client-side budget on one chunked revision's
// accumulated fragments (the 4 MiB absolute per-cluster
// budget; the hub additionally refuses > 1 MiB per frame).
const maxChunkedBytes = 4 << 20

// maxPendingRevisions caps concurrently buffered chunked revisions. The
// §5.6 delivery window is ≤16 unacked revisions, so anything past this is
// a non-compliant hub — refuse the new revision (chunk_incomplete) rather
// than buffer it.
const maxPendingRevisions = 16

// chunkAssembly buffers the fragments of one chunked revision.
type chunkAssembly struct {
	total  uint32
	recv   map[uint32][]byte
	bytes  int
	seenAt time.Time
}

// ChunkAssembler accumulates chunked desired-state fragments across frames
// (§5.6 rule 1) and assembles them in chunk_index order. Volatile by
// design — a 4 MiB partial set cannot fit the 256 KiB durable-state
// ConfigMap, and chunk frames stay unacked until assembly, so a restart
// just means the hub redelivers.
type ChunkAssembler struct {
	mu      sync.Mutex
	pending map[uint64]*chunkAssembly
	expiry  time.Duration
	now     func() time.Time
}

func NewChunkAssembler() *ChunkAssembler {
	return &ChunkAssembler{pending: map[uint64]*chunkAssembly{}, expiry: 5 * time.Minute, now: time.Now}
}

// Feed adds one frame's chunks for a revision. Returns the assembled
// manifest when the set is complete; incomplete sets return nil manifest
// with no error (caller sends no ack). A corrupt or over-budget set is
// dropped and reported as an error — the caller acks chunk_incomplete and
// the buffer is discarded.
func (a *ChunkAssembler) Feed(ds *controlstreamv1.DesiredState) (manifest []byte, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sweep()
	asm, ok := a.pending[ds.Revision]
	if !ok {
		if len(a.pending) >= maxPendingRevisions {
			return nil, fmt.Errorf("too many pending chunked revisions (cap %d)", maxPendingRevisions)
		}
		asm = &chunkAssembly{recv: map[uint32][]byte{}, seenAt: a.now()}
		a.pending[ds.Revision] = asm
	}
	for _, c := range ds.Chunks {
		if c.ChunkTotal == 0 {
			delete(a.pending, ds.Revision)
			return nil, fmt.Errorf("chunk_total unset")
		}
		if len(c.Data) == 0 {
			delete(a.pending, ds.Revision)
			return nil, fmt.Errorf("empty chunk fragment (index %d)", c.ChunkIndex)
		}
		if asm.total == 0 {
			asm.total = c.ChunkTotal
		}
		if asm.total != c.ChunkTotal || c.ChunkIndex >= c.ChunkTotal {
			delete(a.pending, ds.Revision)
			return nil, fmt.Errorf("inconsistent chunk geometry")
		}
		// The budget tracks HELD bytes: a duplicate index REPLACES its
		// fragment, so only the delta is new — counting first arrival only
		// would let replacements grow held memory past the budget.
		if old, dup := asm.recv[c.ChunkIndex]; dup {
			asm.bytes += len(c.Data) - len(old)
		} else {
			asm.bytes += len(c.Data)
		}
		if asm.bytes > maxChunkedBytes {
			delete(a.pending, ds.Revision)
			return nil, fmt.Errorf("chunked revision exceeds %d byte budget", maxChunkedBytes)
		}
		asm.recv[c.ChunkIndex] = c.Data
	}
	if asm.total == 0 || uint32(len(asm.recv)) < asm.total {
		return nil, nil
	}
	delete(a.pending, ds.Revision)
	out := make([]byte, 0, asm.bytes)
	for i := uint32(0); i < asm.total; i++ {
		out = append(out, asm.recv[i]...)
	}
	return out, nil
}

// Expire drops any incomplete assembly that has outlived its window; the
// caller acks those revisions rejected:chunk_incomplete (§5.6: incomplete
// or expired partial sets never apply).
func (a *ChunkAssembler) Expire() []uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sweep()
}

func (a *ChunkAssembler) sweep() []uint64 {
	var expired []uint64
	for rev, asm := range a.pending {
		if a.now().Sub(asm.seenAt) > a.expiry {
			expired = append(expired, rev)
			delete(a.pending, rev)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i] < expired[j] })
	return expired
}

// HandleDesiredState runs F-fleet-3 on one DesiredState. Ordering is binding:
// identity check → revision monotonicity → chunk assembly → verification →
// apply → applied-set confirmation → ack. A failed apply acks with a reason
// and does not advance the watermark.
func HandleDesiredState(
	ctx context.Context,
	authenticatedCluster string,
	ds *controlstreamv1.DesiredState,
	st *State,
	store StateStore,
	applier Applier,
	verifier Verifier,
) ApplierResult {
	return HandleDesiredStateWithChunks(ctx, authenticatedCluster, ds, st, store, applier, verifier, nil)
}

// HandleDesiredStateWithChunks is HandleDesiredState with a chunk
// assembler; nil assembler means chunked frames are rejected
// chunk_incomplete (§5.6 rule 1: never partial-apply).
func HandleDesiredStateWithChunks(
	ctx context.Context,
	authenticatedCluster string,
	ds *controlstreamv1.DesiredState,
	st *State,
	store StateStore,
	applier Applier,
	verifier Verifier,
	assembler *ChunkAssembler,
) ApplierResult {
	ack := func(outcome string) ApplierResult {
		return ApplierResult{Ack: &controlstreamv1.Ack{Revision: ds.Revision, Outcome: outcome}}
	}

	// 1. Identity check: payload cluster must equal the authenticated
	// cluster (the envelope source check ran at frame intake, §5.4).
	if ds.Cluster != authenticatedCluster {
		return ApplierResult{Violation: fmt.Sprintf("desired state for cluster %q received by %q", ds.Cluster, authenticatedCluster)}
	}
	// 2. Revision monotonicity: a revision ≤ last applied is rejected
	// without applying — except the exact applied revision with the same
	// digest-set: the crash-mid-apply replay is an idempotent no-op (§5.6.6),
	// re-acked applied so the hub advances its watermark. This runs BEFORE
	// chunk buffering so stale/replayed chunked revisions resolve without
	// waiting for their fragments.
	if ds.Revision <= st.LastApplied {
		if ds.Revision == st.LastApplied && ds.DigestSet == st.LastDigest {
			return ack(envelope.OutcomeApplied)
		}
		return ack(envelope.OutcomeStaleRevision)
	}
	// 3. Chunked delivery: apply only on the complete set (§5.6 rule 1).
	// manifest_set present ⇒ the complete set rides this frame; otherwise
	// fragments accumulate until the set is whole.
	manifest := ds.ManifestSet
	if len(manifest) == 0 && len(ds.Chunks) > 0 {
		if assembler == nil {
			return ack(envelope.OutcomeChunkIncomplete)
		}
		joined, err := assembler.Feed(ds)
		if err != nil {
			return ack(envelope.OutcomeChunkIncomplete)
		}
		if joined == nil {
			return ApplierResult{Pending: true}
		}
		manifest = joined
	}
	crs, err := render.ParseManifest(manifest)
	if err != nil {
		return ack(envelope.OutcomeSchema)
	}
	// 4. Verification precedes any apply, fail closed: digest-set
	// recompute + the signature layer. A refusal acks
	// rejected:signature — the window slot frees and the hub may re-ship
	// after a key fix (§6) — and is reported on the violation channel
	// without dropping the stream.
	if err := verifier.Verify(ds.DigestSet, ds.Revision, authenticatedCluster, ds.SignatureRef, crs); err != nil {
		res := ack(envelope.OutcomeSignature)
		res.SignatureViolation = err.Error()
		return res
	}
	// 5. SSA apply, field manager weftplane-agent (§3.4.3).
	keys, err := applier.ApplySet(ctx, crs, ds.Revision)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// Canceled mid-apply: no ack at all — the hub replays the
			// unacked revision after redial (§5.6). rejected:schema would
			// misreport a transient cancellation as a manifest fault.
			return ApplierResult{Pending: true}
		}
		return ack(envelope.OutcomeSchema) // apply failure: no ack advance; failed applies are redelivered on (re)connect
	}
	// 6. Confirm the applied set matches the signed digest-set —
	// else no ack, SyncFailed surfaces via the workload Operator. The
	// signature layer is a memo hit for the same (cluster, revision,
	// digestSet); only the applied-set recompute can fail here.
	if err := verifier.Verify(ds.DigestSet, ds.Revision, authenticatedCluster, ds.SignatureRef, appliedSet(crs, keys)); err != nil {
		return ack(envelope.OutcomeSchema)
	}
	// 7. Local state is recorded only after success (§5.6.6). A transient
	// state-CM write failure gets a bounded retry BEFORE the ack: acking
	// applied with a stale durable record means the hub will not redeliver
	// (only non-applied outcomes replay), so the retry closes the common
	// window cheaply. Exhausted retries keep that semantics — the workload
	// is applied but the durable record is stale, and local state self-heals
	// on the next shipped revision.
	st.LastApplied = ds.Revision
	st.LastDigest = ds.DigestSet
	st.AppliedSet = keys
	var saveErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		}
		if saveErr = store.Save(ctx, st); saveErr == nil {
			break
		}
	}
	if saveErr != nil {
		return ack(envelope.OutcomeApplied)
	}
	return ApplierResult{Ack: ack(envelope.OutcomeApplied).Ack, Applied: true}
}

func appliedSet(crs render.Set, keys []string) render.Set {
	if len(keys) == 0 {
		return crs
	}
	keep := map[string]bool{}
	for _, k := range keys {
		keep[k] = true
	}
	var out render.Set
	for _, cr := range crs {
		if keep[cr.Key()] {
			out = append(out, cr)
		}
	}
	return out
}
