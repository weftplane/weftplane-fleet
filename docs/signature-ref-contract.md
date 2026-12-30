# SignatureRef Contract — cosign verification of the fleet digest-set at the agent

> Fleet contract record. Implementation is governed by the signing decision
> in [docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)
> (§7.5, §12) and the platform signature-verification and air-gap
> requirements ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md)).
> This document pins the exact bytes so fleet (signer), agent (verifier),
> and any future re-implementation can never drift.

## 1. Threat and close

`DigestVerifier.VerifySet` (agent apply path) recomputes `render.DigestSet`
from the received manifests and compares against the received digest-set —
self-consistency only. A principal that can write the fleet state ConfigMap
can serve a self-consistent poisoned payload and the agent applies it (the
state-ConfigMap privilege path).

The close is the signing design end-to-end: fleet signs the canonical digest-set
(+ revision + cluster) at ship time; the signature travels the idle wire
slot; the agent verifies it against a chart-pinned trust root BEFORE apply,
fail-closed. The state ConfigMap remains namespace-readable and secret-free; it now
carries an unforgeable attestation alongside the payload it attests.

## 2. What is signed — canonical signing string (BYTE-EXACT PIN)

Three components, concatenated with `0x0A` separators, UTF-8, no BOM, no
trailing terminator:

```
signing-string := digest-set || 0x0A || revision-ascii || 0x0A || cluster
```

**digest-set** — exactly the string returned by `render.DigestSet`
(internal/render/render.go):

- Entries: `<group>/<kind>/<namespace>/<name>:<hex>`.
- `<group>/<kind>` from the CR's apiVersion (core-group CRs use an empty
  group, i.e. a leading `/`); `<namespace>/<name>` from metadata.
- `<hex>`: 64 lowercase hex characters — `sha256` over the CR's
  `CanonicalYAML()` bytes (yaml.v3, keys sorted, 2-space indent).
  Normative anchor: the hashed bytes are defined by
  `render.CanonicalYAML` — vendor it, never re-implement it.
  Descriptively: yaml.v3 emits map keys in its own numeric-aware natural
  order — NOT the byte-wise order used for entry sorting above — and each
  document ends with the encoder's trailing newline; both are part of the
  hashed bytes.
- Ordering: entries sorted ascending by `Key()` (= `group + "/" + kind +
  "/" + namespace + "/" + name`), byte-wise string comparison.
- Join: single `0x0A` between entries. **No trailing `0x0A`.**

**revision-ascii** — the per-cluster fleet revision (design-fleet.md §5.5
counter) in minimal decimal ASCII (no leading zeros, no sign; zero is `0`).

**cluster** — the target cluster name (the `iam.clusters` name; the same
identity the hub already re-checks against the relayed agent cert on
StatusIngest).

The signed digest over this string rides the simple-signing critical
section as `critical.image.docker-manifest-digest` =
`sha256:<64 lowercase hex chars of sha256(signing-string)>`, and
`critical.identity.docker-reference` = `fleet/<namespace>/<fleetName>`
(informational). `critical.type` = `https://weftplane.io/fleet-digest-set/v1`.

**No-split ambiguity note.** Nothing ever parses the concatenation: the
verifier REBUILDS the signing string from the three separately-typed values
it already holds — the wire `digestSet`, the wire `revision` (uint64), and
its own registered cluster identity (the agent's configured cluster name,
already enforced equal to the payload cluster by the per-cluster
authorization check) — hashes
the rebuild, and compares to the bundle's critical digest.
The received digestSet is simultaneously the string bound by the signature
and the string `VerifySet` checks against the applied manifests, so any
byte-shift between fields fails the hash.

**Replay/downgrade.** The signature binds revision + cluster, so a captured
(sig, digestSet) pair is only valid for that exact (cluster, revision). A
downgrade (writing an older payload+sig back into the store) is closed by
the existing stale-revision guard (`rejected:stale_revision`) at the agent.

## 3. Who signs

The fleet controller, in-process, inside the per-cluster ship loop — one
bundle per (cluster, revision), computed at ship time from the exact
digestSet that is published. The render digest-set does not exist until
fleet composes it (AgentDefinition referents and fleet-revision stamps are
fleet-side), so registry/operator cannot be the signer of the set; the
registry remains the artifact-digest authority (unchanged). Bundle format:
sigstore bundle v0.3 (DSSE over PAE), per the ruled canonical contract.
Preferred key: ed25519 (the registry verifier also accepts ECDSA-ASN1 and
RSA-PKCS1v15). The private key comes from the existing `signingKey` secret
mount (charts/fleet — volume-mounted, never env/argv, 0400).

Fleet NEVER blocks a ship on signing failure: a missing/unreadable key logs
loudly and ships with an empty signature_ref. Enforcement lives at the
agent's policy — a misconfigured key is fail-closed end-to-end (pinned
agents refuse; the wave gate then freezes visibly, which is the correct
posture for a broken signing chain).

## 4. Wire and durability (no proto change)

- `signature_ref` rides field 4 on BOTH messages — `DesiredState.signature_ref`
  (controlstreamv1) and `GetCurrentResponse.signature_ref` (fleetinternalv1)
  — plumbed and currently empty.
- `Store.Publish`/`Store.Current` carry the signature; `persistedEntry`
  gains a `SignatureRef` field so the state-ConfigMap republish after restart
  still serves it. The signature is computed once per ship and served on
  every GetCurrent poll.
- `TestC7WireContractFrozen` untouched.

## 5. Agent verification

The extension point is named at agent apply.go ("cosign signature check
over the set — keyed by DesiredState.signature_ref"). The verifier:

- **Vendored verbatim** from the registry's `internal/verify` core (PAE +
  DSSE verify + signature verify, ~100 lines, no SDK) — the same drift
  guard as the C7 proto vendoring: a byte-identical copy cannot drift from
  the live-proven implementation. Keyring mode ONLY: no Rekor/tlog, no
  network (air-gap, zero Fulcio/Rekor dependency).
- Trust root: public key pinned in the AGENT chart, mounted `0400` from
  Secret `signerKeys.secretName` — provisioned alongside the chart, never
  hub-delivered (the hub channel is the attack surface; same posture as the
  pinned platform CA). Dual-key rotation: the Secret carries `{current, next}`;
  fleet signs with current during the 30-day overlap; the verifier accepts
  either (design-fleet.md §7.5).
- Verify pre-apply at the named extension point; memoize per
  (cluster, revision, digestSet-hash) so hub redeliveries and the
  pre/post-apply double-call hit the cache. ed25519 verify is ~50-100µs;
  performance is not a driver.

## 6. Fail-closed semantics and the ack outcome

- Missing/invalid signature while a trust root is pinned: refuse apply,
  ack `rejected:signature`, emit a truthful condition
  (SignatureUnverified family), report a violation on the
  violation-reporting channel. Never silent, never best-effort-apply.
- `rejected:signature` is ALREADY in the ruled outcome taxonomy
  (controlstreamv1 Ack comment: `"applied" | "rejected:stale_revision" |
  "rejected:signature" | ...`) — no contract change. Hub tolerance
  confirmed in core: `AckDesiredState` records unknown outcomes
  (`sanitizeAckOutcome` refuses only garbled "applied" variants), only
  `"applied"` advances last_acked_revision, and non-applied outcomes
  re-enter redelivery on reconnect — so a failed verification frees the
  delivery-window slot and remains retryable (a re-ship with a fixed key
  applies normally). No core change ships for this contract.
- No trust root pinned (bare dev/laptop): today's behavior plus a loud
  WARN on every signature-bearing delivery (enforce-when-pinned;
  strict-always is a values flip, not a code fork). The flip exists in
  v1.0.x: chart value `signerKeys.strict: true` (agent flag
  `-strict-signatures`) refuses every delivery while no trust root is
  pinned — nothing can verify without one — and returns the normal
  `rejected:signature` outcome. Pinned agents always enforce regardless of
  the flag; the default (`false`) preserves observe mode.

## 7. Verification matrix

- Unit pins: verify-fail → no apply + rejected:signature; missing sig with
  pinned root → same; no root → observe+WARN path; tampered bundle (one
  flipped PAE byte) → fail; cache-hit path; downgrade replay →
  stale_revision.
- Cross-verifier fixture: one test-vector bundle verifies under BOTH the
  vendored agent verifier and the registry's `bundle.Verify` (rides the
  agent batch; the vendored copy makes drift structural, the fixture makes
  it visible).
- Poison leg: tampering the store's digest-set line must produce agent
  refusal + condition + violation frame, no apply, window slot freed;
  restore → applies.

## 8. Provenance

- docs/design-fleet.md (§7.5, §12): cosign key-pair over the canonical
  digest-set (+ revision + cluster); private key volume-mounted in Fleet;
  public key pinned in the agent chart; dual-key 30-day rotation overlap;
  air-gap with zero Fulcio/Rekor dependency.
- Registry verifier: weftplane-registry internal/verify/bundle.go +
  dsse.go (payloadAttests checks critical.image.docker-manifest-digest —
  the exact field this contract populates).
- Live signer reference: weftplane-cli internal/registry SignManifest
  (simple-signing payload over PAE, bundle v0.3).
- Wire slots: fleetinternalv1 GetCurrentResponse field 4;
  controlstreamv1 DesiredState field 4; Ack outcome taxonomy comment.
