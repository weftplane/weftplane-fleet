# Usage-attribution identity chain

Contract for the platform requirement that token spend is attributed per
release within 5% of provider-reported usage. Three lanes contribute exactly
one fact each; nothing derives another lane's fact.

## Identity chain

| Fact | Owner | Field | Surface |
|---|---|---|---|
| Release subject | **Fleet** | AgentRelease digest (`sha256:<64hex>`) | the AgentRelease the AgentFleet rollout ships; perCluster status carries the revision |
| Release coordinates | **Fleet** | cluster name | `AgentFleet.spec.placement` targets → `perCluster[].cluster` |
| Usage rows | **Lens** | `lens.token_usage.release_digest`, `.release_cluster`, `.event_time`, `.token_source` | unified view (`internal/store/schema/002_token_usage.sql`) over `usage_records` + `llm.call` spans |
| Emitter copy | **Gateway** | `Record.Release metering.ReleaseRef{Cluster, Namespace, Name, Digest}` (`internal/metering`) on EVERY usage record, all three classes | gateway → lens ingest (route below) |

Invariants:

1. **release_digest is Fleet-owned.** The digest is minted by the release
   publish path; the emitter COPIES it verbatim and never derives it. Lens
   enforces the shape at the base table (`usage_records.release_digest
   check ^sha256:[0-9a-f]{64}$`); the gateway's `Release.Digest` is the same
   AgentRelease digest (schema-pinned pattern).
2. **Cluster identity is Lens-stamped server-side (on the span side)** from
   the OTLP binding; client claims are never trusted. The chain is
   exact-equality end to end: gateway `Record.Release.Cluster` = Lens
   `token_usage.release_cluster` = `spans.cluster` = Fleet
   `perCluster[].cluster` = a registered `iam.clusters` name. The attributed
   cluster name must equal the fleet perCluster id AND exist in
   `iam.clusters`. Same for the name/namespace triple:
   gateway `Record.Release.{Namespace,Name}` = Lens `release_namespace` /
   `release_name` = the AgentRelease coordinates.
3. **`token_source` sides are never summed.** `provider_reported` rows
   (usage-v1 records, `usage_source='provider-reported'`) are the accuracy
   bound's reference; `estimated` rows come from `llm.call` spans carrying
   `gen_ai.usage.*` AND from `class=model` usage records marked
   `usage_source='estimated'` (gateway failover path). The ≤5%
   bound is unaffected: it keys on the provider-reported side only.
4. **Dedup is Lens-internal (design-lens.md §5.3)**: request_id when present, else the
   per-side fallback key — `{trace_id}:{span_id}` on the span side,
   `'usage:' || id` on the record side. Set request_id on the usage record
   when the same call also emits an `llm.call` span so the call counts
   once.
5. **What Lens rejects vs what the measurement requires.** Lens enforces at
   both layers (base-table CHECKs + ingest validator): the enum domains
   (`class` ∈ model|mcp|a2a, `usage_source` ∈ provider-reported|estimated),
   the digest shape (`^sha256:[0-9a-f]{64}$`), and `tokens_in`/`tokens_out`
   ≥ 0. Release fields are presence-only — an empty string passes. The
   measurement's fixture OBLIGATIONS are stricter than lens enforcement: the
   fixture MUST carry `class=model`, `usage_source='provider-reported'`,
   and non-empty `release.cluster/namespace/name`; nothing rejects a
   record that omits them, so the eval harness checks its own fixtures.
6. **Gateway release identity is lease-sourced, never scraped.** The
   resolved LEASE carries the identity — the operator's token exchange
   mints against the AgentRelease identity the operator rendered (the
   gateway's `origin.Release`). Gateway reads NO pod labels/ownerRefs
   and runs no workload-CR informer — the Operator's fleet-revision rules
   (design-operator.md §5.6) are structurally respected: no fleet-revision
   handling anywhere on the gateway path.
7. **Population:** release fields populate only when the operator's token
   exchange resolves a lease (deny-by-default); the gateway omits release
   attribution rather than guessing. Records emitted outside that path
   (e.g. direct ingest fixtures) carry no lease-sourced release identity.

## Gateway emitter route

`POST {lens.ingestURL}/v1/ingest/usage` (lens-ingest service), bare JSON
array body, bearer ingest token (gateway env `WFP_LENS_INGEST_TOKEN`,
secret key `token`). The measurement fixture rides this exact route — no
other emitter path exists for usage records.

## Window join

- **Join key: `release_digest` + cluster + window** (recommended — both
  Lens tables carry release_digest and the AgentRelease digest is the
  measurement's actual subject). Fallback: plain cluster + window.
- **Time fields**: `token_usage.event_time` (usage side) /
  `spans.ts` (span side), timestamptz UTC.
- **Windows are Fleet-sourced facts** — Lens has no clock authority and
  must never derive a window. The eval harness owns the window it measures:
  fixture-level runs post fixtures at known times and evaluate over
  `[T, T+Δ]`; a live run opens the window at the perCluster
  revision-accept time and closes it at the next rollout/abort record for
  that cluster + release.
- **End timestamp:** `perCluster` status carries no end timestamp, and Fleet
  emits none (no status-schema change ships in v1.0.x). An exact
  machine-readable window end from fleet status would be a status-schema
  change — it rides a future change if the measurement demands it. The
  window end is derived from the next rollout/abort record; no wire or
  status change.
- **QueryDeployEvents stays DEFERRED** (both sides confirmed); Fleet
  implements no `QueryDeployEvents` handler in v1.0.x.

## Measurement structure

- **Attribution accuracy**: per-release delta ≤5% vs the
  provider-reported fixture over a fixed window. The fixture is
  wire-shaped usage-v1 POSTed through the live
  `POST /v1/ingest/usage` route with the bearer `lens-ingest-token`
  (202-accepted followed by a row in `lens.usage_records`) —
  no synthetic totals, no SQL loader;
  the fixture rides the exact chain the measurement evaluates.
- **Canary-abort loop**: 5% rolling canary (`AgentFleet`
  targetPercent 5), judgment-driven abort via the restart-durable
  annotation path (design-fleet.md §3.3), abort manual (wftctl).

## Fixtures

The fixture set is `api/fixtures/usage-v1/` + `api/schemas/usage-v1.json`
in the Lens repository. Requirements per record are invariants 3–5 above.
