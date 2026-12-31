# Weftplane Fleet — Design

> Design record for weftplane-fleet. Platform-wide context: [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md). Sibling records: [design-core.md](https://github.com/weftplane/weftplane-core/blob/main/docs/design-core.md), [design-operator.md](https://github.com/weftplane/weftplane-operator/blob/main/docs/design-operator.md), [design-gate.md](https://github.com/weftplane/weftplane-gate/blob/main/docs/design-gate.md), [design-gateway.md](https://github.com/weftplane/weftplane-gateway/blob/main/docs/design-gateway.md), [design-lens.md](https://github.com/weftplane/weftplane-lens/blob/main/docs/design.md).

---

## 1. Purpose

Fleet (`weftplane-fleet` repo) is the multi-cluster placement and rollout component. Per [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §6.1 it owns the **cluster registry for placement, rollout across clusters, and Weft Agent lifecycle**, and per the design-platform contract index it owns contract **C7**: the Weft Agent registration + control-stream protobuf. This document fixes four things no other document may redefine:

1. **The AgentFleet controller** — placement of a source `AgentRelease` across Fleet-registered clusters (label selectors + per-cluster overrides), staged rollout waves, abort, and per-cluster status aggregation into `AgentFleet.status.perCluster` (schema: `design-operator.md` §4.7).
2. **The Weft Agent** (`weftplane-agent`) — the egress-only connector deployed in each workload cluster (T2/T3): bootstrap/join, rendered-manifest apply with signature verification (§7.5), status/log fan-in, and local state + resume. It has **no inbound ports** — the platform trust-boundary rule ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §4) is a hard requirement.
3. **C7 — the control-stream protocol**: transport, registration handshake, per-cluster credential authn, message envelope (CloudEvents `io.weftplane.*` + `wefteventversion`), monotonic per-cluster revisions, back-pressure/disconnect/reconnect/resume (§5).
4. **The delivery seam between Fleet and Core's hub**: Core's hub (`design-core.md` §3.3) is the endpoint and the delivery log; Fleet is the producer of per-cluster desired state. The direction of all Fleet↔Core traffic is fixed in §5.9 and honors the `design-core.md` rule that Fleet never calls Core (scoped to desired-state dispatch; the single documented exception is the Gate pre-flight path, §5.9).

Trust posture is inherited from [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §4: the network is untrusted, workload clusters are egress-only, authorization is deny-by-default at every enforcement point ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §8), and a Weft Agent authenticated as cluster X may receive desired state only for X and publish status only for X (per-cluster authorization, §5.1).

Non-goals: Fleet does not evaluate policy (Gate, C5 — Fleet only *sequences* on pre-flight verdicts), does not store artifacts (Registry), does not render runtime children (the workload-cluster Operator does, per `design-operator.md` §3.5), and never executes anything (a platform non-goal).

## 2. Goals and Non-Goals

### 2.1 Goals

| # | Goal |
|---|---|
| G-F1 | Place any `AgentRelease` (by digest pin, [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §5.1) onto the cluster set selected by an `AgentFleet`, with per-cluster overrides merged deterministically. |
| G-F2 | Deliver per-cluster desired state with monotonic revisions: no lost updates, no regressions, resume across agent restarts and hub replica churn (SLO: control-stream propagation p95 < 2 s end-to-end, [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §11). |
| G-F3 | Enforce per-cluster authorization end-to-end: per-cluster authz on both hub and agent, agent SA restricted to `wp-*` namespaces with no secret reads and no cluster-scoped writes. |
| G-F4 | Guarantee that nothing is applied in a workload cluster without signature verification over the exact digest-set (§7.5), and nothing ships without the Gate pre-flight (design-gate.md §6.6). |
| G-F5 | Roll out in waves (all-at-once / rolling / canary), gate on per-cluster `Ready`, and abort — automatically on Ready-condition regression, manually via `wftctl fleet abort` — by shipping **new** revisions, never by mutating applied state in place. |
| G-F6 | Keep the Weft Agent egress-only and minimal: zero inbound ports, no Service, exec probes only, metrics pushed on the control stream. |
| G-F7 | Publish C7 as a versioned protobuf + CloudEvents contract with conformance tests consumable by Core (`design-core.md` §8 hub conformance row) and by the agent. |

### 2.2 Non-Goals

| # | Non-goal | Reason / owner |
|---|---|---|
| NG-F1 | Policy evaluation or approval logic | Gate (C5). Fleet consumes verdicts and refuses to ship denied revisions (§5.9); it never interprets policy. |
| NG-F2 | Rendering runtime children (Deployments, kagent CRs) | The workload-cluster Operator renders from the delivered CRs (`design-operator.md` §3.5); Fleet renders only the per-cluster **CR set**. |
| NG-F3 | Hosting the control-stream endpoint, credential store, or shard ring | Core (`design-core.md` §3.1 Hub). C7 defines the wire; Core defines the endpoint, ring, and fan-in. |
| NG-F4 | Telemetry ingestion or cost metering | Lens (C9). Agents emit OTel directly to Lens collectors; the control stream carries only status/health/log frames. |
| NG-F5 | Cluster identity, bootstrap-token custody, revocation lists | Core (`design-core.md` §4.1 `iam.clusters`, §6.6). Fleet keeps a placement projection (§4.3). |
| NG-F6 | OCM / Sveltos / Rancher integration | Evaluated and rejected (§12); intentionally deferred in v1.0.x — may be revisited as delivery adapters in a future release. |
| NG-F7 | AgentWorkflow / cross-cluster orchestration of workflows | Intentionally deferred / out of scope for v1.0.x ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) non-goals); no orchestration code ships. |

## 3. Architecture

### 3.1 Component decomposition

```
   MANAGEMENT CLUSTER                                        WORKLOAD CLUSTER (×N, T2/T3)
┌────────────────────────────────────────────┐   ┌────────────────────────────────────────────┐
│  apiserver (agents.weftplane.io)           │   │  apiserver                                 │
│   AgentFleet · AgentRelease · …            │   │   per-cluster CRs (fleet-revision stamped) │
│        │ watch            ▲ status         │   │        ▲ SSA apply        │ render children│
│        ▼                  │ (Placed)       │   │        │                  ▼               │
│  ┌─────────────────────────────────────┐   │   │  ┌──────────────────┐  ┌────────────────┐ │
│  │ weftplane-fleet (controller)        │   │   │  │ weftplane-agent  │  │ weftplane-     │ │
│  │  placement · waves · abort · render │   │   │  │ (egress-only)    │  │ operator       │ │
│  │  digest-set + cosign sign (§7.5)    │   │   │  │  verify → apply  │  │ (renders kagent│ │
│  └───┬──────────────────▲──────────────┘   │   │  │  ack/status/logs │  │  /custom-agent)│ │
│      │ 9443 mTLS        │ 9443 mTLS        │   │  └───┬──────────┬─────┘  └────────────────┘ │
│      ▼ (preflight via   │ (delivery pull,  │   │      │ egress   │ egress                    │
│      │  Core, §5.9)      │ StatusIngest,   │   │      │ 9443     │ 443 (apiserver,           │
│  ┌───┴──────────────────┴──────────────┐   │   │      │ (hub)    │  DNS, kubelet logs)       │
│  │ weftplane-core: hub (C7 endpoint),  │◀──┼───┼──────┘          └───────────────────────────│
│  │ ring, agent_desired_state log,      │   │   │  no Service, no containerPorts,             │
│  │ iam.clusters, status fan-in         │   │   │  exec probes only (G-F6)                    │
│  └─────────────────────────────────────┘   │   └────────────────────────────────────────────┘
└────────────────────────────────────────────┘
```

| Module | Responsibility | Interfaces |
|---|---|---|
| Placement engine | Resolve `clusterSelector` against the Fleet cluster registry (§4.3), merge per-cluster overrides, emit the target set | §3.2 |
| Render + sign | Produce the per-cluster CR set (deterministic, §5.5), compute the digest-set (`design-operator.md` §5.5), cosign-sign it with the platform key (§7.5) | §7.5 |
| Rollout controller | Waves, pauses, abort, per-cluster revision assignment (monotonic, §5.5) | §3.3 |
| Fleet internal API | ConnectRPC service for Core: delivery pull, status ingest, cluster-registry sync (§5.9); outbound client to Core for the Gate pre-flight (§5.9) | C7-companion |
| Weft Agent | Bootstrap/join, verify + SSA-apply per-cluster CR sets, ack/status fan-in, log proxy, cert renewal, local state + resume | §3.4, §5 |

**Topology placement** ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §7): Fleet's controller runs in the management cluster (T2/T3). T1 deployments do not use Fleet: placement is the local Operator's (`design-operator.md` §4.11 `Placed`, standalone/T1 row) and an `AgentFleet` created in T1 is rejected by CEL with `fleetRequiresT2` (Fleet not installed ⇒ the CR is inert-but-present, `design-operator.md` §4.8 pattern). The Weft Agent runs only in workload clusters. In the default/umbrella install Fleet runs in `weftplane-system` and watches `AgentFleet`s there, while Core creates source `AgentRelease`s in project namespaces (`wp-{ws}-{proj}-{hash8}`); an `AgentFleet` therefore points at a source release in another namespace with `spec.releaseRef.name` plus the optional `weftplane.io/release-namespace` annotation (§3.2), and Fleet resolves that source read-only across namespaces (§7.2). Rendered CRs keep their source `metadata.namespace` (`wp-*`); the AgentFleet namespace owns fleet status, events, persistence, keys, and finalizers only.

### 3.2 Placement engine

Inputs: `AgentFleet.spec` (`design-operator.md` §4.7) — `releaseRef` (source `AgentRelease` name), resolved in the source namespace: `AgentFleet.metadata.annotations["weftplane.io/release-namespace"]` when present and non-empty, otherwise the AgentFleet namespace. The annotation is an untrusted pointer validated as a DNS-1123 label (`[a-z0-9]([-a-z0-9]*[a-z0-9])?`, 1–63 chars); an invalid value fails closed (§3.2 rule 6). Placement's source identity is resolved source namespace + `releaseRef.name`; composed/rendered CRs keep each source CR's `metadata.namespace` (`wp-*` project namespaces), while fleet status, events, persistence, keys, and finalizers remain scoped to the AgentFleet namespace. Other inputs: `placement.clusterSelector` (label selector), `placement.overrides[]` (`clusterName` + `values`, same `ValueSource` shape as `AgentRelease.spec.values`), `placement.strategy`.

Rules (binding):

1. **Selector scope.** `clusterSelector` matches against the **Fleet cluster registry** — the placement projection of Core's `iam.clusters` (name + labels + status), synchronized per §4.3. A cluster participates in placement only when its registry entry is `connected` or `registered` (never `retired`/revoked). Clusters `unreachable` > 24 h are excluded from *new* placements but keep their last applied revision (no implicit removal).
2. **`target.cluster` is never an `AgentRelease` field**: Core routes a deploy with `target.cluster` by creating/patching an `AgentFleet` (`design-core.md` §5.3); the source `AgentRelease.spec` carries no cluster field. Fleet derives per-cluster objects; it never rewrites the source release.
3. **Determinism.** Placement is a pure function of (AgentFleet generation, resolved source snapshot — namespace/name/digest/runtime/values and source CR set including referents with server-generated fields stripped — override set, registry snapshot): same inputs ⇒ byte-identical per-cluster CR set. Overrides merge into `spec.values` by key; an override may not change `spec.artifact.digest` (per-cluster artifact divergence is a **new** AgentFleet, not an override — CEL on `AgentFleet`: `override.values` only).
4. **Render budget.** The per-cluster CR set is bounded: 1 MiB per desired-state message (§5.6) and a 4 MiB absolute render budget per cluster (larger ⇒ `PlacementFailed reason=RenderBudgetExceeded`, event on the AgentFleet, no partial delivery).
5. **Joining clusters.** A cluster added to the selector mid-rollout receives the *current* fleet revision (not replayed historical waves) and is marked in `status.perCluster` as `joined: true`; its first revision is assigned from the same per-cluster monotonic sequence.
6. **Ownership marker (Core-enforced).** `AgentFleet.metadata.annotations["weftplane.io/workspace"]` is the Core-owned owning-workspace UUID marker; Core enforces AgentFleet ownership from this annotation only — never from release-name or namespace inference. On each reconcile Fleet reads the source `AgentRelease` from the resolved source namespace (`weftplane.io/release-namespace` DNS-1123 label when non-empty, otherwise the AgentFleet namespace) and mirrors the Core-stamped marker from `AgentRelease.metadata.annotations["weftplane.io/workspace"]` onto the AgentFleet in its own namespace with a key-scoped JSON merge patch (`types.MergePatchType`) that never touches Core-owned `agents.weftplane.io/fleet-abort`, the `weftplane.io/release-namespace` pointer, or other metadata: a canonical lowercase UUID (`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`) is copied; a release that exists without a marker, or with a non-canonical marker, removes only the Fleet-mirrored key (`null`) when present; an empty `spec.releaseRef.name` or a source-release NotFound likewise removes only the Fleet-mirrored key when present (fail closed — no stale ownership survives release deletion/revocation); a matching value is a no-op (no reconcile loop); an invalid `weftplane.io/release-namespace` value is treated as an absent marker (warning logged, only the Fleet-mirrored key removed when present) and reconcile fails with a clear error before any source lookup against the AgentFleet namespace (fail closed — never falls back); genuinely non-NotFound source-release read errors (e.g. 5xx, 403, timeout) are logged and leave the existing annotation untouched — a documented revocation-lag residual until a later reconcile read succeeds, trading delayed fail-closed against deleting ownership on non-NotFound API errors (removing on all read errors would be the strict fail-closed alternative).

### 3.3 Rollout controller

The rollout controller turns a new AgentFleet generation (or a change to the source fingerprint — resolved source namespace/name/digest/runtime/values or source CR set including referents, server-generated fields stripped) into **one monotonic per-cluster revision** per target cluster (§5.5), then walks the strategy. On a same-generation source refresh, Fleet rebuilds the full placement `Source` and recomputes per-cluster target values from the refreshed source plus AgentFleet overrides (preserving target/wave membership); an unchanged source fingerprint does not reship, while any fingerprint change triggers the `shipWave0` reship path (including fresh-rollout/abort semantics).

- **Strategies** (`design-operator.md` §4.7): `all-at-once` (one wave, all targets), `rolling` (steps of `targetPercent` with `pauseDuration`), `canary` (rolling whose first step is a single cluster — lowest stable index in the target set — acting as the canary).
- **Wave gating.** A wave ships only when every cluster of the previous wave reports the revision applied + verified + `Ready=True` from the workload cluster (via status fan-in, §5.9), or — time-based fallback — when its `pauseDuration` elapses **and** every prior-wave cluster has either (a) reported the revision applied+Ready, or (b) been marked `unreachable` by the hub (45 s heartbeat deadline, §5.4); the latter emits a warning Event `WaveAdvancedUnverified{clusters}` and counts toward auto-abort hysteresis. Status merely absent (not reported, not yet `unreachable`) blocks the fallback; the regression gate is authoritative when reports exist.
- **Auto-abort (default-on).** If any cluster reports `Ready=False` (or `SyncFailed`) for the *new* revision within the abort window (default: until the next wave completes), the rollout halts: pending waves are cancelled, and the controller emits a **new per-cluster revision** reverting affected clusters to the previous digest-set (the platform rule: rollback is a new revision, never in-place mutation). The abort is recorded as a warning Event on the AgentFleet and a CloudEvent via Core's fan-in (`io.weftplane.fleet.rollout_aborted`).
- **Manual abort.** `wftctl fleet abort` → Core patches the AgentFleet annotation `agents.weftplane.io/fleet-abort: "<generation>"` (Core drives the Fleet flow). With `--rollback`, aborted clusters also receive the revert revision. Revert revisions intentionally **skip the pre-flight**: they republish a previously-admitted payload on the emergency-brake path — a pre-flight outage must not block rolling back an actively-regressing rollout (fail-closed pre-flight applies to new payloads, not to un-winding an admitted one).
- **Idempotence across restarts.** Wave progress is derivable from `status.perCluster[]` (revision + conditions per cluster) plus the generation; a controller restart re-derives the wave cursor and never re-ships a completed wave. No external rollout database (§4.2).

### 3.4 Weft Agent

A single-replica Deployment (`weftplane-agent`) per workload cluster, chart-installed into the agent's own namespace. Responsibilities and hard constraints:

1. **Bootstrap/join.** On first start the agent loads the one-time bootstrap token from the Secret written by `wftctl cluster register` (`design-core.md` §6.6) — Secret name **`weftplane-bootstrap`** (key `token`), `--secret-name` override (design-cli.md §6.6); the agent chart reads that default name — **verifies the Core endpoint certificate chain against the platform CA pinned in its chart before presenting the token**, sends `RegisterRequest` with a client-generated nonce, and receives its client certificate (`agent/{cluster-id}`, signed by the platform intermediate — `design-core.md` §7.3). The token is single-use, burned server-side on cert issuance, stored hashed in `iam.agent_bootstrap_tokens`; re-bootstrap requires `:rotate-token`.
2. **Egress-only (G-F6).** The agent pod has **zero** containerPorts and no Service. Inbound exists only from the kubelet (exec probes — not network). All traffic is outbound TLS: hub (9443), kube-apiserver (443), DNS. [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §4's trust-boundary rule is thereby mechanically enforced, not just stated (NetworkPolicy in §7.6).
3. **Verify → apply.** Every desired-state message is verified (signature over the digest-set, revision monotonicity, target-cluster match) **before** any apply (§7.5, §5.1). Apply is server-side apply with field manager `weftplane-agent`, pruning objects the agent previously applied that the new revision removes; the agent stamps/maintains `agents.weftplane.io/fleet-revision` on the applied `AgentRelease` and **never strips it** (writer/reader contract with the workload Operator's `FleetRevisionStripped` rule — §5.6, `design-operator.md` §5.6).
4. **Local state + resume.** The agent persists (ConfigMap in its own namespace, ≤ 256 KiB): last applied revision, last acked revision, the applied-object set (GVK+name+digest), and its cert key reference. On restart it reports its watermark and the hub replays unacked revisions (§5.6); on a revision **gap** (log GC per `design-core.md` §4.3) the hub triggers a full resync from Fleet's current payload.
5. **Log proxy.** Streams pod logs **only** for pods in the `wp-*` namespaces it manages, on request frames from the hub (Core has already evaluated platform RBAC and audited the request — `design-core.md` §6.5). Log frames never cross namespace boundaries; a request for any other namespace is denied locally and reported.
6. **Self-metrics and probes.** Liveness/readiness via **exec** probes (`weftplane-agent probe` subcommand — no HTTP listener). Self-metrics (apply durations, failures, reconnects, cert expiry) are pushed in heartbeats and exposed by Core (`core_agent_*` series); there is no scraped port.
7. **No secret reads, no cluster-scoped writes**: the RBAC table in §7.3 is the exact verb set; the agent never resolves `secretKeyRef` values — kubelet does, at pod start (`design-operator.md` §3.4 rule 2 analog).

**Operational state machine:**

| State | Entered when | Behavior | Exits to |
|---|---|---|---|
| `bootstrapping` | first start (or re-bootstrap) | load token Secret, verify pinned CA, §5.2 handshake | `connected` (cert issued) |
| `connected` | mTLS stream up | heartbeats; receive/replay desired state; verify→apply→ack | `disconnected` (stream lost) |
| `syncing` | watermark gap on connect, or a chunked/partial set pending | resync or reassembly; no partial applies | `connected` |
| `disconnected` | stream lost / hub unreachable | backoff+jitter ≤ 5 s reconnect; **last verified revision keeps running**; nothing rolls back | `connected` |
| `dormant` | revocation received or credential permanently rejected | stream closed, no applies, no reconnect with the burned credential; exec probe reports `Dormant` | fresh registration only |
| `cert-expired` | the hub refuses a reconnect with GOAWAY `cert-expired` (cert expired while disconnected, §5.10) | no applies; exec probe reports `CertExpired` | fresh `:rotate-token` re-bootstrap only |

State is recoverable from local persistence (§3.4.4) after a pod restart; `dormant` persists across restarts until a fresh registration.

### 3.5 Delivery modes

Per [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md), Fleet materializes per-cluster state via two modes. **v1.0.x ships mode (a) only**; mode (b) is specified here and deferred with its residual risk (open question 2 in §11, RF-6).

| Mode | Path | Verification | Status |
|---|---|---|---|
| **(a) Control stream (default)** | Fleet → Core hub (delivery pull, §5.9) → `events.agent_desired_state` → C7 stream → agent verifies + SSA-applies | Agent verifies cosign signature + digest-set before apply (§7.5) | Real-time ack/status fan-in |
| **(b) GitOps (enterprise option)** | Fleet commits the rendered per-cluster CR set + detached cosign signature to a user-specified repo/branch; the cluster's GitOps engine applies them | Verification before apply requires a verifier in-cluster: either the optional per-cluster Gate (defense-in-depth, §7.5) or the agent's **verify-and-report loop** (agent list/watches `wp-*` CRs, checks the `fleet-revision` annotation against the repo's signed digest-set, reports `FleetVerified`/`FleetVerificationFailed` on the stream). Detection-only; the blocking residual is open (§11). **Not shipped in v1.0.x:** mode (b) is deferred (§11 Q2, RF-6); mode (a) is the only delivery path. | Wave progress is Git-commit + agent-report based; delivery SLOs do not apply |

In both modes the source of truth is the CR set in the management cluster ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md): CRs are the desired-state truth); the rendered payload is a deterministic projection re-derivable on demand.

## 4. Data model

### 4.1 `AgentFleet` status (C4 pointer)

The `AgentFleet` schema is owned by `design-operator.md` §4.7 ("schema defined here; placement logic, rollout, and status are Fleet's"). Fleet is the **sole writer** of `AgentFleet.status` (condition-scoped patches, exactly one writer per field/condition — `design-operator.md` §4.11 exactly-one-writer discipline):

| Field | Written by Fleet | Semantics |
|---|---|---|
| `observedGeneration` | on every status write | generation the status reflects |
| `conditions[]` | `Placed=True` when every target cluster acked the current revision; `Ready` mirrors fleet-level health (all targets Ready or within tolerance); failures as `Placed=False reason=<per-cluster denial>` | `metav1.Condition` with reason/required |
| `perCluster[].cluster` | target cluster name (Fleet registry name == `iam.clusters.name`) | |
| `perCluster[].revision` | the cluster's current monotonic revision (§5.5) | |
| `perCluster[].conditions[]` | fan-in from the agent via status ingest: `Applied`, `Verified` (signature-verification result), `Ready`, `SyncFailed` | |

Fleet is the sole writer of `AgentFleet.status` (§4.2, §5.9) and reads source `AgentRelease`s and their referents **read-only** from the resolved source namespace (§3.2). Patching the source `AgentRelease` `/status` subresource to set the T2 `Placed` condition (T2 row of `design-operator.md` §4.11) is **not implemented in v1.0.x** (deferred), and Fleet holds no `agentreleases/status` write grant (§7.2).

Pre-flight bindings (`design-gate.md` §6.6: "`decisionId` + revision are recorded on both chains") are recorded in Gate's and Core's audit chains; Fleet surfaces a denial as a k8s Event on the AgentFleet (reason `PreflightBlocked`, message carrying cluster, revision and the block detail) and mirrors it on the `Placed` condition (`False`/`PreflightBlocked`). An allowed shipment emits no dedicated event (`decisionId` rides the signature binding). No new status field is required, so **no C4 schema change is required** (the `conditions` list is an open `metav1.Condition` set).

Worked example (fleet of three, mid-rollout):

```yaml
status:
  observedGeneration: 4
  conditions:
    - { type: Placed, status: "False", reason: "RolloutInProgress", observedGeneration: 4 }
  perCluster:
    - cluster: prod-eu-1
      revision: 41
      conditions:
        - { type: Applied,  status: "True" }
        - { type: Verified, status: "True" }     # signature-verification result
        - { type: Ready,    status: "True" }
    - cluster: prod-us-2
      revision: 41
      conditions:
        - { type: Applied,  status: "True" }
        - { type: Verified, status: "True" }
        - { type: Ready,    status: "False", reason: "ChildrenUnhealthy" }   # regression gate input
    - cluster: prod-ap-1
      revision: 40                                # previous revision — wave 3 not yet shipped
      conditions:
        - { type: Applied, status: "True" }
```

`prod-us-2`'s `Ready=False` on the new revision triggers the auto-abort path (§3.3): waves halt and a revert revision (42) ships to clusters that received 41.

### 4.2 Fleet state (CRD-only discipline)

Fleet adds **no database schema in v1.0.x** (no `fleet` schema in Postgres; the [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §5.2 store table is untouched). Durable state lives in:

1. `AgentFleet` CRD status — placement result, per-cluster revisions, wave cursor, conditions (§4.1).
2. Source CRs (`AgentRelease` et al.) — digests and values; Fleet re-reads them via informer caches. Fleet needs **no Registry access**: artifact digests are already pinned write-time (`design-operator.md` §5.4), so rendering is CR-only.
3. Kubernetes Events on the AgentFleet + the Core event chain (via fan-in) — audit/history.

The rendered per-cluster payload is a **deterministic projection**: it is re-derived on demand (delivery pull, resync-on-gap) rather than stored, so a Fleet crash loses nothing (§12). Growth bound: `status.perCluster` is O(clusters); at ~1 KiB/entry the etcd object stays well under limits to ~200 clusters — beyond that, sharding is open (§11).

### 4.3 Cluster registry projection

**The cluster-registry split** (§12) resolves the cluster-metadata and placement-labels ownership question raised in `design-core.md`:

- **Core owns the record**: `/v1/clusters` (`design-core.md` §5.2) — identity, credentials, connection state, `labels`, revocation (`iam.clusters`). Nothing in this document may move that.
- **Fleet owns placement**, and placement resolves against a **Fleet-owned projection**, not against Core's tables (components never read one another's schemas) and not via Fleet→Core calls (design-core.md: Fleet never calls Core). The projection is populated **by Core, through Fleet's internal API** (the allowed hub→spoke direction, [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §6.3): on cluster register/label-change/retire/revoke, Core calls Fleet's `ClusterRegistry.Update` (§5.9).
- `iam.clusters.labels` remains the single source; Fleet's registry is a disposable cache that can be rebuilt by a full Core→Fleet resync (one call, explicit). A Fleet restart re-requests the resync before accepting any placement.

Consequences: `wftctl cluster register` gains a labels payload forwarded by Core; a cluster deleted/revoked in Core disappears from placement within one call (and in-flight rollouts targeting it pause — §6 F-fleet-6).

## 5. Interfaces and APIs (C7)

### 5.1 Transport and identity

- **Wire:** ConnectRPC bidirectional streaming over TLS on Core's hub port 9443 (`design-core.md` §3.1, §9: ingress is TLS-passthrough so agent client certs terminate at Core). One stream per agent; the stream identity is the agent's client certificate.
- **Identities** (`design-core.md` §7.3): services use `sa/fleet`; agents use `agent/{cluster-id}` — **hub methods only**. The hub rejects any `agent/*` identity on non-hub methods and any service identity on hub methods (identity-class partitioning, design-core.md).
- **Authn modes:** (1) bootstrap token — first registration and emergency re-bootstrap only (`iam.agent_bootstrap_tokens`, one-time, ≤ 30 d validity, §5.10); (2) mTLS client cert — the normal mode; issued at registration, **renewed every 30 days over the control stream** (§5.10).
- **Authz is per-cluster and server-enforced (`design-core.md` §7.8):** an agent authenticated as cluster X may receive desired state addressed only to X and publish status only for X; any other request is refused **and audited** (denied+audited at the hub, per-message). The agent independently enforces the same rule (defense-in-depth, §5.4).
- **Revocation:** the revocation list is checked at connect **and per message**; revocation of cluster X propagates to the hub within 60 s (§5.10), at which point the stream is cut with a revocation GOAWAY.

### 5.2 Registration handshake

```
Weft Agent                                  Core hub
   │ 1. resolve hub endpoint; verify server
   │    chain against pinned platform CA
   │    (before any token leaves)            │
   │ 2. TLS with bootstrap token (bearer) ──▶│ 3. validate token (hashed lookup, unexpired,
   │    RegisterRequest{nonce, agentVersion, │    unused); verify nonce freshness (anti-replay,
   │    capabilities, supportedWefteventversion}  ); check revocation list
   │                                         │ 4. burn token (used_at); issue client cert
   │◀─── RegisterResponse{clientCertPEM, ────┤    agent/{cluster-id}, 30 d, platform intermediate
   │      caBundle, hubConfig, revisionWatermark} │ 5. iam.clusters.status=connected; ring join
   │ 6. persist cert + watermark (local state); reconnect with mTLS; ack watermark
```

Binding rules (C7):

1. The nonce is client-generated, single-use, and reflected in the response; a replayed `RegisterRequest` with a burned token is refused and audited ("server-verified nonce").
2. `supportedWefteventversion` (§5.3) is the agent's maximum understood envelope major; the hub sends only ≤ that major (the version-negotiation rule of design-core.md §5.6, adapted to the stream).
3. `capabilities` is a declared string set (e.g., `log-proxy`, `policy-snapshot`, `defense-probe`) — the hub sends only frames for declared capabilities.
4. The response's `revisionWatermark` is the cluster's highest revision in `events.agent_desired_state`; the agent acks it if it matches local state, else the hub replays (§5.6).
5. On cert-expiry re-bootstrap the same flow runs with a `:rotate-token` replacement token; the old cert is revoked at issuance of the new one (`design-core.md` §7.1 agent-bootstrap-token row).

### 5.3 Message envelope

Every control-stream frame carries the platform CloudEvents 1.0 envelope ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md)) with the versioning convention of `design-core.md` §5.6:

- `type`: `io.weftplane.fleet.*` / `io.weftplane.agent.*` (catalog §5.4); `io.weftplane.cluster.revoked` is Core's (§6.6) and is relayed on the stream.
- **`wefteventversion`** — CloudEvents extension attribute, integer, **major-only**: additive within a major; breaking ⇒ major bump. Mirrored in `dataschema` = `https://weftplane.io/schemas/events/{type}/{version}.json`. v1 ships only version 1.
- `source`: `/clusters/{cluster}` (agent frames) or `/fleet` (hub frames); `subject`: the resource ref (e.g., `agentfleet/{ns}/{name}`); `id`: UUIDv7; `time`: RFC 3339.

```protobuf
// api/proto/controlstream/v1/controlstream.proto (sketch — C7 normative text is this section)
service ControlStream {
  rpc Connect(stream StreamFrame) returns (stream StreamFrame);
}

message StreamFrame {
  google.protobuf.Struct envelope = 1;   // CloudEvents 1.0 structured JSON (application/cloudevents+json)
  oneof payload {
    DesiredState  desired_state  = 2;    // hub → agent
    Ack           ack            = 3;    // agent → hub
    StatusReport  status         = 4;    // agent → hub
    LogChunk      log_chunk      = 5;    // agent → hub
    LogRequest    log_request    = 6;    // hub → agent
    Heartbeat     heartbeat      = 7;
    CertRenewal   cert_renewal   = 8;    // hub → agent (§5.10)
    Goaway        goaway         = 9;    // hub → agent (rebalance/revocation)
  }
}
message DesiredState {
  uint64 revision      = 1;   // monotonic per cluster (§5.5)
  string cluster       = 2;   // must equal the authenticated identity's cluster (§5.1)
  string digest_set    = 3;   // canonical digest-set (§5.5)
  string signature_ref = 4;   // cosign signature locator (§7.5)
  repeated Chunk chunks = 5;  // chunk_index/total when the CR set exceeds 1 MiB
  bytes  manifest_set  = 6;   // rendered CR set (canonical YAML stream, gzip)
}
message Ack {
  uint64 revision = 1;
  string outcome  = 2;   // "applied" | "rejected:stale_revision" | "rejected:signature" |
                         // "rejected:schema" | "rejected:target_cluster" | "rejected:chunk_incomplete"
}
message StatusReport {
  uint64 applied_fleet_revision = 1;  // as observed on the applied CR (mirrors workload Operator)
  repeated ConditionSnapshot conditions = 2;  // per-CR conditions from the workload cluster
  string agent_version = 3;
  repeated string capabilities_healthy = 4;
}
message LogRequest  { string namespace = 1; string pod = 2; string since = 3; int64 tail_lines = 4; }
message LogChunk    { uint64 offset = 1; bytes data = 2; bool more = 3; }
message Heartbeat   { string state = 1; int64 cert_expires_in = 2; }
message CertRenewal { string client_cert_pem = 1; string ca_bundle_pem = 2; }
message Goaway      { string reason = 1; }  // "rebalance" | "drain" | "revoked" | "upgrade-required" | "cert-expired"
```

`manifest_set` is the per-cluster CR set exactly as Fleet rendered it (`design-operator.md` §3.5 "Weft Agent" row); the agent validates it against the published CRD schemas before SSA-apply and confirms the applied set matches `digest_set` (§7.5). The `Ack.outcome` taxonomy is the contract Core's fan-in and Fleet's wave gate consume: only `applied` advances `last_acked_revision`.

### 5.4 Message catalog

C7-owned types (the C11 platform catalog in `design-core.md` §5.6 is separate; `io.weftplane.cluster.revoked` and `io.weftplane.agent.connected|disconnected` are Core's and appear here only as relayed/derived frames):

| `type` | Direction | `wefteventversion` | Payload |
|---|---|---|---|
| `io.weftplane.fleet.desired_state` | hub → agent | 1 | `DesiredState` |
| `io.weftplane.fleet.ack` | agent → hub | 1 | revision + apply outcome (`applied`, `rejected:<reason>`) |
| `io.weftplane.agent.status` | agent → hub | 1 | per-CR conditions, `appliedFleetRevision` observed, agent version, capability health |
| `io.weftplane.agent.log_request` | hub → agent | 1 | namespace/pod/since/tail (post-RBAC) |
| `io.weftplane.agent.log_chunk` | agent → hub | 1 | offset + bytes (SSE-compatible framing per `design-core.md` §5.7) |
| `io.weftplane.agent.heartbeat` | both | 1 | 15 s cadence; hub marks cluster `unreachable` after 3 missed (45 s) |
| `io.weftplane.agent.cert_renewal` | hub → agent | 1 | new client cert (§5.10) |
| `io.weftplane.agent.policy_snapshot` | hub → agent | 1 | signed Gate policy bundle for the optional per-cluster Gate (§5.8) |
| `io.weftplane.agent.audit_forward` | agent → hub | 1 | per-cluster Gate decision frames, relayed to the management chain (§5.8) |
| `io.weftplane.cluster.revoked` | hub → agent | 1 | revocation GOAWAY payload (Core-owned type, relayed) |
| `io.weftplane.fleet.goaway` | hub → agent | 1 | rebalance/drain GOAWAY (`design-core.md` §3.3.4) |
| `io.weftplane.fleet.rollout_aborted` | hub frames (relayed via Core fan-in) | 1 | {fleet, generation, cause, decisionId?} (§3.3; Core's C11 catalog carries this type) |

Every frame the agent receives is checked: envelope `source`/`subject` cluster must equal the authenticated cluster **and** the payload `cluster` field; a mismatch is dropped, reported, and the hub-side attempt is denied+audited (per-cluster authorization — enforced on both ends, §5.1).

### 5.5 Revision semantics

- **One monotonic counter per cluster** (per-cluster revisions are monotonically increasing), `uint64`, starting at 1. The **assigner is Fleet** for T2 clusters (§12); Core appends to `events.agent_desired_state` under PK `(cluster_id, revision)` (`design-core.md` §4.3) and rejects non-monotonic appends (PK conflict ⇒ Fleet re-derives with the next value — the PK is the serialization point).
- **Agent-side rejection:** a revision ≤ the last applied is rejected (`ack reason=rejected:stale_revision`) without applying — "rejects revisions lower than or equal to the last applied" (matching `design-operator.md` §5.6's webhook rule, which is the same invariant enforced a second time at the CR layer).
- **Last applied vs last acked:** *last applied* is durable agent-local state (post-apply, post-verification); *last acked* is tracked hub-side in `iam.clusters.last_acked_revision` (`design-core.md` §3.3.2). Acks are sent only after verify+apply succeeds; a failed apply acks with a reason and does **not** advance the watermark (the hub retries with backoff).
- **Digest-set identity:** each revision's payload has a canonical digest-set — SHA-256 over the canonical serialization of each CR in the set, sorted by GVK+name, joined (`design-operator.md` §5.5). The digest-set is what is signed (§7.5) and what `ack` confirms; identical sets across revisions are permitted (no-op revision) but never required.
- **Never rewritten:** a revision's payload is immutable once appended; corrections ship as new revisions. This is the platform rule "new revision, never in-place mutation" applied to delivery.

Worked timeline (cluster `prod-eu-1`, generation 4 of fleet `sre-fleet`):

| Step | Revision | Where |
|---|---|---|
| Fleet assigns + pre-flight allows + signs | 41 | Fleet controller |
| Core appends `(prod-eu-1, 41)` | 41 | `events.agent_desired_state` |
| Agent applies + acks | 41 | local state 40 → 41; `last_acked_revision` 41 |
| Hub replica dies mid-push of 42 | — | log replays 42 on reconnect (no loss) |
| Agent applies 42, crash **before** ack | 42 | applied=42, acked=41; replay of 42 is an idempotent no-op (same digest-set) |
| Log GC (7 d) then revision-gap resync | 43 | resync payload carries a **fresh** revision, not a replayed 42 |

### 5.6 Back-pressure, disconnect, reconnect, resume

Implements the platform requirement that the control stream applies per-connection quotas and backpressure, on top of Core's hub mechanics (`design-core.md` §3.3):

1. **Per-connection quotas** (hub-enforced, per cluster): ≤ 16 in-flight unacked desired-state revisions; ≤ 8 concurrent log streams; 1 MiB max per desired-state message (chunked above: `chunks` with `chunk_index/total`, apply only on the complete set); heartbeat 15 s / deadline 45 s. Exceeding a quota ⇒ hub holds frames (HTTP/2 flow control + application window), never drops (at-least-once delivery).
2. **Disconnect (agent side):** exponential backoff with jitter, capped at 5 s (`design-core.md` §3.3.4), indefinitely — the agent never gives up and never falls back to any other channel. Disconnect does **not** roll back applied state; the last verified revision stands.
3. **Disconnect (hub side):** ring rebalance or replica drain sends `io.weftplane.fleet.goaway`; the agent reconnects (any replica — no sticky sessions, TLS-passthrough ingress) and resumes.
4. **Resume:** on (re)connect the agent sends its durable watermark (§5.2 rule 4); the ring owner replays unacked revisions from `events.agent_desired_state` in revision order. Acked rows are GC'd after 7 days (`design-core.md` §4.3) — correctness never depends on the log.
5. **Revision gap:** if the agent's watermark is below the oldest retained revision, the hub requests Fleet's **current** payload for the cluster and performs a full desired-state resync (`design-core.md` §3.3.3: "re-synced from CRs"); the resync payload carries a fresh revision from the same per-cluster sequence. The agent applies it only after verification — resync is not an authz or signature bypass.
6. **Crash mid-apply:** SSA is idempotent and the applied set is recorded only after success; a crash between apply and ack replays the same revision harmlessly (identical digest-set ⇒ idempotent).

### 5.7 Log proxy

T2 log streaming (`design-core.md` §6.5, proxy mode):

1. `wftctl logs` → Core evaluates platform RBAC (`logs.read`, §5.4 matrix) and **audits the request** before any proxying.
2. The ring owner for the cluster issues `io.weftplane.agent.log_request` — the frame is sent only to the cluster the release resolves to; a release whose cluster is not the authenticated agent's is unroutable by construction.
3. The agent re-checks scope locally: the requested pod must be in a `wp-*` namespace it manages; anything else is denied locally, reported as a violation frame, and counted (`agent_log_denied_total`) — the requirement "streams logs only for pods in the `wp-*` namespaces it manages" is enforced agent-side even though Core already checked.
4. Chunks stream back (`io.weftplane.agent.log_chunk`), offset-stamped for `Last-Event-ID` replay against Core's 256 KiB resume buffer (`design-core.md` §5.7). Chunk contents are never stored by the agent beyond the stream buffer.

### 5.8 Policy-snapshot and audit-forwarding hooks

`design-gate.md` assigns Fleet the **C7 transport** for the optional per-cluster defense-in-depth Gate; the profile semantics stay Gate's. C7 freezes these hooks as follows:

- **Policy snapshot:** `io.weftplane.agent.policy_snapshot` carries the cosign-signed policy bundle ("cosign-verified against a platform-managed trust root before activation") plus its `policy_set_hash`. Contract: the agent verifies the bundle signature against its pinned roots **before storing or forwarding it**, and refuses unsigned/unverifiable bundles (fail closed, mirroring `design-gate.md` §6.5). **Not implemented in v1.0.x:** the agent's dispatch ignores this frame by default — distribution mechanics are open question 1 (§11).
- **Audit forwarding:** per-cluster Gate decisions forward to the management chain over the same stream (`io.weftplane.agent.audit_forward`, `wefteventversion` 1) — frames are relayed by Core into the management Gate's chain, which remains the **only** `gate`-schema writer (`design-gate.md` §6.7). Forwarded frames are integrity-protected by the stream's mTLS + the bundle hash; the management Gate re-verifies before appending. **Not implemented in v1.0.x:** the agent ignores this frame by default (same open question).
- **Enforcement-presence probe (workload counterpart of `design-core.md` §7.9) — implemented:** enabled by the agent flag `-defense-probe` (chart `defenseProbe.enabled`, which also grants the read-only `validatingwebhookconfigurations` ClusterRole rule, §7.3). The agent reads `ValidatingWebhookConfiguration` `weftplane-gate-policy.weftplane.io` and checks the owner annotation `weftplane.io/webhook-owner: gate` (`design-operator.md` §3.4 rule 6) — **read-only** — and reports the result in `io.weftplane.agent.status` as condition `PolicyEnforced`: `True`/`PolicyEnforcementPresent` (present and gate-owned), `False`/`PolicyEnforcementAbsent` (NotFound) or `False`/`PolicyOwnerMismatch` (present but not gate-owned), `Unknown`/`PolicyProbeFailed` (read error or no client). The probe result is a set-level condition (no kind/namespace/name: it reports the webhook configuration's existence, not per-object readiness). `capabilities_healthy` includes `defense-probe` only when the probe reports a non-Unknown status; the probe read is bounded by a 5 s timeout so it cannot stall the heartbeat. Fleet relays the condition and surfaces a per-cluster `fleet_policy_enforced{fleet,cluster}` gauge (1 True, 0 False/Unknown; absent when the probe is not enabled — §9.3). Absence while the profile is enabled is an alarm, not a silent degrade (the alarm-not-silent-degrade pattern).
- **Policy-snapshot and audit-forward distribution — profile-dependent (deferred to the Gate profile):** the C7 frames `io.weftplane.agent.policy_snapshot` and `io.weftplane.agent.audit_forward` are frozen in the proto, but the agent does not act on them yet (default-ignored dispatch): the bundle format, materialization location and management-chain append format are open question 1 (§11) and belong to the Gate profile (`design-gate.md`). No agent-side signature verification/forwarding of these frames ships in v1.0.x; until the profile ships, per-cluster Gate policy is provisioned out-of-band.
- The per-cluster Gate **can only add denies** (`design-gate.md` §6.6.3); its absence is never a violation — the management pre-flight is the enforcement point (§7.5).

### 5.9 Fleet internal API (hub-to-spoke)

Fleet serves a ConnectRPC API on 9443 in the management cluster, identity `sa/fleet`, caller `sa/core` only (NetworkPolicy: Core→Fleet allowed; all other identities denied). All traffic is **Core→Fleet** except the one outbound client below.

| Service.Method | Purpose | Notes |
|---|---|---|
| `ClusterRegistry.Update` | Core→Fleet lifecycle sync: register / label change / retire / revoke / full resync | populates the placement projection (§4.3); a revoke removes the cluster from placement and pauses its rollouts |
| `DesiredState.GetCurrent(cluster)` | Delivery pull: returns `(revision, manifestSet, digestSet, signatureRef)` for the cluster's current fleet state | called by Core's AgentFleet-aware projector on informer events and on resync-on-gap; deterministic — repeated calls return the identical payload + revision until the source generation changes |
| `StatusIngest.Report(cluster, report)` | Status fan-in: applied/acked revisions, per-CR conditions, observed `appliedFleetRevision`, agent version, probe results | Core relays agent frames; Fleet writes `AgentFleet.status.perCluster` (sole writer) |

**Outbound (Fleet→Core), one method:** the Gate pre-flight request — `design-gate.md` §6.6 requires the pre-flight to be Core-orchestrated ("Fleet never calls Gate directly … it calls through the hub path Fleet's doc defines"). Fleet submits `(cluster, revision, manifestSet, digestSet)` to Core's preflight proxy; Core calls Gate's advisory eval API with `eval_point=fleet-preflight` (`design-gate.md` §3.2/§6.6) and returns `(decisionId, verdict, unevaluatedRuleIds)`. **Fleet does not ship a revision whose pre-flight is deny** (sequencing, §12); an unavailable pre-flight blocks shipping (fail closed — §7.5 leaves no advisory escape for the fleet path).

A development-only escape hatch exists for pre-flight integration testing: setting `FLEET_DEV_PREFLIGHT_ALLOW=1` (the exact value) on the fleet controller replaces the fail-closed default with an explicit development-only allow; absence or any other value stays fail-closed. It is intended for development topologies only — production installs leave it unset.

### 5.10 Agent credential lifecycle

Implements the platform credential-lifecycle requirements on the C7 wire:

| Event | Mechanism |
|---|---|
| Initial credential | one-time bootstrap token (≤ 30 d validity, hashed at rest, delivered out-of-band by `wftctl cluster register` — never in Helm values) burned at first cert issuance (§5.2) |
| Routine renewal | client cert validity 30 d; renewal begins at day 22 over the stream (`io.weftplane.agent.cert_renewal`) and is retried on every reconnect; dual-cert acceptance window of 24 h so a renewal frame lost to a disconnect cannot brick the agent (the old cert stays valid until expiry; reconnect re-requests renewal) |
| Cert expired while disconnected | the hub refuses the reconnect with a distinct GOAWAY `cert-expired` (§5.3); the agent enters the `cert-expired` state (§3.4: exec probe reports `CertExpired`, no applies) — exited only by a fresh `:rotate-token` re-bootstrap; the hub alarms when the last-known `core_agent_cert_expires_in_seconds` crosses 0 for an unreachable cluster |
| Emergency re-bootstrap | `:rotate-token` replacement one-time token (`design-core.md` §7.1); the previous cert is revoked when the new one issues |
| Revocation | cluster delete/retire ⇒ `iam.clusters.revoked_at` + all tokens/cert revoked atomically; revocation list enforced at connect and per message; hub cuts the stream with `io.weftplane.cluster.revoked` within 60 s |
| Dormant state | a revoked agent stops applying, closes the stream, and will not re-register with the burned credential; recovery requires a fresh registration |

Renewal frames are authenticated with the current cert and delivered over the established mTLS stream — never over a fresh bootstrap-token connection.

**PKI rotation posture**: The platform CA rotates on a 90-day cadence. The root key never leaves offline custody (restrictive file permissions); the cluster holds only public material plus the agent-CA signing pair — a root-signed INTERMEDIATE (pathlen:0), not the root itself. The root certificate is re-issued SAME-KEY: the renewed root certificate carries the original key and DN with a fresh 90-day window, so already-registered agents' bootstrap-time anchors stay valid and NO agent re-seed is required while the root key is unchanged — an anchor refresh (trust bundles, platform-ca ConfigMap) or a full re-seed is required only in a rotation that changes the root KEY. The hub server certificate is intermediate-signed and presents the full chain (leaf+intermediate) on the wire; every other server certificate is root-signed (leaf only). Trust bundles (core-ca, operator-registry-ca, gateway-gate-ca, baked-CA images, hermetic manifest, platform-ca ConfigMap) carry root+intermediate additively; the gate client-CA bundle additionally retains the standalone policy client CA. Verified-peer mTLS callers (sa/core ↔ sa/gate) keep working across a rotation because their identity is CN-based and re-issued client certs verify against the new bundle. Bootstrap tokens are minted per rotation (single-use, SHA-256-hashed at rest, 90-day expiry); stale sessions are deleted rather than left unburned — a burned token is never resurrected. Rotation captures (tokens, keys, sessions) are written only to permission-restricted files, and every secret apply is verified by SHA-256 against the mint directory before any roll.

## 6. Key flows

### F-fleet-1 — Cluster registration (`design-core.md` §6.6)

```
Operator              Core                          Fleet                  workload cluster
  │ POST /v1/clusters  │                             │                        │
  ├───────────────────▶│ iam.clusters row + one-time bootstrap token (hashed) │
  │◀── token (once) ───┤                             │                        │
  │                    │ ClusterRegistry.Update ────▶│ projection entry       │
  │  wftctl cluster register writes token ────────────────────────────────────▶ Secret
  │                    │◀══ C7 connect: token → cert (§5.2) ════════════════════│
  │                    │ status=connected; io.weftplane.agent.connected event │
```

### F-fleet-2 — Placement → revision → pre-flight → delivery

```
Core/GitOps            apiserver            Fleet controller              Core hub
  │ AgentFleet (or      │                    │                             │
  │ target.cluster,     │  watch ───────────▶│ 1 resolve selector (registry, §4.3)
  │ see §3.2)           │                    │ 2 merge overrides; render per-cluster CR set
  │                     │                    │ 3 assign per-cluster revision (monotonic, §5.5)
  │                     │                    │ 4 preflight via Core (§5.9): deny ⇒ ship nothing,
  │                     │                    │    Event PreflightBlocked(cluster, revision, reason)
  │                     │                    │ 5 cosign-sign digest-set (§7.5)
  │                     │                    │ 6 wave cursor: ship wave-1 clusters
  │                     │                    │    (hub pulls via DesiredState.GetCurrent, §5.9)
  │                     │                    │         │
  │                     │                    │         ▼ appends events.agent_desired_state (cluster, revision)
  │                     │                    │         ▼ ring owner pushes to agent (at-least-once)
  │                     │                    │ 7 wave n+1 gated on per-cluster Ready (§3.3)
```

### F-fleet-3 — Agent verify → apply → ack (§5.1, §7.5)

```
Core hub                         Weft Agent                          workload apiserver
  │ DesiredState(revision,        │                                   │
  │  cluster=X, digestSet, sig) ─▶│ 1 identity check: cluster==X (else drop+report)
  │                               │ 2 revision > last applied (else ack stale_revision)
  │                               │ 3 CRD-schema validation of manifest_set
  │                               │ 4 cosign verify digest-set vs pinned key (§7.5)
  │                               │ 5 SSA apply, field manager weftplane-agent,
  │                               │   fleet-revision annotation stamped (never stripped, §5.6)
  │                               │ 6 confirm applied set == digestSet (else SyncFailed+no ack)
  │◀═ ack(revision, applied) ═════│───────────────────────────────────────────────────▶│
  │ last_acked_revision advanced; │ 7 workload Operator renders children; Ready flows back
  │ StatusIngest → AgentFleet.status.perCluster (§5.9)                                │
```

### F-fleet-4 — Abort (manual + automatic)

Manual: `wftctl fleet abort` → Core patches `agents.weftplane.io/fleet-abort` annotation → Fleet cancels pending waves (+ optional revert revisions), Events `RolloutAborted`. Automatic: per-cluster `Ready=False`/`SyncFailed` on the new revision within the abort window ⇒ halt + revert revisions (new revisions from the same per-cluster sequence — never in-place). Revert revisions intentionally skip the pre-flight (§3.3).

### F-fleet-5 — Disconnect / resume / resync

Replica drain ⇒ `goaway` ⇒ agent reconnects (≤ 5 s backoff+jitter) ⇒ watermark handshake ⇒ replay of unacked revisions (§5.6). Log GC'd gap ⇒ full resync via `DesiredState.GetCurrent` — verification steps 1–6 of F-fleet-3 apply unchanged.

### F-fleet-6 — Revocation mid-stream

Cluster delete/retire in Core ⇒ `revoked_at` set, tokens+cert revoked atomically ⇒ revocation list checked per message ⇒ hub sends `io.weftplane.cluster.revoked` and cuts the stream within 60 s ⇒ agent enters dormant state; Fleet pauses the cluster's rollouts and flags `status.perCluster[].conditions` accordingly. In-flight *applied* state is untouched (removal of desired state is an explicit operator action via a new revision that prunes).

## 7. Security considerations

### 7.1 Trust model and threat model

Inherits [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §4: workload-cluster admins are trusted *for their own cluster only* (and receive desired state only for their cluster); the network is untrusted; Fleet and Core are mutually authenticated management-plane services. Deny-by-default at every enforcement point ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §8). STRIDE, Fleet-attributable vectors:

| Threat | Vector | Mitigation |
|---|---|---|
| Spoofing | Rogue/compromised agent impersonates cluster X | One-time hashed bootstrap token → cert (§5.10); `agent/{cluster-id}` hub-methods-only; nonce anti-replay; pinned-CA server verification before token presentation |
| Spoofing | Agent pulls another cluster's desired state | Server-side per-cluster authz + agent-side identity check (§5.4) — denied + audited |
| Tampering | Desired state altered in transit | mTLS both hops; digest-set signature verified before apply (§7.5); schema validation |
| Tampering | Compromised Fleet pushes malicious manifests | Gate pre-flight sequencing (§5.9) evaluates the rendered set before shipping; signing key custody (§7.5); exactly-one-writer status |
| Repudiation | "That apply never happened" | Ack chain: hub log (`events.agent_desired_state` acked_at) + agent local state + Core audit of denied frames; pre-flight `decisionId` on both audit chains (`design-gate.md` §6.6) |
| Info disclosure | Log frames leak secrets | Log proxy scoped to `wp-*` pods (§5.7); Core RBAC + audit before proxying; no bodies beyond requested pod logs |
| DoS | Agent floods hub / hub floods agent | Per-connection quotas + backpressure (§5.6); rate-limited re-bootstrap |
| Elevation | Agent SA minted into privilege | `secrets: none`, no cluster-scoped writes (§7.3); **no self-binding** — the chart pre-creates the RoleBinding in each managed `wp-*` namespace (namespace-creation hook for new ones) and the agent cannot write bindings (§7.3); rendered manifests cannot require agent secret reads (constraint on renders, `design-operator.md` §7.6) |
| Exfiltration (residual) | Egress-only ≠ exfil-proof | The control stream is one outbound channel with its own authz; runtime egress is the Gateway's domain; the residual is acknowledged in the platform threat model |

### 7.2 Management-cluster RBAC (`sa/fleet`)

Exact verb tables (deny-by-default; anything absent is denied).

Namespaced Role + RoleBinding (in the Fleet release namespace, default `weftplane-system`):

| Resource | Verbs | Why |
|---|---|---|
| `agents.weftplane.io/agentfleets` | get, list, watch, patch | placement input; key-scoped merge patch mirrors `weftplane.io/workspace` (§3.2 rule 6) |
| `agents.weftplane.io/agentfleets/status` | update, patch | Fleet-owned status (§4.1) — condition-scoped patches only |
| `events.k8s.io/events` | create, patch, update | EventRecorder |
| `coordination.k8s.io/leases` | get, create, update | leader election |
| `configmaps` (pinned `resourceNames: [<release>-state]`) | get, patch, update | projection mirror state ConfigMap (§4.2); never created by the SA |
| `secrets` | **none** | The cosign signing key is **volume-mounted** from its Secret, not RBAC-read; no code path reads Secret objects via the API |

ClusterRole + ClusterRoleBinding (cluster-wide, read-only, subject = Fleet SA in the release namespace only):

| Resource | Verbs | Why |
|---|---|---|
| `agents.weftplane.io/agentreleases` | get | cross-namespace source release read when `weftplane.io/release-namespace` points at a project namespace (`wp-*`) |
| `agents.weftplane.io/agentdefinitions, mcpartifacts, agentskills, agentprompts` | get | render inputs (get-only referential reads) in the resolved source namespace |
| `secrets` | **none** | same as above; the ClusterRole grants no Secret access |

Fleet holds no cluster-scoped write verbs: the only cluster-scoped grant is the get-only ClusterRole above, because project namespaces are created after install and a namespaced Role in the Fleet release namespace would miss them. Fleet is the sole writer of `AgentFleet.status` and holds no `agentreleases/status` write grant; source `AgentRelease` status patching (T2 `Placed` condition, `design-operator.md` §4.11) is **not implemented in v1.0.x** (deferred). Fleet holds no RBAC on `agentpolicies` (Gate's), `agentworkflows` (deferred; not in v1.0.x), or any core type. The main-resource `agentfleets` `patch` grant is used only for the `weftplane.io/workspace` annotation merge patch (§3.2 rule 6); `agents.weftplane.io/fleet-abort`, `weftplane.io/release-namespace`, and all other metadata remain Core-owned and untouched. **Residual risk (RBAC field scope):** Kubernetes RBAC verbs are resource-scoped, not field-scoped: the main-resource `agentfleets` `patch` grant lets a compromised Fleet SA mutate other AgentFleet metadata or `spec` (including `weftplane.io/workspace`, `weftplane.io/release-namespace`, or `releaseRef`), not just the workspace annotation. Core trusts `weftplane.io/workspace` as the sole ownership authority, so mitigate with an admission policy pinning which writers/fields may set ownership metadata (or a future field-scoped write path); Fleet code itself issues only the key-scoped merge patch above. **Residual risk (cross-namespace source pointer and read scope):** `weftplane.io/release-namespace` is an untrusted pointer on AgentFleet metadata; Fleet validates it as a DNS-1123 label and resolves it fail-closed (invalid values remove only the mirrored marker and fail the reconcile with no fallback to the AgentFleet namespace), and the ClusterRole reads source CRs cluster-wide with `get` only (no writes, no secrets) because project namespaces appear after install. A writer able to set AgentFleet metadata could point source resolution at another namespace's `AgentRelease`; ownership remains Core-enforced from the copied workspace marker, and admission policy should pin who may write the AgentFleet annotations.

### 7.3 Weft Agent RBAC (workload cluster)

Exact verb table for the agent's ServiceAccount (per-cluster authorization: "restricted to the `wp-*` namespaces it manages … no secret reads, no cluster-scoped writes"). `wp-*` rows are granted via a chart-installed `ClusterRole` bound **per namespace** by RoleBindings the **chart pre-creates** in each `wp-*` namespace it discovers (explicit `rolebindingNamespaces` merged with prefix auto-detection, minus the release namespace where the own-namespace Role lives) — **the agent never writes RoleBindings** (Kubernetes RBAC cannot constrain a `roleRef`, so agent-writable bindings would permit binding any ClusterRole in the cluster). An optional namespace-creation hook can add the binding for namespaces created later: the `rbacSync` companion Deployment (`charts/agent`, **opt-in — `rbacSync.enabled` defaults to `false`**). When explicitly enabled, it runs the agent image's `rbac-sync` subcommand under its own ServiceAccount `<agent name>-rbac-sync` (default `weftplane-agent-rbac-sync`), polls namespaces every `rbacSync.interval` (default 30s), and creates the single fixed RoleBinding shape (name `<agent name>`, ClusterRole `<agent name>`, subject `ServiceAccount/<agent name>` in the release namespace) in each `wp-*` namespace except the release namespace. Because RBAC cannot constrain `create` by `resourceName` or `roleRef`, that companion SA holds cluster-wide `rolebindings` `create` plus `get` pinned to `resourceNames: [<agent name>]`. **Residual risk (accepted only by explicit opt-in):** with `create` the companion SA can create arbitrary RoleBindings — a privilege-escalation path if the companion is compromised — even though the process writes only the fixed binding shape and never mutates an existing binding (a mismatch is reported, not overwritten). The companion SA also holds `namespaces` `list` only (the reconciler only lists namespaces). The default install leaves `rbacSync.enabled: false` and uses static `rolebindingNamespaces` pre-created bindings, so the agent holds no RoleBinding writer; enabling the hook explicitly acknowledges the residual, and least privilege also sets `networkPolicy.autoDetect: false` with an explicit `rolebindingNamespaces` list (later namespaces must be added to the static list).

| Resource | Scope | Verbs | Why |
|---|---|---|---|
| `validatingwebhookconfigurations` | cluster | get | per-cluster enforcement probe (§5.8; chart-gated; the only cluster-scoped rule on the agent SA) |
| `agents.weftplane.io/agentreleases, agentdefinitions, mcpartifacts, agentskills, agentprompts` | `wp-*` | get, list, watch, create, update, patch, delete | SSA apply + prune of the delivered CR set |
| `rolebindings` (`rbac.authorization.k8s.io`) | `wp-*` | get | read the chart-pre-created bindings for local audit; bindings are pre-provisioned only by the chart + the opt-in separate `rbac-sync` companion SA — the agent SA never writes them |
| `pods` | `wp-*` | get, list, watch | log-stream scoping (§5.7) |
| `pods/log` | `wp-*` | get | log streaming |
| `configmaps`, `leases` (coordination) | agent's own namespace | get, list, watch, create, update, patch | local state (§3.4.4) + leader election |
| `secrets` | — | **none** | The agent never reads Secrets via the API; pinned public keys arrive as a kubelet-mounted `0400` Secret (`signerKeys.secretName`), and kubelet resolves all `secretKeyRef`s |

The rendered CR set can never require more than this: children are namespaced and secret-free (`design-operator.md` §7.6), so the agent never needs a cluster-scoped write or a secret read to apply Fleet state.

### 7.4 Per-cluster control-stream authorization

The per-cluster authorization requirement, mapped to mechanisms (each row is independently testable):

| Requirement | Enforcement point |
|---|---|
| "may receive desired state addressed only to cluster X" | Hub: frames route by cert identity; agent: drops any frame whose `cluster` ≠ its own (§5.4) |
| "publish status only for cluster X" | Hub fan-in relays to `StatusIngest(cluster=cert-identity)`; mismatch refused+audited |
| "denied and audited" | Hub audit rows for every violated frame (Core `events.audit_log`, actor `agent`); agent reports the violation frame |
| SA restricted to `wp-*` + resource types it applies | §7.3 verb table; rendered manifests cannot exceed it (`design-operator.md` §7.6) |
| "no secret reads, no cluster-scoped writes" | §7.3 (`secrets: none`; the only cluster-scoped rule on the agent SA is read-only `get` on `validatingwebhookconfigurations` for the chart-gated defense probe) |
| "validated against the published CRD schemas before server-side apply" | Agent step F-fleet-3.3; schemas ship with the Operator chart (`design-operator.md` §7.6.2) |
| "rejects revisions ≤ the last applied" | §5.5 + the Operator webhook's `FleetRevisionRegression`/`FleetRevisionStripped` rules (`design-operator.md` §5.6) |

**Writer/reader contract for the fleet-revision annotation (aligns with the Operator's rules, `design-operator.md` §5.6):** Fleet (via the agent's SSA, field manager `weftplane-agent`) is the **writer** of `agents.weftplane.io/fleet-revision`; the workload-cluster Operator is the **reader** that mirrors the max observed value to `status.appliedFleetRevision` and denies regressions and annotation-stripping (`reason=FleetRevisionRegression` / `FleetRevisionStripped`). The agent therefore: bumps the annotation monotonically on every apply, never removes it from a fleet-managed release, and treats a decommission as full-object deletion (never annotation-stripping). `status.appliedFleetRevision` has exactly one writer (the workload Operator, condition-scoped `/status` patches).

Annotation lifecycle (worked):

| Operation | Annotation | `appliedFleetRevision` | Verdict |
|---|---|---|---|
| First fleet apply | set to `41` | 0 → 41 (Operator mirrors) | OK |
| Later fleet apply, higher revision | `41` → `42` | 41 → 42 | OK (monotonic) |
| Out-of-order/regressed apply | `42` → attempted `41` | stays 42 | **Denied** `FleetRevisionRegression` (agent never sends this; Operator webhook is the backstop) |
| Any writer strips the annotation | absent | 42 | **Denied** `FleetRevisionStripped` |
| Fleet decommission | whole CR deleted | n/a | OK — deletion, not stripping |
| Never-fleeted release | absent | 0 | OK (rule is a no-op when `appliedFleetRevision == 0`) |

### 7.5 Rendered-manifest signing and verification

Platform requirement: "GitOps-delivered renders are cosign-signed by Fleet with a platform key, and Weft Agent verifies the signature before apply."

- **What is signed:** the per-cluster **digest-set** (canonical, GVK+name-sorted — `design-operator.md` §5.5), produced deterministically by the render step. Signature: cosign (key-pair mode — no Fulcio/Rekor dependency, air-gap support), over the digest-set + revision + cluster name.
- **Key custody:** a platform-owned signing key pair; the private key is volume-mounted into the Fleet controller from a K8s Secret (externalizable to Vault/KMS via External Secrets Operator) — RBAC `secrets: none` preserved (§7.2). The public key is mounted `0400` from a Secret named by `signerKeys.secretName` (chart-provisioned Secret material is out-of-band, carried in the air-gap mirror) with dual-key rotation overlap: the agent accepts primary + secondary during a 30-day rotation window; keys are rotated at least annually and on suspected compromise.
- **Verification (before apply, fail closed):** signature missing/unverifiable ⇒ no apply, `ack reason=rejected:signature`; applied-set ≠ signed digest-set ⇒ no ack + `SyncFailed` surfaced by the workload Operator (`design-operator.md` §5.5.2). Verification precedes schema validation ordering is irrelevant — both must pass (§5.4 rule: all checks gate the apply). The chart value `signerKeys.strict` (agent flag `-strict-signatures`, default `false`) is the strict-always flip of `signature-ref-contract.md` §6: when true, an unpinned agent refuses every delivery instead of observing (pinned agents enforce either way); the private key is never on the agent — only the public key Secret is mounted (`0400`).
- **Pre-flight binding:** the pre-flight evaluates the same digest-set that is signed and shipped — the decision binds the exact bytes delivered (`design-gate.md` §6.6.1).

### 7.6 NetworkPolicy (egress-only enforcement)

**Weft Agent (workload cluster)** — the trust-boundary rule made mechanical. The chart renders one NetworkPolicy selecting every pod labeled `app.kubernetes.io/name: <agent name>` — the chart helper's name, default `weftplane-agent`, overridable via `nameOverride` (NOT the Helm release name) — covering the agent Deployment and, when opt-in `rbacSync.enabled=true`, the `rbacSync` companion (§7.3), with `ingress: []` (zero inbound — no ports exist to allow) and destination-pinned egress (shown with the effective rendered shape; `<agent name>` is the release-name-independent helper value):

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: weftplane-agent, namespace: weftplane-agent }
spec:
  podSelector: { matchLabels: { app.kubernetes.io/name: weftplane-agent } }
  policyTypes: [Ingress, Egress]
  ingress: []
  egress:
    - to: [{ namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: kube-system } } }]
      ports: [{ protocol: UDP, port: 53 }, { protocol: TCP, port: 53 }]   # DNS (kube-system) — always pinned
    - to: [{ ipBlock: { cidr: <apiserver CIDR> } }]                       # one rule per resolved CIDR
      ports: [{ protocol: TCP, port: <networkPolicy.apiserverPort> }]     # 443 explicit, 6443 auto-derived
    - to: [{ ipBlock: { cidr: <hub CIDR> } }]                             # one rule per resolved CIDR
      ports: [{ protocol: TCP, port: 9443 }]                             # networkPolicy.hubPort
```

**Egress is pinned by default** (`networkPolicy.allowAnyEgress`, chart default `false`). The value contract is:

- **kube-system DNS :53** is always pinned.
- **kube-apiserver CIDRs:** explicit `networkPolicy.apiserverCidr` / `apiserverCidrs` when set (port defaults to `443`, preserving the in-cluster Service ClusterIP behavior), otherwise `networkPolicy.autoDetect` (default `true`) derives one `/32` (or `/128`) per control-plane node InternalIP (label `node-role.kubernetes.io/control-plane` or legacy `.../master`) and the port defaults to `6443` — the post-DNAT destination the CNI sees. `apiserverPort` overrides either default.
- **Hub CIDRs:** explicit `networkPolicy.hubCidr` / `hubCidrs` when set, otherwise auto-detection reads the `podCIDR` of the node(s) running Core pods (`app.kubernetes.io/name` `weftplane-core` standalone or `core` umbrella alias) in `hub.namespace`. When no Core pod is found and `hub.endpoint` is explicit (remote hub), auto-detection yields empty and the render fails with the exact values to set — it never silently pins the local pod CIDR.
- **Strict CIDR validation** of every explicit entry: `<ip>/<prefix>` with no whitespace or zone — IPv4 is 4 decimal octets 0–255 with prefix 0–32; IPv6 is 1–4 hex-digit groups with at most one `::` (fewer than 8 groups with `::`, exactly 8 without) and prefix 0–128; malformed entries fail the render. Empty-string/null list entries are ignored. A prefix length of 0 (any `<addr>/0`, not just `0.0.0.0/0`/`::/0`) is catch-all and is refused unless `networkPolicy.allowAnyEgress: true`; the boolean flags (`allowAnyEgress`, `autoDetect`) are type-checked (a string `"true"`/`"false"` fails the render), and `apiserverCidrs`/`hubCidrs` must be lists.
- **`hub.endpoint`** is not a required value: empty defaults to `weftplane-core.<hub.namespace>.svc:9443` (same-cluster / T2 dev); a remote hub MUST set it explicitly. It feeds the auto-detection posture above, not the CIDR list directly.
- **`allowAnyEgress: true` takes precedence over explicit CIDRs:** the apiserver and hub rules collapse to a single `0.0.0.0/0` rule carrying the apiserver and hub ports (the DNS rule stays pinned), so explicit CIDR values are ignored in that mode (they are still format-validated, and catch-all `/0` entries are accepted). It exists only for exotic networking.

No other destination is permitted; the agent has no legitimate need for the Gateway, Registry, or the internet (images are pulled by kubelet, not the agent).

**Fleet controller (management cluster)** — participates in the default-deny `weftplane-system` mesh. The chart NetworkPolicy is **fail-closed by default**: `networkPolicy.allowEgressCIDRs` defaults to `[]` and `networkPolicy.allowAnyEgress` defaults to `false`, so no apiserver ipBlock egress rule renders until destinations are configured (empty/false renders no rule — valid fail-closed render). When configured, egress goes to Core 9443 (pre-flight client, §5.9), cluster DNS (`kube-system`), and kube-apiserver TCP 443 plus any post-DNAT apiserver pod ports (`networkPolicy.apiserverPodPorts`, default `[]`; set `[6443]` on CNIs such as Calico/Canal that DNAT the Service IP to node port 6443) — one ipBlock rule per `allowEgressCIDRs` entry carrying TCP 443 and each listed pod port; `allowAnyEgress: true` opts into `0.0.0.0/0` (development only, pin `allowEgressCIDRs` to the node/pod destination IPs in production). Every `allowEgressCIDRs` entry is strictly validated as an IPv4/IPv6 `<ip>/<prefix>` CIDR (no whitespace or zone; IPv4 octets 0–255 / prefix 0–32; IPv6 1–4 hex-digit groups, at most one `::`, fewer than 8 groups with `::` / exactly 8 without, prefix 0–128); a catch-all `/0` entry (any `<addr>/0`) is refused unless `allowAnyEgress` is the boolean `true` — the error names `fleet.networkPolicy.allowAnyEgress` — and `networkPolicy.enabled`/`allowAnyEgress` are type-checked as booleans (a string `"true"` fails the render). Postgres: none needed — CRD-only (§4.2). Ingress from Core 9443 (internal API, §5.9) only from `sa/core`-authenticated mTLS peers; NetworkPolicy allows the Core pod selector to Fleet's 9443 and nothing else dials Fleet. Fleet's ops listener `:8081` (`/healthz`, `/readyz`, `/metrics`) is not admitted by the NetworkPolicy (the only ingress rule is Core → 9443), so an in-cluster Prometheus scrape is blocked by default: use `kubectl port-forward` or add an explicit ingress rule for the scraper pod selector. The Service exposes `ops` 8081, but policy still gates pod traffic.

### 7.7 Supply chain and credential lifecycle

- Fleet and agent images: `ghcr.io/weftplane/weftplane-fleet`, `ghcr.io/weftplane/weftplane-agent` (the agent is a second image from this repo) — multi-arch, keyless cosign-signed, SPDX JSON SBOM and SLSA-lite provenance attested (verified in-workflow); both OCI charts (`weftplane-fleet`, `weftplane-agent`) are keyless cosign-signed and each release creates a GitHub release with the chart packages attached. Release artifacts are produced by the shared `component-release.yml` workflow in `weftplane/weftplane`, invoked by `.github/workflows/release.yml`. The agent chart records the expected digest and the installer verifies.
- Credentials: bootstrap tokens hashed at rest, single-use; client certs 30 d / renewed over C7 (§5.10); signing key volume-mounted, never RBAC-read (§7.2); no secrets in any C7 frame (`manifest_set` contains `secretKeyRef` shapes only, per `design-operator.md` §7.4).
- C7 frames are never logged verbatim by the agent (they can embed config values — plain data only); log deny-lists follow `design-core.md` §7.6.

## 8. Testing strategy

| Layer | Approach |
|---|---|
| **C7 contract tests** | Protobuf + envelope fixtures published from this repo; **stub agent generated from the proto** consumed by Core's hub-conformance suite (`design-core.md` §8) and vice versa (stub hub for agent CI). Covers: handshake (token burn, nonce replay, wrong-CA refusal), per-cluster authz violations, revision monotonicity, ack/replay, chunked delivery, GOAWAY. A release may not cut if a consumer's C7 tests fail (the cross-repo conformance gate). |
| **Signature verification** | Tamper matrix: flip one byte of a CR in `manifest_set` ⇒ digest-set mismatch ⇒ no apply; strip signature ⇒ reject; wrong key ⇒ reject; rotated-key overlap acceptance; apply-set drift detected (`SyncFailed reason=DigestSetMismatch`). |
| **Revision monotonicity** | Across agent restarts (watermark persistence), hub replica kills (log replay), revision-gap resync, duplicate/reordered delivery (idempotent SSA); the same invariant double-checked at the Operator webhook (fixtures from `design-operator.md` §8). |
| **Authz drill** | Agent X requests cluster Y state / status ⇒ denied + audited on both ends; `agent/*` identity on a non-hub method refused (identity-class partitioning). |
| **Chaos** | Disconnect/reconnect storms (kill hub replica mid-push, mid-apply), ring rebalance under load, revoked-mid-stream drill (cut ≤ 60 s, dormant agent), quota exhaustion (backpressure holds, nothing lost). |
| **Rollout** | Wave gating, canary regression auto-abort, manual abort with/without rollback, joining cluster mid-rollout, controller-restart wave resumption; pre-flight deny blocks shipping with Event `PreflightBlocked` (`Placed=False`/`PreflightBlocked`) evidence. |
| **RBAC/Netpol** | kubectl-who-can style assertion of §7.2/§7.3 tables (incl. `secrets: none`); NetworkPolicy e2e (agent cannot reach anything but DNS/apiserver/hub; nothing dials Fleet but Core). |
| **Performance** | [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §11 SLO: desired-state propagation p95 < 2 s end-to-end on a 12-agent T0-scaled harness; wave-step completion; log-proxy throughput. |

## 9. Deployment and operations

### 9.1 Packaging

- `weftplane-fleet` chart (management cluster, version/appVersion 1.0.6): controller Deployment + RBAC (§7.2) + state ConfigMap + signing-key Secret mount (`secretName`/volume `0400`, never a plaintext value or RBAC read) + internal-API TLS Secret (`apiTLS.existingSecret`; required in-cluster, client CA mandatory) + NetworkPolicy. Values include `replicaCount` (1; >1 guarded until leader election exists, §9.2), `leaderElection.enabled: false` (not implemented), `fleetNamespace` (empty ⇒ release namespace; the standalone binary default is `weftplane-system`, matching Core and the umbrella install; umbrella/split-namespace installs outside `weftplane-system` must set Core `core.config.fleetNamespace`/`CORE_FLEET_NAMESPACE` and Fleet `fleet.fleetNamespace` or the umbrella release namespace consistently, with RBAC matching), `coreSelector`, `networkPolicy.coreNamespace`, fail-closed `networkPolicy.allowEgressCIDRs: []` (strictly validated IPv4/IPv6 CIDRs; catch-all `/0` refused unless the boolean `networkPolicy.allowAnyEgress: true`; `networkPolicy.enabled`/`allowAnyEgress` type-checked as booleans) / `networkPolicy.allowAnyEgress: false` / `networkPolicy.apiserverPodPorts: []`, optional `image.digest` (`sha256:<64 hex>`), `extraEnv`, `resources`. Installable only alongside Core (Fleet is meaningless alone; the chart asserts Core connectivity on startup). The ops listener `:8081` serves `/healthz`, `/readyz` and `/metrics` (§9.3).
- `weftplane-agent` chart (workload cluster, version/appVersion 1.0.6): agent Deployment + ClusterRole + own-namespace Role/RoleBinding + per-namespace pre-created RoleBindings + the opt-in namespace-creation hook companion Deployment/SA/ClusterRole/ClusterRoleBinding (`rbacSync.enabled: false` default; set `true` to enable and acknowledge the cluster-wide `rolebindings create` residual, §7.3) + NetworkPolicy (§7.6) + pinned platform CA + cosign public keys (a **Secret**, mounted `0400`; `signerKeys.secretName` empty = observe mode, §7.5) + credentials PVC (`credentials`, dynamic-provisioner StorageClass required). `image.digest` (`sha256:<64 hex>`) optionally pins both the agent and the rbac-sync companion by digest. Explicit `networkPolicy.apiserverCidrs`/`hubCidrs` are strictly validated (and must be lists; catch-all `/0` refused unless boolean `allowAnyEgress: true`; `autoDetect`/`allowAnyEgress` type-checked). The chart ships **no CRD schemas**: pre-apply validation schemas come from the Operator chart artifacts (`design-operator.md` §7.6.2), and the `AgentFleet` CRD ships in the Fleet chart (`charts/fleet/crds`), not the agent chart.
- Images multi-arch, cosign-signed, SBOM-attested; compatibility matrix (Core minor ↔ agent minor, C7 `wefteventversion`) published per release — agents may lag one Core minor (`design-core.md` §9).

Implementation notes: the `AgentFleet` CRD and its types are hand-written and used through a client-go structured client (no controller-runtime); the fleet chart ships the CRD (group `agents.weftplane.io`), and the fleet controller is the sole writer of `AgentFleet.status` — co-install with the Operator chart requires no changes to it. Per-CR readiness rides the existing `StatusReport.conditions` snapshots (§5.3): the agent populates them by list/get on the applied CRs, and the hub maps conditions to wave-gate readiness.

Agent chart values (excerpts; the full contract is `charts/agent/values.yaml` and `charts/agent/README.md`):

```yaml
replicaCount: 1
image: { repository: ghcr.io/weftplane/weftplane-agent, tag: "", digest: "" }   # digest sha256:<64 hex> wins over tag; "" ⇒ chart appVersion
hub:
  namespace: weftplane-system
  endpoint: ""                           # "" ⇒ weftplane-core.<hub.namespace>.svc:9443 (same-cluster / T2 dev)
                                         # remote hub MUST set it explicitly (e.g. hub.weftplane.example:9443)
  ca:                                    # exactly one source mounted: secretRef wins when set
    configMapRef: { name: weftplane-platform-ca, key: ca.crt }
    secretRef: { name: "", key: ca.crt }
cluster:
  name: ""                               # REQUIRED at render time; must equal the bootstrap token's cluster
  bootstrapSecretRef: { name: weftplane-bootstrap, key: token }   # written by wftctl cluster register
credentials:                             # PV backing the issued credential; must survive reschedules
  storageClass: ""                       # explicit required for helm template; auto-detected live
  accessModes: [ReadWriteOnce]
  size: 1Mi
capabilities: [log-proxy]                # log-proxy, defense-probe, policy-snapshot (proto-frozen hooks)
defenseProbe: { enabled: false }         # workload counterpart of design-core.md §7.9 (§5.8)
signerKeys:                              # pinned cosign PUBLIC keys, from a Secret mounted 0400
  secretName: ""                         # "" = observe mode; set ⇒ fail-closed verification
  keys: [cosign.pub, cosign.next.pub]
  strict: false                          # true ⇒ refuse every delivery while no trust root is pinned
rbacSync:                                # opt-in namespace-creation hook companion (§7.3)
  enabled: false                         # true explicitly accepts cluster-wide rolebindings create residual
  interval: 30s
networkPolicy:
  autoDetect: true                       # lookup-derived apiserver CIDRs / hub CIDRs / storageClass
  allowAnyEgress: false                  # true ⇒ apiserver+hub rules collapse to single 0.0.0.0/0 rule
  apiserverCidr: ""                      # explicit override; empty ⇒ auto-detect
  apiserverCidrs: []                     # explicit override list; wins over apiserverCidr
  apiserverPort: 0                       # 0 ⇒ 443 explicit CIDRs, 6443 auto-derived
  hubCidr: ""                            # explicit override; empty ⇒ Core-pod node podCIDR (same cluster)
  hubCidrs: []                           # explicit override list
  hubPort: 9443
managedNamespacePrefix: wp-
rolebindingNamespaces: []                # explicit wp-* bindings; merged with auto-detected minus release ns
resources: { requests: {cpu: 50m, memory: 64Mi}, limits: {cpu: 500m, memory: 256Mi} }
```

`helm template` / client dry-run performs no `lookup`: with `autoDetect` on and no explicit values the render fails with a checklist of the exact values to set (`credentials.storageClass` is always required explicitly there).

### 9.2 High availability

- **Fleet controller:** single active replica: all fleet state is derivable *except* the Core→Fleet registry projection, so the chart renders a state ConfigMap mirroring the registry rows, shipped payloads and per-run acked/conditions snapshots (boot reload; missing/corrupt data boots empty and continues; deletion of the ConfigMap = state reset, re-seed required). The state ConfigMap is namespace-readable and carries NO secrets — AgentFleet values must never hold secret material (`secretKeyRef` indirection is the only secret path, §7.2/§7.7). The chart's render guard fails any `replicaCount > 1` unless `leaderElection.enabled: true` — which is **not implemented** in v1.0.x (intentional deferral). Note that a leader lease alone would not complete 2-replica correctness: the blocking gap is the sink — `StatusIngest.Report` lands via the Service on either pod, and a follower's controller holds no runs, so the report is silently dropped. Full 2-replica support requires the lease AND shared state AND a ConfigMap-mediated report replay so the leader observes follower-landed reports. Ship the three together or not at all.
- **Weft Agent:** single replica (its workload cluster's only writer for fleet state). Failure mode: agent down ⇒ deliveries buffer in `events.agent_desired_state` and replay on reconnect (§5.6) — availability of the agent gates *delivery*, never *correctness*; running workloads are unaffected (the platform availability/correctness split). `exec` liveness is telemetry-only: `probeState` always exits 0 — the state name is the signal, and neither Dormant (agent-managed sleep) nor CertExpired (credential lives on the PVC) is restart-recoverable; the streamer's real failure path is process exit, which the kubelet restarts anyway.

### 9.3 Metrics, probes, SLOs

Fleet controller metrics — **emitted** on the unauthenticated ops listener `:8081/metrics` in Prometheus text exposition format (`internal/fleetctl/metrics.go`; GET/HEAD only, 405 otherwise, `text/plain; version=0.0.4; charset=utf-8`). The internal API on `:9443` stays sa/core-pinned; `/metrics` carries no manifest content, and its labels are limited to fleet identity (`fleet=<namespace>/<name>`), cluster names, wave number and enum-like counters (`state`, `cause`, `reason`). Counters are initialized to zero for the known label values so the series exist before the first event.

| Metric | Meaning |
|---|---|
| `fleet_rollout_wave_progress{fleet,wave,state}` | gauge; clusters in the current wave: `state="ready"` (sustained-Ready, two consecutive heartbeats) vs `state="targeted"`. `wave` is the 1-based current wave; a completed rollout reports its final wave, a halted rollout reports zero Ready. |
| `fleet_revision_lag{fleet,cluster}` | gauge; hub-assigned (shipped) revision minus the cluster's last acked revision (clamped at 0; 0 when never shipped). |
| `fleet_policy_enforced{fleet,cluster}` | gauge; per-cluster defense-probe result relayed from the `PolicyEnforced` status condition: 1 = True, 0 = False/Unknown. Absent when the probe is not enabled/configured. |
| `fleet_preflight_denied_total` | counter; pre-flight denial episodes on new-payload shipments — counted once per distinct (cluster, reason) block, so retries of the same block do not inflate it and only a changed reason re-arms (should be nonzero only under real policy hits). A deny ships nothing and emits Event `PreflightBlocked`. |
| `fleet_aborts_total{cause}` | counter; `manual` (the `fleet-abort` annotation path) \| `regression` (tracker auto-abort on SyncFailed/Ready=False after Ready=True). |
| `fleet_placement_failed_total{reason}` | counter; `RenderBudgetExceeded` when `placement.Compose` exceeds the 1 MiB render budget, otherwise `ComposeFailed`; each failure also emits Event `PlacementFailed` naming cluster, revision and reason. |

Agent metrics — **limitation:** the heartbeat wire frame is frozen by C7 (Core's contract pin: `Heartbeat` fields are exactly `state=1`, `cert_expires_in=2`; `agent_version` is `StatusReport` field 3, not a Heartbeat field), so agent-side counters are not pushed as a metrics map in v1.0.x. The status frames carry `agent_version`, `applied_fleet_revision`, per-CR `conditions` snapshots, `capabilities_healthy` and the `PolicyEnforced` condition; Core can derive connected/cert-expiry signals from the heartbeat and version from the status frame, and Fleet exposes the enforcement-probe gauge as `fleet_policy_enforced` (above). The specified agent metric names (`core_agent_connected`, `core_agent_apply_duration_seconds`, `core_agent_apply_failures_total{reason}`, `core_agent_reconnects_total`, `core_agent_cert_expires_in_seconds`, `core_agent_log_denied_total`, `core_agent_policy_enforced{cluster}` — the last being Core's counterpart of `design-core.md` §7.9's `core_policy_admission_present`) require an additive C7 heartbeat metrics extension coordinated with Core (proto change) and are not emitted by this repo's agent today. The agent stays zero-inbound (no local metrics port, decision log §12).

Probes: agent uses exec probes only (§3.4.6); Fleet uses standard HTTP `/healthz` `/readyz` on the ops listener (`:8081`). **SLOs ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §11):** control-stream desired-state propagation p95 < 2 s end-to-end (CR/AgentFleet write → applied+acked in the workload cluster); abort propagation < 5 s from decision to last GOAWAY/revision.

### 9.4 Upgrade, downgrade, agent lifecycle

- **Fleet upgrades:** normal Helm upgrade; CRD-state-only (§4.2) means no data migration; downgrades allowed within the v1alpha1 compatibility rules.
- **Agent upgrades (Weft Agent lifecycle is Fleet's per [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md)):** the agent chart is upgraded in the workload cluster by the cluster admin (Helm/GitOps) — the agent does **not** self-upgrade (§11). Fleet enforces the *compatibility floor*: agents report `agentVersion` at connect; an agent older than the published floor receives a GOAWAY with reason `upgrade-required` and a clear error (its last verified state keeps running). Version drift per cluster is surfaced via `io.weftplane.agent.status` and the compatibility matrix.
- **Offboarding:** cluster delete/retire (Core) ⇒ revocation (§5.10) + Fleet removes the placement entry and flags in-flight rollouts (F-fleet-6); agent chart uninstall is the cluster admin's final step.
- **Air-gap:** the fleet chart, the agent chart, the Operator chart's CRD schemas (`design-operator.md` §7.6.2 — the agent chart itself carries no CRD schemas, §9.1) and the pinned keys ship in the mirror; no Fulcio/Rekor network calls (key-pair cosign, §7.5); the hub endpoint is the in-cluster/intranet Core.

## 10. Risks

| # | Risk | Impact | Mitigation |
|---|---|---|---|
| RF-1 | C7 churn before Core's hub implementation stabilizes | Hub rework, delayed topology demo | C7 v1 frozen before the hub build; contract tests both directions with stubs; additive-only within `wefteventversion` 1 |
| RF-2 | `AgentFleet.status.perCluster` object size at large fleet counts | etcd limits, slow status writes | ~1 KiB/cluster bound documented; sharding is future work (§11); render budget guards payload size (§3.2 rule 4) |
| RF-3 | Agent SA scope drift (a render demands a verb the agent lacks) | Silent apply failures | Renders constrained by `design-operator.md` §7.6; apply failures surface as `SyncFailed` with the missing verb; RBAC assertion tests in CI |
| RF-4 | Signing-key compromise or misuse | Fleet becomes a malicious deploy channel | Key volume-mounted, rotation + dual-key overlap; pre-flight sequencing (deny-ship) adds a second independent gate; compromise runbook (rotate + re-sign + fleet resync) |
| RF-5 | Wave flapping (Ready oscillation) thrashes abort/revert | Rollout storms | Regression gate uses sustained-Ready (two consecutive heartbeats) before advancing; abort window hysteresis; per-cluster revision dedup |
| RF-6 | GitOps delivery mode (b) leaves a verification residual (no in-cluster verifier) | Unsigned apply possible in mode (b) | Documented residual (§11); mode (b) is not in v1.0.x |
| RF-7 | Fleet RBAC `patch` on `agentfleets` is resource-scoped, not field-scoped | A compromised Fleet SA could mutate other AgentFleet metadata or `spec` (including `weftplane.io/workspace`, `weftplane.io/release-namespace`, or `releaseRef`); Core trusts the annotation as sole ownership authority | Fleet code patches only `weftplane.io/workspace` via key-scoped merge patch (§3.2 rule 6, tested); add an admission policy pinning writer/field ownership if the residual matters, or a future field-scoped write path (§7.2) |
| RF-8 | Non-NotFound source-release read errors (e.g. 5xx, 403, timeout) leave the mirrored `weftplane.io/workspace` annotation untouched | Ownership could linger after release revocation while reads keep failing (revocation lag) | Deliberate availability tradeoff to avoid deleting ownership on non-NotFound API errors; empty `releaseRef.name`, an invalid `weftplane.io/release-namespace` annotation, and NotFound remove ownership immediately (fail closed); a later successful reconcile read clears the marker. Removing on all read errors is the strict fail-closed alternative (§3.2 rule 6) |
| RF-9 | Cross-namespace source pointer and cluster-wide read ClusterRole | `weftplane.io/release-namespace` is an untrusted AgentFleet annotation; a compromised/miswritten pointer could target another namespace's `AgentRelease`, and Fleet's ClusterRole can read source CRs cluster-wide | Annotation is validated as a DNS-1123 label and resolved fail-closed (invalid = marker removed + reconcile error, no fallback; §3.2 rule 6, tested); source ClusterRole is read-only `get`-only (no writes, no secrets; §7.2); ownership stays Core-enforced from the copied `weftplane.io/workspace` marker; pin AgentFleet annotation writers with admission policy. Related residual: RF-7 (AgentFleet patch scope) and RF-8 (revocation lag on read errors) |
| RF-10 | Opt-in namespace-creation hook companion (`rbacSync`) holds cluster-wide `rolebindings create` when enabled | A compromised companion SA can create arbitrary RoleBindings (escalation path); Kubernetes RBAC cannot constrain `create` by `resourceName` or `roleRef` | `rbacSync.enabled` defaults to `false`; the default path pre-creates static `rolebindingNamespaces` bindings and the agent holds no RoleBinding writer. Enabling the hook is an explicit opt-in acknowledging the residual; its `get` is pinned to `resourceNames: [<agent name>]`, `namespaces` is `list`-only, and the process writes only the fixed binding shape (§7.3, §9.1) |

## 11. Open questions

Status of each deferred capability is explicit: **implemented** items are marked so; the rest are intentional deferrals with no code in v1.0.x.

| # | Question | Owner | Target / status |
|---|---|---|---|
| 1 | Per-cluster defense-in-depth Gate profile: distribution mechanics for the policy snapshot inside the workload cluster (who materializes it where) and the audit-forwarding append format. C7 message contracts are frozen in §5.8; the profile semantics are Gate's (`design-gate.md`). **Deferred:** the C7 frames (`policy_snapshot`, `audit_forward`) exist in the proto, but the agent default-ignores them and performs no bundle verification/forwarding; only the read-only `defenseProbe` presence check ships (§5.8). | Fleet + Gate | with the Gate profile |
| 2 | GitOps delivery mode (b) blocking-enforcement residual: with no verifier in-cluster (no agent apply, no per-cluster Gate), a synced-but-unsigned apply is detection-only today. Options: require the per-cluster Gate for mode (b), or a minimal agent-hosted loopback verifying webhook. **Deferred:** mode (b) is not shipped; C7/agent delivery (mode a) is the only delivery path (RF-6). | Fleet + Gate | when mode (b) ships |
| 3 | Agent self-upgrade over the control stream (pull new chart/image via the hub, apply with a self-transition) — removes the manual chart-upgrade step. **Deferred:** the agent is upgraded only by Helm/GitOps from the workload cluster (§9.4); no self-upgrade code exists. | Fleet | future release |
| 4 | `wftctl fleet abort/rollback` CLI surface: exact verbs, output contract, and whether abort is a Core REST verb (`/v1/fleets/{name}:abort`) or a CR patch from CLI-side GitOps. (The abort annotation mechanism is pinned in §3.3; the bootstrap Secret name `weftplane-bootstrap` + `--secret-name` override is pinned in §3.4.) **Implemented (Core v1.0.10, CLI v1.0.8):** Core exposes `GET /v1/workspaces/{workspace}/fleets`, `GET .../fleets/{name}` (`release.read`), and `POST .../fleets/{name}:abort` (`release.write`) — a key-scoped JSON merge patch setting `agents.weftplane.io/fleet-abort` to `<generation>` or `<generation>:rollback`, auditing `fleet.abort`, and preserving existing annotations. CLI v1.0.8 ships `wftctl fleet status [name]` and `wftctl fleet abort <name> [--rollback] [--yes]` against those Core routes (`design-cli.md` §6.6); the CLI never patches Fleet CRs directly (REST-only). Fleet honors the `agents.weftplane.io/fleet-abort` annotation and counts the abort as `fleet_aborts_total{cause="manual"}` (§9.3). | CLI + Fleet | shipped (`design-cli.md` §6.6) |
| 5 | Fleet sharding for > ~200 clusters (status size, wave fan-out, hub connection counts per Core replica). **Deferred:** single controller/one fleet state per AgentFleet; no sharding code; `AgentFleet.status.perCluster` remains a single status object (RF-2). | Fleet + Core | future release |
| 6 | Lens error-rate abort signal (the platform requirement: "abort on Ready-condition regression **or Lens error-rate signal**") — v1.0.x aborts on Ready/SyncFailed regression only; wiring a Lens metric into the wave gate needs a Lens query hook. **Deferred:** the only abort causes are `manual` and `regression` (§9.3). | Fleet + Lens | future release |
| 7 | Placement for heterogeneous clusters (arch/GPU/region constraints as selector dimensions beyond free-form labels) — is a typed constraint schema needed? **Deferred:** placement selects on free-form labels + per-cluster overrides only; no typed constraint schema exists. | Fleet | future release |

## 12. Decision log

| Decision | Rationale | Alternatives |
|---|---|---|
| **Cluster registry split:** Core owns identity/credentials/revocation (`iam.clusters`); Fleet owns placement against a Core-fed projection (label source stays `iam.clusters.labels`); sync is Core→Fleet via `ClusterRegistry.Update`. Resolves the cluster-metadata ownership question in `design-core.md` | Components never read one another's schemas; the Fleet-never-calls-Core rule; hub→spoke is the allowed direction; "Fleet-registered clusters" (`design-operator.md` §4.7) honored | Fleet reads `iam.clusters` directly (rejected: DB-role isolation); new cluster CRD (rejected: schema churn for a projection); Fleet→Core GET (rejected: Fleet-never-calls-Core) |
| **T2 delivery:** Fleet renders the per-cluster **CR set** (not runtime children); Core's AgentFleet-aware projector pulls it from Fleet's `DesiredState.GetCurrent` and appends to `events.agent_desired_state`; the workload Operator renders children | CRs stay desired-state truth; agent stays schema-bound and minimal; children always rendered by the Operator (one rendering code path, `design-operator.md` §3.5) | Fleet renders children (rejected: duplicates adapters, breaks digest-set signing over CRs); Fleet writes `agent_desired_state` directly (rejected: Core's schema); Fleet pushes to Core (rejected: Fleet-never-calls-Core) |
| **Revision assignment:** per-cluster monotonic `uint64` assigned by Fleet; Core's `(cluster_id, revision)` PK is the serialization point; agent rejects ≤ last applied | Per-cluster authorization binding; matches the Core §4.3 schema exactly | Core assigns (rejected: would couple Core to placement); generation-based (rejected: not per-cluster) |
| **Pre-flight sequencing:** Fleet requests the Gate pre-flight through Core (hub path, `eval_point=fleet-preflight`, advisory-graded but *sequencing*); a deny — or an unavailable pre-flight — ships nothing | Management-first enforcement (`design-gate.md` §6.6.1); fail-closed on unavailability (no advisory escape on the fleet path) | Fleet→Gate direct (rejected: hub-and-spoke); pre-check advisory-allow-ship (rejected: contradicts management-first intent) |
| **Signing:** cosign key-pair over the canonical digest-set (+ revision + cluster); private key volume-mounted in Fleet; public key pinned in the agent chart; dual-key 30-day rotation overlap | Signature verification before apply; air-gap support with zero Fulcio/Rekor dependency; digest-set identity from `design-operator.md` §5.5 | Keyless/Fulcio (rejected: network dependency); sign each CR individually (rejected: no set-level binding) |
| **Envelope:** CloudEvents 1.0 structured JSON + `wefteventversion` on every C7 frame, over a ConnectRPC bidirectional stream | Platform envelope/transport uniformity; versionable without type churn; ConnectRPC is the platform transport standard | Raw protobuf without envelope (rejected: loses versioning/event tooling); WebSocket (rejected: platform standard is ConnectRPC) |
| **Zero-inbound agent:** no containerPorts, no Service; exec probes; self-metrics pushed on the stream | Mechanizes the trust-boundary rule ([design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) §4) instead of stating it; smallest possible workload-cluster footprint | Localhost metrics port (rejected: still an inbound listener, contradicts G-F6) |
| **Abort semantics:** manual (annotation-driven) + automatic (Ready-regression); both produce **new** revisions; auto-abort default-on with sustained-Ready hysteresis | The platform rollback rule (new revision, never in-place) + the abort requirement; CRD-only state (§4.2) derivable after crashes | In-place revert (rejected); opt-in auto-abort (rejected: regression-abort is the expected behavior) |
| **Agent credentials on C7:** 30-day certs renewed over the stream with 24 h dual-cert overlap; bootstrap token single-use/burned; revocation cut ≤ 60 s | Credential-lifecycle requirement verbatim; overlap prevents bricking on a lost renewal frame | Shorter cert TTL (rejected: renewal churn for no gain); agent-pushed CSRs only (rejected: hub-side issuance is simpler) |
| **No OCM/Sveltos/Rancher in v1.0.x:** C7 + agent is the delivery mechanism; external fleet managers may integrate later as delivery adapters | OCM/Sveltos add their own controllers and trust assumptions; C7 is small enough to own end-to-end; keeps the egress-only guarantee enforceable in one place | OCM placement driver (deferred); Sveltos (same) |
| **CRD-only Fleet state** (no `fleet` Postgres schema): placement/rollout/bookkeeping in `AgentFleet.status` + deterministic re-render | The platform store table is untouched; crash-safe by re-derivation; one less store | `fleet` schema (rejected: schema amendment + DB role for marginal benefit at this scale) |
| **Status fan-in via Core→Fleet `StatusIngest`**; Fleet is the sole writer of `AgentFleet.status`; Core never writes it | Exactly-one-writer discipline; the Fleet-never-calls-Core direction is preserved | Core writes AgentFleet.status (rejected: two writers) |
| **StatusIngest trust boundary:** agent-reported `StatusReport` contents are untrusted input steering only gated hub-side decisions (Tracker.Observe, wave gate, auto-abort); a CR write can force revert/accelerate wave — bounded by hub-signed revert (payloads come from the store's previously-published revisions, revision-monotonic). The transport is mTLS and the peer is pinned to `sa/core` (`server.RequireCoreCaller`, §5.9), so only Core can call StatusIngest; **per-agent writer identity/attribution past the relaying Core identity is deferred hardening** (Core relays agent frames; the report envelope carries no independent agent signature checked by Fleet) | A malicious/broken agent or CR write must not be able to inject arbitrary revert payloads — reverts replay store history, never report content; auto-abort stays possible without trusting the reporter; the sa/core peer pin closes the unauthenticated-management-plane hole and only per-agent attribution past the relay remains | Trust report content outright (rejected: contradicts the zero-trust relay model); gate auto-abort on something other than reports (rejected: regression-abort from reported Ready is required); per-agent StatusIngest mTLS earlier (rejected: deferred by explicit decision; transport mTLS + sa/core pin is in place) |
| **Namespace-creation hook via an opt-in separate companion SA (`rbac-sync`)** rather than granting the agent SA `rolebindings create` | Kubernetes RBAC cannot constrain `create` by `resourceName` or constrain the `roleRef` of the created binding, so any binding-writer can bind any ClusterRole; isolating the capability in a companion Deployment keeps the agent SA free of RoleBinding writes, but the companion SA's cluster-wide `rolebindings create` is itself an escalation path if compromised (the process only writes the fixed binding shape, but RBAC cannot confine create). Because that residual is inherent, the hook is **opt-in (`rbacSync.enabled: false` default)**: enabling it explicitly acknowledges the risk, while the default path pre-creates static `rolebindingNamespaces` bindings with no binding writer (§7.3, RF-10) | Agent SA writes RoleBindings (rejected: S-fleet-2.2 escalation surface); hook enabled by default (rejected: cluster-wide RoleBinding creator granted without explicit operator opt-in); no hook/static-only (kept as default path: namespaces created after install need editing `rolebindingNamespaces` unless the hook is opted in); user-supplied controller (rejected: extra install dependency) |
| **Fleet metrics on the ops listener `:8081/metrics`** (hand-rolled Prometheus text exposition, no new dependency) rather than a pinned API or agent metrics port | `/metrics` is scrapeable without breaching the sa/core internal-API pin; no manifest content is exposed (labels carry only fleet namespace/name and cluster names); the agent stays zero-inbound (§9.3). Fleet NetworkPolicy admits only Core → 9443, so scraping `:8081` requires `kubectl port-forward` or an explicit ingress rule. Agent-side `core_agent_*` counters need an additive C7 heartbeat field coordinated with Core | Metrics on `:9443` (rejected: would expose it past the sa/core pin or complicate the pin); agent localhost metrics port (rejected: contradicts G-F6); Prometheus client dependency (rejected: surface is six metrics) |
| **Defense probe reported as a `PolicyEnforced` status condition** (set-level, no object ref) and relayed as `fleet_policy_enforced{fleet,cluster}` | Uses the existing `StatusReport.conditions` relay with no C7 change; the probe stays read-only and chart-gated (`defenseProbe.enabled` grants the VWC `get` rule); policy-snapshot/audit-forward frames remain unimplemented pending the Gate profile (§5.8, §11) | New C7 message (rejected: frozen contract, condition relay already exists); a new Heartbeat field (rejected: frozen by the Core contract pin) |
