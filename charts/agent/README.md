# weftplane-agent chart

[![CI](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml/badge.svg)](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/weftplane/weftplane-fleet)](https://github.com/weftplane/weftplane-fleet/releases)

Helm chart for the Weft Agent: the egress-only control-stream client that
runs in each workload cluster (no inbound ports; see
[docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)).

## Install and version

```sh
helm pull oci://ghcr.io/weftplane/weftplane-agent --version 1.0.6
helm install weftplane-agent oci://ghcr.io/weftplane/weftplane-agent --version 1.0.6 \
  -n weftplane-agent --create-namespace \
  --set cluster.name=<registered-cluster-name> \
  --set hub.endpoint=<hub-host>:9443
```

For a same-cluster install (agent and Core in one cluster, single-cluster /
T2 dev) omit `hub.endpoint` to use the default
`weftplane-core.<hub.namespace>.svc:9443`; set `hub.namespace` explicitly
when Core runs outside `weftplane-system` (see `hub.endpoint` below). Every
remote-hub install MUST pass `hub.endpoint`.

Chart version and `appVersion` are both `1.0.6` (image tag defaults to
`v1.0.6` when `image.digest` is empty). Production installs pin a digest
with `--set image.digest=sha256:<64 hex>`: when set the agent and opt-in
`rbac-sync` companion render `<image.repository>@<digest>` (tag ignored) and
a malformed digest fails the render. On a live install the chart derives
missing network CIDRs and the default StorageClass via Helm `lookup`; `helm
template` / client dry-run has no cluster, so pass explicit
`networkPolicy.apiserverCidr`, `networkPolicy.hubCidr` and
`credentials.storageClass` there (see Auto-detection below).

## Required values

- `cluster.name` — REQUIRED at render time: must equal the cluster name the
  bootstrap token was minted for (`POST /v1/clusters`). There is no fallback
  read from the bootstrap Secret — the agent sends this value verbatim at
  Register, and Core refuses any mismatch (`cluster_mismatch`), so a wrong
  or empty name would crash-loop at registration. The chart fails the render
  instead.
- `hub.endpoint` — `host:9443`. Empty defaults to
  `weftplane-core.<hub.namespace>.svc:9443`, which only resolves when the
  agent runs in the **same cluster** as Core (single-cluster / T2 dev). A
  remote hub MUST set it explicitly (e.g. the TLS-passthrough ingress host).
- `hub.namespace` — defaults to `weftplane-system` (the umbrella install).
  Feeds the endpoint default and the Core-pod lookup used for hub-CIDR
  auto-detection.
- `hub.ca` — exactly one source is mounted: `secretRef.name` wins when set,
  otherwise `configMapRef` (default `weftplane-platform-ca` / `ca.crt`).
- `credentials` — requires a StorageClass with a dynamic provisioner,
  explicit via `credentials.storageClass` or auto-detected as the cluster
  default on a live install. `credentials.storageClass` MUST be set
  explicitly for `helm template` / offline rendering (lookup has no cluster
  there). The burned one-time bootstrap token makes re-issuance on a new
  node impossible, so the credential volume must survive pod reschedules
  (emptyDir is not an option).
- `signerKeys.secretName` (when set) — the Secret MUST already carry every
  key listed in `signerKeys.keys` (default `cosign.pub`, `cosign.next.pub`)
  before install/upgrade; a missing file fails the agent at boot
  (fail-closed). Empty secretName = observe mode. `signerKeys.strict: true`
  is the strict-always flip: an unpinned agent refuses every delivery (the
  normal `rejected:signature` outcome) instead of observing; pinned agents
  enforce regardless. The Secret is mounted `0400`, never hub-delivered and
  never read via RBAC.
- `capabilities` — comma-joined declared capability set passed as
  `-capabilities` (default `[log-proxy]`). Known values: `log-proxy`
  (implemented), `defense-probe` (implied automatically when
  `defenseProbe.enabled=true`), `policy-snapshot` (proto-frozen hook; the
  agent ignores policy-snapshot frames until the Gate profile ships).
  `capabilities_healthy` in the status report lists only capabilities whose
  backing is healthy (e.g. `defense-probe` only when the probe succeeds).
- `defenseProbe.enabled` (default `false`) — enables the read-only
  enforcement-presence probe (design §5.8 / `design-core.md` §7.9): the
  agent reads `ValidatingWebhookConfiguration`
  `weftplane-gate-policy.weftplane.io` and checks owner annotation
  `weftplane.io/webhook-owner: gate`, reporting condition `PolicyEnforced`
  (`True` present / `False` absent or wrong owner / `Unknown` on read
  error). The chart grants the `validatingwebhookconfigurations`
  `get` ClusterRole rule only when enabled; Fleet surfaces the
  result as `fleet_policy_enforced{fleet,cluster}`.
- `rbacSync.enabled` (default `false`, opt-in) — namespace-creation hook
  (design §7.3). The default install path pre-creates RoleBindings in the
  `rolebindingNamespaces` list (merged with prefix auto-detection); the agent
  SA itself never writes RoleBindings (S-fleet-2.2). Enabling the hook renders
  a companion Deployment running the agent image's `rbac-sync` subcommand
  under its own ServiceAccount `<agent name>-rbac-sync` that reconciles the
  fixed agent RoleBinding into every `wp-*` namespace created after install
  (every `rbacSync.interval`, default `30s`; release namespace skipped).
  **Residual risk / explicit opt-in:** Kubernetes RBAC cannot constrain
  `create` by `resourceName` or `roleRef`, so enabling the hook grants the
  companion SA cluster-wide `rolebindings` `create` (and can therefore create
  arbitrary RoleBindings — a privilege-escalation path if that SA is
  compromised); its `get` is pinned to the binding name, and the process
  writes only the fixed binding shape and never mutates a mismatched binding.
  Setting `rbacSync.enabled=true` explicitly acknowledges this residual. For
  least privilege leave it `false`, set `networkPolicy.autoDetect=false`, and
  provide an explicit `rolebindingNamespaces` list (later namespaces must be
  added to the static list).
- `rolebindingNamespaces` — explicit `wp-*` namespaces the chart
  pre-creates RoleBindings in. Merged with namespaces auto-detected by
  `managedNamespacePrefix` and deduped; the release namespace is always
  excluded (the own-namespace binding covers it). The agent never writes
  RoleBindings itself, so an apply into a namespace missing from this list
  fails with Forbidden unless `rbacSync.enabled=true` (opt-in) creates the
  binding on the next sync. **RBAC scope:** with `autoDetect=true` (default)
  the agent ClusterRole is bound in *every* namespace matching the prefix —
  broad by design for a low-friction install. For least privilege, set
  `networkPolicy.autoDetect=false` and list exactly the target namespaces.
- `networkPolicy.apiserverCidr(s)` / `hubCidr(s)` — egress pins; explicit
  values win over auto-detection, otherwise `networkPolicy.autoDetect`
  derives them, and the render fails (with the values to set) if neither is
  available. The chart is fail-closed by default: `networkPolicy.apiserverCidrs`
  and `networkPolicy.hubCidrs` default to `[]`, `networkPolicy.allowAnyEgress`
  defaults to `false`, and no `0.0.0.0/0` rule is ever rendered by default.
  `apiserverCidrs`/`hubCidrs` must be lists of CIDR strings (a scalar string
  fails the render) and `apiserverCidr`/`hubCidr` strings; empty-string and
  null list entries are ignored. Every explicit entry is strictly validated
  as `<ip>/<prefix>` with no whitespace or zone: IPv4 is 4 decimal octets
  0–255 with prefix 0–32; IPv6 is 1–4 hex-digit groups with at most one `::`
  (fewer than 8 groups with `::`, exactly 8 without) and prefix 0–128;
  malformed entries fail the render. A prefix length of 0 (any `<addr>/0`,
  not just `0.0.0.0/0`/`::/0`) is catch-all and is refused unless
  `networkPolicy.allowAnyEgress: true` (the explicit opt-in). `autoDetect`
  and `allowAnyEgress` must be booleans (a string `"true"`/`"false"` fails
  the render). `allowAnyEgress: true` takes precedence over explicit CIDRs
  (see below), and catch-all entries are accepted in that mode.
- `image.digest` — optional `sha256:<64 lowercase hex>` image pin. When set
  the container renders `<image.repository>@<digest>` (tag ignored and the
  pod runs the digest); malformed values fail the render. Empty (default)
  keeps the existing `<repository>:<tag>` behavior (tag default `v1.0.6`).
  Applies to the agent Deployment and the opt-in `rbac-sync` companion
  (same image).

## Auto-detection (`networkPolicy.autoDetect`, default `true`)

When an explicit value is empty, the chart uses Helm `lookup` against the
live cluster:

| Value | Derivation |
|---|---|
| `networkPolicy.apiserverCidrs` | InternalIP of every control-plane node (label `node-role.kubernetes.io/control-plane`, legacy `.../master`), as `/32` (or `/128` for IPv6), one egress rule per node. |
| `networkPolicy.hubCidrs` | `podCIDR` of the node(s) running Core pods (`app.kubernetes.io/name` is `weftplane-core` for standalone Core or `core` under the umbrella alias) in `hub.namespace`. If no Core pod is found: all node `podCIDR`s **only when `hub.endpoint` is empty** (same-cluster default); with an explicit `hub.endpoint` (remote hub) the list stays empty and the render fails asking for `hubCidr(s)`. |
| `credentials.storageClass` | the default StorageClass (stable annotation, then the legacy beta one). |
| `rolebindingNamespaces` | namespaces matching `managedNamespacePrefix`, excluding the release namespace. (The opt-in `rbacSync` companion, when enabled, separately reconciles RoleBindings for `wp-*` namespaces created after install.) |

Explicit CIDR values win over auto-detection; auto-detection is a
convenience, never an override. Two caveats:

- Hub-CIDR derivation assumes Core runs in the **same cluster** as the
  agent. With an explicit `hub.endpoint` (remote hub, the normal production
  topology) and no Core pod found, auto-detection deliberately yields an
  empty list and the render fails asking for `hubCidr(s)` — it never
  silently pins the local pod CIDR.
- `lookup` returns no data under `helm template` or client-side dry-run.
  If explicit values are also empty there, the render fails with a
  checklist of exactly which values to set — including
  `credentials.storageClass`, which is required explicitly in that mode.
  Use `helm template` with an explicit values file (or `helm install`
  against the cluster) for validation.

**`networkPolicy.allowAnyEgress: true` takes precedence over explicit
CIDRs.** In that mode the apiserver and hub egress rules collapse to a
single `0.0.0.0/0` rule (the kube-system DNS rule stays pinned), so explicit
`apiserverCidr(s)` / `hubCidr(s)` are ignored rather than honored (they are
still format-validated, and catch-all `/0` entries are accepted). Use it
only for exotic networking where the pinned CIDRs cannot be determined.

`networkPolicy.apiserverPort` is conditional when unset: `443` when explicit
`apiserverCidr(s)` are pinned (preserves the 1.0.1 in-cluster Service
ClusterIP behavior), `6443` when the CIDRs were auto-derived from node
InternalIPs (the post-DNAT destination the CNI sees). Set it explicitly to
override either way (e.g. `6443` for manually pinned node CIDRs).

## Bootstrap token and credential persistence

`cluster.bootstrapSecretRef` (default `weftplane-bootstrap` / `token`) is
the one-time token written by `wftctl cluster register`. It burns
server-side at first certificate issuance. The issued credential persists on
the `<release>-credentials` PVC; deleting that PVC (or rescheduling to a
node without the PV) makes recovery impossible without a fresh token
(`:rotate-token`). See `templates/NOTES.txt` after install for the full
warning and verification commands.
