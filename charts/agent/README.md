# weftplane-agent chart

Helm chart for the Weft Agent: the egress-only control-stream client that
runs in each workload cluster (no inbound ports; see
[docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)).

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
  (fail-closed). Empty secretName = observe mode.
- `rolebindingNamespaces` — explicit `wp-*` namespaces the chart
  pre-creates RoleBindings in. Merged with namespaces auto-detected by
  `managedNamespacePrefix` and deduped; the release namespace is always
  excluded (the own-namespace binding covers it). The agent never writes
  RoleBindings itself, so an apply into a namespace missing from this list
  fails with Forbidden. **RBAC scope:** with `autoDetect=true` (default) the
  agent ClusterRole is bound in *every* namespace matching the prefix — broad
  by design for a zero-manual install. For least privilege, set
  `networkPolicy.autoDetect=false` and list exactly the target namespaces.
- `networkPolicy.apiserverCidr(s)` / `hubCidr(s)` — egress pins; explicit
  values win over auto-detection, otherwise `networkPolicy.autoDetect`
  derives them, and the render fails (with the values to set) if neither is
  available. Empty-string list entries are ignored. `0.0.0.0/0` / `::/0` is
  refused unless `networkPolicy.allowAnyEgress: true` (the explicit opt-in),
  and `allowAnyEgress: true` takes precedence over explicit CIDRs (see below).

## Auto-detection (`networkPolicy.autoDetect`, default `true`)

When an explicit value is empty, the chart uses Helm `lookup` against the
live cluster:

| Value | Derivation |
|---|---|
| `networkPolicy.apiserverCidrs` | InternalIP of every control-plane node (label `node-role.kubernetes.io/control-plane`, legacy `.../master`), as `/32` (or `/128` for IPv6), one egress rule per node. |
| `networkPolicy.hubCidrs` | `podCIDR` of the node(s) running Core pods (`app.kubernetes.io/name` is `weftplane-core` for standalone Core or `core` under the umbrella alias) in `hub.namespace`. If no Core pod is found: all node `podCIDR`s **only when `hub.endpoint` is empty** (same-cluster default); with an explicit `hub.endpoint` (remote hub) the list stays empty and the render fails asking for `hubCidr(s)`. |
| `credentials.storageClass` | the default StorageClass (stable annotation, then the legacy beta one). |
| `rolebindingNamespaces` | namespaces matching `managedNamespacePrefix`, excluding the release namespace. |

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
`apiserverCidr(s)` / `hubCidr(s)` are ignored rather than honored. Use it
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
