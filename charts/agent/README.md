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
  default. The burned one-time bootstrap token makes re-issuance on a new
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
  fails with Forbidden.
- `networkPolicy.apiserverCidr(s)` / `hubCidr(s)` — egress pins; explicit
  values always win, otherwise `networkPolicy.autoDetect` derives them, and
  the render fails (with the values to set) if neither is available.

## Auto-detection (`networkPolicy.autoDetect`, default `true`)

When an explicit value is empty, the chart uses Helm `lookup` against the
live cluster:

| Value | Derivation |
|---|---|
| `networkPolicy.apiserverCidrs` | InternalIP of every control-plane node (label `node-role.kubernetes.io/control-plane`, legacy `.../master`), as `/32` (or `/128` for IPv6), one egress rule per node. |
| `networkPolicy.hubCidrs` | `podCIDR` of the node(s) running Core pods (`app.kubernetes.io/name=weftplane-core`) in `hub.namespace`; all node `podCIDR`s when no Core pod is found. |
| `credentials.storageClass` | the default StorageClass (stable annotation, then the legacy beta one). |
| `rolebindingNamespaces` | namespaces matching `managedNamespacePrefix`, excluding the release namespace. |

Explicit values always win; auto-detection is a convenience, never an
override. Two caveats:

- Hub-CIDR derivation assumes Core runs in the **same cluster** as the
  agent. For a remote hub (the normal production topology) set `hubCidr`
  explicitly — otherwise the rule pins the local pod CIDR and egress to the
  hub is dropped.
- `lookup` returns no data under `helm template` or client-side dry-run.
  If explicit values are also empty there, the render fails with a
  checklist of exactly which values to set. Use `helm template` with an
  explicit values file (or `helm install` against the cluster) for
  validation.

The apiserver port defaults to `6443` (the auto-detected node InternalIP is
the post-DNAT destination the CNI sees). Set `apiserverPort: 443` when
pinning the in-cluster Service ClusterIP instead.

## Bootstrap token and credential persistence

`cluster.bootstrapSecretRef` (default `weftplane-bootstrap` / `token`) is
the one-time token written by `wftctl cluster register`. It burns
server-side at first certificate issuance. The issued credential persists on
the `<release>-credentials` PVC; deleting that PVC (or rescheduling to a
node without the PV) makes recovery impossible without a fresh token
(`:rotate-token`). See `templates/NOTES.txt` after install for the full
warning and verification commands.
