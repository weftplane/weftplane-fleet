# weftplane-agent chart

Helm chart for the Weft Agent: the egress-only control-stream client that
runs in each workload cluster (no inbound ports; see
[docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)).

## Required values

- `hub.endpoint` — REQUIRED `host:9443` (TLS-passthrough ingress to Core).
  A template-time `required` guard fails the install without it.
- `cluster.name` — REQUIRED: must equal the cluster name the bootstrap
  token was minted for (`POST /v1/clusters`). There is no fallback read
  from the bootstrap Secret — the agent sends this value verbatim at
  Register, and Core refuses any mismatch (`cluster_mismatch`), so a
  wrong or empty name crash-loops the agent at registration.
- `credentials` — requires a default StorageClass (or
  `credentials.storageClass`) with a dynamic provisioner. The burned
  one-time bootstrap token makes re-issuance on a new node impossible,
  so the credential volume must survive pod reschedules (emptyDir is not
  an option).
- `signerKeys.secretName` (when set) — the Secret MUST already carry
  every key listed in `signerKeys.keys` (default `cosign.pub`,
  `cosign.next.pub`) before install/upgrade; a missing file fails the
  agent at boot (fail-closed). Empty secretName = observe mode.
- `rolebindingNamespaces` — MUST list every `wp-*` namespace that will
  receive delivered work at install time: the agent never writes
  RoleBindings itself, so an apply into a namespace missing from the
  list fails with Forbidden.
- `networkPolicy.apiserverCidr` / `hubCidr` — REQUIRED egress pins unless
  `networkPolicy.allowAnyEgress: true`.
