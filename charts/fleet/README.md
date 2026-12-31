# weftplane-fleet chart

[![CI](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml/badge.svg)](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/weftplane/weftplane-fleet)](https://github.com/weftplane/weftplane-fleet/releases)

Helm chart for Weftplane Fleet: the multi-cluster placement and rollout
control plane (see
[docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)).
Installed alongside Core: Core's hub pulls desired state from Fleet's
internal API on `:9443` and relays agent status back to it; the in-process
caller pin accepts only `sa/core`.

## Install and version

```sh
helm pull oci://ghcr.io/weftplane/weftplane-fleet --version 1.0.6
helm install weftplane-fleet oci://ghcr.io/weftplane/weftplane-fleet --version 1.0.6 \
  -n weftplane-system \
  --set signingKey.secretName=<signing-key-secret> \
  --set apiTLS.existingSecret=<api-tls-secret>
```

Chart version and `appVersion` are both `1.0.6` (image tag defaults to
`v1.0.6` when `image.digest` is empty). Production installs pin a digest
with `--set image.digest=sha256:<64 hex>`: when set the pod image renders as
`<image.repository>@<digest>` (tag ignored) and a malformed digest fails the
render. The chart's NetworkPolicy is fail-closed: no apiserver egress rule
renders until `networkPolicy.allowEgressCIDRs` is pinned (update the install
command above with `--set 'networkPolicy.allowEgressCIDRs={<cidr>,...}'`,
add `networkPolicy.apiserverPodPorts={6443}` on post-DNAT CNIs such as
Calico/Canal, or opt into `networkPolicy.allowAnyEgress=true` for
development). Entries are strictly validated IPv4/IPv6 `<ip>/<prefix>`
CIDRs; catch-all `/0` entries are refused unless `allowAnyEgress` is the
boolean `true` (a string `"true"` fails the render). Core 9443 and cluster
DNS egress always render. The agent has its own chart:
`oci://ghcr.io/weftplane/weftplane-agent` (`--version 1.0.6`).

## Metrics and probes

The ops listener on `:8081` serves `/healthz`, `/readyz` and a Prometheus
text-format `/metrics` endpoint (unauthenticated; the internal API on `:9443`
stays sa/core-pinned). The NetworkPolicy admits only Core on `9443`, so
`:8081` is NOT reachable from the pod network by default: scrape via
`kubectl port-forward` or add an explicit ingress rule for the scraper.
Series (labels carry fleet `namespace/name` and cluster names only — no
manifest content):

- `fleet_rollout_wave_progress{fleet,wave,state}` — clusters `ready` /
  `targeted` in the current wave
- `fleet_revision_lag{fleet,cluster}` — assigned revision minus last acked revision
- `fleet_policy_enforced{fleet,cluster}` — defense-probe presence (1/0; absent when
  the probe is not enabled)
- `fleet_preflight_denied_total` — pre-flight denial episodes
- `fleet_aborts_total{cause}` — `manual` | `regression`
- `fleet_placement_failed_total{reason}` — `RenderBudgetExceeded` |
  `ComposeFailed`

## Pod security

The pod runs non-root (UID/GID `65532`) with `runAsNonRoot: true`,
`seccompProfile: RuntimeDefault` and `fsGroup: 65532` (so the kubelet adds
group-read to the `0400` Secret mounts). The container drops `ALL`
capabilities, sets `allowPrivilegeEscalation: false` and mounts the root
filesystem read-only — the binary writes no files (fleet state is the state
ConfigMap via the API; signing key and TLS material are read-only mounts).
Override `podSecurityContext` / `securityContext` in values to relax these;
setting either to `null` omits that `securityContext` from the rendered pod.

## Required values / footguns

- `replicaCount` — keep at `1`. Fleet state lives in one pod's memory
  mirrored to the state ConfigMap; 2 replicas are not supported without
  the full protocol, and the template fails any render that sets
  `replicaCount > 1` without explicitly flipping
  `leaderElection.enabled` (which is not implemented — the render guard
  exists so nobody walks into it silently).
- `signingKey.secretName` — the chart only mounts the Secret; the cosign
  key material is provisioned out-of-band (never an env value).
- `apiTLS.existingSecret` — unset = plaintext internal listener (dev
  only outside a cluster, logs loudly; in-cluster refuses to boot without
  TLS). TLS installs REQUIRE the client CA: the binary refuses to boot a
  keypair without one (the sa/core caller pin refuses every caller without
  verified chains).
- `fleetNamespace` — empty ⇒ the release namespace, which is also where
  the RBAC Role applies; override only when the AgentFleet CRs
  deliberately live elsewhere and RBAC is provisioned to match. The chart
  always passes `-fleet-namespace` explicitly; the standalone binary's flag
  default is `weftplane-system`, matching Core's `CORE_FLEET_NAMESPACE`
  default and the umbrella `-n weftplane-system` install. For umbrella or
  split-namespace installs outside `weftplane-system`, set Core's
  `core.config.fleetNamespace` (`CORE_FLEET_NAMESPACE`) and Fleet's watch
  namespace consistently — in the umbrella, `fleet.fleetNamespace` (empty
  follows the umbrella release namespace, so a `weftplane-system` umbrella
  install keeps the default). The chart's Role and RoleBinding always live in
  the Fleet release namespace: when `fleetNamespace` is overridden, ensure the
  Fleet watch namespace is covered by RBAC.
- RBAC — the namespaced Role grants `get, list, watch, patch` on
  `agentfleets` (the `patch` verb is used only for the key-scoped JSON merge
  patch that mirrors the source release's `weftplane.io/workspace` UUID marker
  onto AgentFleet metadata, design-fleet §3.2 rule 6), `update, patch` on
  `agentfleets/status`, events, leases, and the pinned state ConfigMap.
  Fleet is the sole writer of `AgentFleet.status` and holds no
  `agentreleases/status` grant: source `AgentRelease` status patching (the T2
  `Placed` condition) is **not implemented in v1.0.x** (deferred). A get-only
  read-only ClusterRole bound to the Fleet SA in the release namespace grants
  `get` on `agentreleases` and render referents (`agentdefinitions`,
  `mcpartifacts`, `agentskills`, `agentprompts`) cluster-wide so AgentFleets
  can point at source releases in project namespaces (`wp-*`) via the
  untrusted `weftplane.io/release-namespace` annotation (DNS-1123 label,
  fail-closed; absent/empty = AgentFleet namespace). `secrets: none` in both
  roles. Because Kubernetes RBAC is resource-scoped, not field-scoped, the
  AgentFleet `patch` grant also permits other AgentFleet metadata/`spec`
  mutations if the Fleet SA is compromised (including `weftplane.io/workspace`,
  `weftplane.io/release-namespace`, or `releaseRef`); Core trusts
  `weftplane.io/workspace` as the sole ownership authority, so pin
  field/writer ownership with an admission policy if that residual is
  unacceptable (design-fleet §7.2, RF-7, RF-9).
- Source reship trigger — same-generation source refreshes rebuild the full
  placement source and per-cluster target values; reship is keyed on a
  deterministic source fingerprint (source namespace/name/digest/runtime/values
  plus the sanitized source CR set including referents), not the artifact
  digest alone. Unchanged source does not reship (design-fleet §3.3).
- Deleting the state ConfigMap (`weftplane-fleet-state`) resets fleet
  state — registry rows are gone and clusters must be re-seeded via
  ClusterRegistry/Update (Fleet RBAC cannot recreate the object).
- `networkPolicy.*` — fail-closed default-deny: the CIDR list defaults to
  `[]` and the any-destination opt-in defaults to `false`, so the default
  render has **no** apiserver ipBlock egress rule (only Core 9443 and cluster
  DNS egress render). `networkPolicy.allowEgressCIDRs` (default `[]`) is the
  explicit list of destination CIDRs for kube-apiserver egress — TCP 443
  (pre-DNAT Service VIP) and any `networkPolicy.apiserverPodPorts` below.
  Each entry must be a strict IPv4/IPv6 `<ip>/<prefix>` CIDR string with no
  whitespace or zone: IPv4 is 4 decimal octets 0–255 with prefix 0–32; IPv6
  is 1–4 hex-digit groups with at most one `::` (fewer than 8 groups with
  `::`, exactly 8 without) and prefix 0–128. Malformed entries fail the
  render; valid entries are deduplicated. A prefix length of 0 (any
  `<addr>/0`, not just `0.0.0.0/0`/`::/0`) is catch-all and is refused
  unless `networkPolicy.allowAnyEgress=true` (the error names
  `fleet.networkPolicy.allowAnyEgress` in the umbrella). `networkPolicy.allowAnyEgress`
  (default `false`, must be a boolean — a string `"true"` fails the render)
  opts into rendering `0.0.0.0/0` as the destination and accepting catch-all
  entries (development only; pin `allowEgressCIDRs` in production). An
  empty/false pair renders no rule; with destinations configured, one
  ipBlock rule per CIDR carries TCP 443 plus each `apiserverPodPorts` entry.
  `networkPolicy.apiserverPodPorts` (default `[]`, integer ports 1..65535,
  render-time validated) allows TCP egress to the apiserver **pod** port for
  post-DNAT CNIs such as Calico/Canal where the Service IP DNATs to node
  port 6443 — rules render only when ports **and** at least one destination
  (`allowEgressCIDRs` non-empty or `allowAnyEgress=true`) are present; pin
  `allowEgressCIDRs` to the node/pod destination IPs, not just the Service
  VIP. Core 9443 and DNS egress are unchanged and always pinned.
  `networkPolicy.enabled` must also be a real boolean (a string, null, or
  other non-boolean value fails the render). Setting
  `networkPolicy.enabled=false` (for clusters with an external default-deny
  policy) omits the NetworkPolicy and skips CIDR/opt-in validation.
- `image.digest` — optional `sha256:<64 lowercase hex>` image pin. When set
  the container renders `<image.repository>@<digest>` (tag ignored and the
  pod runs the digest); malformed values fail the render. Empty (default)
  keeps the existing `<repository>:<tag>` behavior (tag default `v1.0.6`).
