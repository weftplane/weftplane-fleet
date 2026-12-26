# weftplane-fleet — Changelog

Multi-cluster fleet control: AgentFleet placement, wave rollouts, and the
weft agent.

## v1.0.4 (2026-12-27)

- Agent: hub-CIDR auto-detection now recognizes Core pods under the
  umbrella alias label (`app.kubernetes.io/name: core`) in addition to the
  standalone `weftplane-core` label. Explicit CIDR precedence and the
  remote-hub fallback are unchanged.
- Fleet chart: new `networkPolicy.apiserverPodPorts` (default `[6443]`)
  adds egress to `0.0.0.0/0` TCP on each listed port so post-DNAT CNIs
  (Calico/Canal) permit the apiserver pod port after kube-proxy DNATs the
  Service IP to a node address. Existing port 443 and Core 9443 egress is
  unchanged; set the list empty (`[]`) to omit 6443.
- Both charts bumped to `1.0.4` (`appVersion` `1.0.4`).

Install: `helm pull oci://ghcr.io/weftplane/weftplane-fleet --version
1.0.4` (image tag `v1.0.4`). The agent installs from its own chart:
`helm pull oci://ghcr.io/weftplane/weftplane-agent --version 1.0.4`
(image tag `v1.0.4`).

## v1.0.3 (2026-12-11)

Agent chart zero-manual install: `cluster.name` is template-required;
`hub.namespace` defaults to `weftplane-system` and an empty `hub.endpoint`
defaults to `weftplane-core.<hub.namespace>.svc:9443`. `networkPolicy.autoDetect`
derives missing apiserver CIDRs, hub CIDRs and the default StorageClass via
Helm `lookup`, failing the render with a checklist when neither explicit
values nor a live cluster are available. Adds conditional
`networkPolicy.apiserverPort` (443 for explicit CIDRs, 6443 for
auto-derived), `hub.ca.secretRef`, `rolebindingNamespaces`
merge/auto-detection, and `NOTES.txt`.

## v1.0.2 (2026-12-07)

Synced `charts/fleet/crds/agents.weftplane.io_agentfleets.yaml` with the
canonical operator chart copy so the two files are byte-identical (updates
a comment; `helm.sh/resource-policy: keep` was already present).

## v1.0.1 (2026-12-05)

Re-cut from the consolidated post-GA main; republishes the fleet and
agent images and charts from current source.

- The agent chart pre-creates its RoleBindings with chart-derived names
  and skips the second same-named binding that would collide over an
  immutable roleRef (apply-time SSA rejection).
- The agent deployment sets `fsGroup: 65532` so the kubelet-created
  credentials volume is group-writable for the nonroot agent user.

Install: `helm pull oci://ghcr.io/weftplane/weftplane-fleet --version
1.0.1` (image tag `v1.0.1`). The agent installs from its own chart:
`helm pull oci://ghcr.io/weftplane/weftplane-agent --version 1.0.1`
(image tag `v1.0.1`).

## v1.0.0 (2026-11-27)

## Added

- AgentFleet CRD types (hand-written, structured client) and a
  placement engine whose clusterSelector accepts full label selectors.
- Wave rollout controller: staged wave loop with abort support, capped
  per-cluster shipped history, and regression-only aborts; per-CR
  conditions relayed in StatusReport (ruling C).
- weft agent control-stream client: chunked desired-state accumulation,
  issued-credential persistence with atomic cert writes, cert-expiry
  heartbeat, and per-dial pinned-CA fallback.
- Fleet signature support: ships signed with sigstore bundle v0.3
  `signature_ref`, verified pre-apply fail-closed.
- Non-derivable state persisted in a ConfigMap, validated at boot.
- Native TLS on the internal API with chart env passthrough; sa/core
  caller pinned in-process.
- Charts: fleet (state ConfigMap, fsGroup for 0400 signer-secret
  mounts, scale-1 durability posture) and agent (PVC-backed credential
  volume, configurable apiserver egress port for post-DNAT CNIs).

## Fixed

- Abort is honored when the run is created fresh or canceled
  pre-first-ship; no ack is sent for a canceled apply.
- Applied state is mirrored after every resolved frame; recv goroutines
  are generation-bound and mirror-read violations are fixed.
- Event generateName is bounded for DNS-limit fleet names; events.k8s.io
  creates carry generateName identity.
- Malformed status relays are rejected instead of silently 200'd.
- Server-owned volatile fields are stripped from composed CR sets; the
  watch is exempt from the 30s client timeout.
- The agent refuses to boot TLS without a client CA, matching the chart
  default.
