# weftplane-fleet — Changelog

Multi-cluster fleet control: AgentFleet placement, wave rollouts, and the
weft agent.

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
