# weftplane-fleet — Changelog

Multi-cluster fleet control: AgentFleet placement, wave rollouts, and the
weft agent.

## v1.0.6 (2026-12-31)

Release train: fail-closed NetworkPolicy egress defaults in both charts (allowEgressCIDRs/allowAnyEgress, apiserverPodPorts default [], strict CIDR validation, boolean type-checks), optional image.digest in both charts, docs and chart-test updates, and migration to the shared component-release.yml workflow that guards both charts.

Fail-closed NetworkPolicy egress defaults (design-fleet §7.6/§9.1): the fleet
chart no longer renders `0.0.0.0/0` apiserver egress by default. New values
`networkPolicy.allowEgressCIDRs: []` (explicit IPv4/IPv6 destination CIDRs) and
`networkPolicy.allowAnyEgress: false` (development-only `0.0.0.0/0` opt-in);
`networkPolicy.apiserverPodPorts` now defaults to `[]` (was `[6443]`). The
apiserver egress rules render only when at least one destination exists
(`allowEgressCIDRs` non-empty or `allowAnyEgress: true`): one ipBlock rule per
CIDR carrying TCP 443 plus each `apiserverPodPorts` entry. Empty/false renders
no apiserver rule (valid fail-closed render; Core 9443 and cluster DNS 53 egress
still render). CIDR entries in both charts are strictly validated as
`<ip>/<prefix>` with no whitespace or zone (IPv4: 4 decimal octets 0-255,
prefix 0-32; IPv6: 1-4 hex-digit groups, at most one `::`, fewer than 8 groups
with `::` / exactly 8 without, prefix 0-128), and malformed CIDRs or ports
fail the render. A prefix length of 0 (any `<addr>/0`, not only
`0.0.0.0/0`/`::/0`) is catch-all and is refused unless `allowAnyEgress` is the
boolean `true` (the fleet error names the umbrella path
`fleet.networkPolicy.allowAnyEgress`); when opted in, catch-all entries are
accepted and format validation still applies. The boolean `networkPolicy` flags
(`allowAnyEgress` in both charts; `autoDetect` in the agent chart; `enabled` in
the fleet chart) reject non-bool values such as the string `"true"`, and the
agent chart's `networkPolicy.apiserverCidrs`/`hubCidrs` must be lists and now
receive the same strict CIDR validation (previously only exact
`0.0.0.0/0`/`::/0` strings were checked). Installations that relied on
implicit apiserver egress must pin `allowEgressCIDRs` to the apiserver/node
destination CIDRs (and set `apiserverPodPorts: [6443]` on post-DNAT CNIs such
as Calico/Canal), or opt into `allowAnyEgress: true` in development. The agent
chart remains fail-closed by default (`networkPolicy.apiserverCidrs`/`hubCidrs`
default `[]`, `allowAnyEgress: false`); its docs/README state the contract.

Chart image digest support (`charts/fleet`, `charts/agent`): new optional
`image.digest` (`sha256:<64 lowercase hex>`). When set, the container image
renders as `repository@digest` (tag ignored); in the agent chart it applies to
both the agent and the opt-in rbac-sync companion. Empty keeps the existing
`repository:tag` form (tag defaults to `v<appVersion>`). A malformed digest
fails the render.

Docs and tests: design-fleet OQ4 now records fleet status/abort as shipped
(Core v1.0.10 `GET /v1/workspaces/{workspace}/fleets[/{name}]` and
`POST .../fleets/{name}:abort`; CLI v1.0.8 `fleet status` / `fleet abort`),
and §7.6/§9.1/READMEs document the fail-closed keys and image digest. Chart
render tests cover the new defaults, strict CIDR/catch-all/port validation, non-bool flag rejection, and digest pinning.

Release workflow: `.github/workflows/release.yml` is now a thin caller of the
shared `component-release.yml` reusable workflow in `weftplane/weftplane`
(pinned to `release-actions-v1`). Each release first waits for a successful
`ci.yml` push run on `main` for the tagged commit, then guards the tag
against both chart versions (`charts/fleet`, `charts/agent`), keyless
cosign-sign the `weftplane-fleet` and `weftplane-agent` images with SPDX JSON
SBOM and SLSA-lite provenance attestations (verified in-workflow), keyless
cosign-sign both OCI charts, and create a GitHub release with both chart packages
attached (the previous workflow comment described signing as deliberately
absent). Previously
published artifacts are not retroactively signed.

## v1.0.5 (2026-12-30)

Fleet namespace default alignment (standalone vs chart): the standalone
`weftplane-fleet` binary's `-fleet-namespace` default changed from `ai-agents`
to `weftplane-system`, matching Core's `CORE_FLEET_NAMESPACE`/`config.fleetNamespace`
default and the umbrella `-n weftplane-system` install. The fleet chart
continues to pass `-fleet-namespace` explicitly as
`.Values.fleetNamespace | default .Release.Namespace`, so chart installs stay
release-namespace scoped unless `fleetNamespace` overrides it. Chart docs and a
render assertion pin the chart/binary split. Umbrella or split-namespace
installs outside `weftplane-system` must set Core's `core.config.fleetNamespace`
and Fleet's watch namespace (`fleet.fleetNamespace`, or the umbrella release
namespace when empty) consistently.

Fleet metrics surface (design-fleet §9.3): the fleet controller's ops listener
`:8081` now serves a Prometheus text-format `/metrics` endpoint (GET/HEAD;
hand-rolled exposition, no new dependency) alongside `/healthz` and `/readyz`.
It emits `fleet_rollout_wave_progress{fleet,wave,state}` (gauge: ready vs
targeted clusters in the current wave), `fleet_revision_lag{fleet,cluster}`,
`fleet_policy_enforced{fleet,cluster}` (defense-probe result; absent when the
probe is not enabled), `fleet_preflight_denied_total` (one count per distinct
cluster+reason block), `fleet_aborts_total{cause="manual"|"regression"}`, and
`fleet_placement_failed_total{reason="RenderBudgetExceeded"|"ComposeFailed"}`
(a placement failure also emits Event `PlacementFailed`). Agent-side
`core_agent_*` counters remain unimplemented: they need an additive C7
heartbeat field coordinated with Core (documented in §9.3).

Agent capabilities and defense probe (design-fleet §5.8): new flags
`-capabilities` (comma-separated; `log-proxy`, `defense-probe`,
`policy-snapshot`) and `-defense-probe` (chart `defenseProbe.enabled`), fed
from chart values `capabilities` and `defenseProbe.enabled`. The read-only
probe reads `ValidatingWebhookConfiguration` `weftplane-gate-policy.weftplane.io`
and checks `weftplane.io/webhook-owner: gate`, reporting a set-level
`PolicyEnforced` status condition (`True` present / `False` absent or wrong
owner / `Unknown` read error) and gating `capabilities_healthy` for
`defense-probe`; the chart-gated ClusterRole grant is `get` on
`validatingwebhookconfigurations` only.

Namespace-creation hook (design-fleet §7.3): the agent chart gains
`rbacSync.enabled` as an **opt-in** flag (**default `false`**, `interval:
30s`). The default install path pre-creates RoleBindings from static
`rolebindingNamespaces` and holds no RoleBinding writer. Setting
`rbacSync.enabled=true` explicitly acknowledges the residual and renders a
companion Deployment, ServiceAccount, ClusterRole and ClusterRoleBinding
`<agent name>-rbac-sync` that run the agent image's new `rbac-sync` subcommand
and reconcile the fixed agent RoleBinding into `wp-*` namespaces created after
install (release namespace skipped; mismatched existing bindings are reported,
not overwritten). The agent ServiceAccount itself never writes RoleBindings
(S-fleet-2.2); because RBAC cannot constrain `create` by resourceName or
`roleRef`, the enabled companion SA holds cluster-wide `rolebindings` `create`
(so it can create arbitrary RoleBindings — a privilege-escalation residual if
compromised) with `get` pinned to the binding name; it also holds `namespaces`
`list` only. The agent ClusterRole drops its unused cluster-scoped `namespaces`
rule (the companion holds `namespaces` `list`). Chart render tests assert the
default render omits all rbac-sync resources and render the opt-in companion
only with `--set rbacSync.enabled=true`.

Signature verification strict-always values flip (signature-ref-contract §6):
new agent flag `-strict-signatures` and chart value `signerKeys.strict`
(default `false`). When true and no trust root is pinned, every delivery is
refused (`rejected:signature`) instead of observed; pinned agents always
enforce.

AgentFleet workspace ownership marker: Fleet now mirrors the Core-owned
`weftplane.io/workspace` annotation (canonical lowercase workspace UUID) from
the source `AgentRelease` onto the `AgentFleet` on reconcile using a key-scoped
JSON merge patch (`types.MergePatchType`), preserving Core-owned
`agents.weftplane.io/fleet-abort` and all other metadata. Matching markers are
a no-op (no reconcile loop); a missing or invalid source marker, an empty
`spec.releaseRef.name`, or a source-release NotFound removes only the mirrored
annotation key when present (fail closed — deleted/revoked releases cannot
retain ownership), while genuinely non-NotFound source-release read errors
(e.g. 5xx, 403, timeout) log and leave the existing marker untouched
(documented revocation-lag residual until a later read succeeds). Fleet's chart
Role gains `patch` on `agentfleets` for this marker sync; Kubernetes RBAC is
resource-scoped, not field-scoped, so the grant can mutate other AgentFleet
metadata/`spec` if the Fleet SA is compromised — Core enforces AgentFleet
ownership from the annotation alone, with no release-name or namespace
inference, and an admission policy can pin field/writer ownership. Design-doc
ownership contract, RBAC residual and risk rows updated (§3.2 rule 6, §7.2,
§10).

Cross-namespace AgentRelease resolution: AgentFleets can now point at a source
release in another namespace through the optional AgentFleet annotation
`weftplane.io/release-namespace` (untrusted pointer, must be a valid DNS-1123
label; absent or empty defaults to the AgentFleet namespace). Fleet resolves
both the workspace marker and source/referent reads in that namespace, keeps
placement `Source.Namespace` as the resolved source namespace, and keeps fleet
status, events, persistence, keys, and finalizers in the AgentFleet namespace;
composed/rendered CRs retain their source `metadata.namespace` (`wp-*`). An
invalid annotation fails closed: Fleet logs a warning, treats the workspace
marker as absent (removing only the mirrored `weftplane.io/workspace` key when
present), never patches the pointer annotation, and fails reconcile with a
clear error before any fallback lookup in the AgentFleet namespace. Fleet chart
RBAC is split accordingly: the namespaced Role keeps AgentFleet
`get/list/watch/patch`, AgentFleet status writes, events, leases, and the
pinned state ConfigMap (the unused `agentreleases/status` rule was removed;
Fleet is the sole writer of `AgentFleet.status`, reads source AgentReleases and
referents read-only, and source AgentRelease status patching / the T2 `Placed`
condition is not implemented in v1.0.x); a new get-only ClusterRole +
ClusterRoleBinding for the Fleet SA in the release namespace grants `get` on
`agentreleases`, `agentdefinitions`, `mcpartifacts`, `agentskills`, and
`agentprompts` cluster-wide (no writes, no secrets). Fixed the `mpcartifacts`
typo to `mcpartifacts` across the Fleet and agent charts and design tables; the
Fleet RBAC render test now rejects wildcard `*` grants and asserts the exact
Role/ClusterRole rule sets. Tests cover cross-namespace reconcile with a
same-named decoy release in the Fleet namespace, absent/empty annotation
defaults, invalid-label fail-closed cases, and Role/ClusterRole/Binding render
assertions (§3.1, §3.2 rule 6, §7.2, RF-7/8/9).

Same-generation source refresh and fingerprint reship trigger (design-fleet
§3.3): same-generation refresh now rebuilds the complete placement `Source`
(generation, namespace, name, digest, runtime, values) and recomputes
per-cluster target values from the refreshed source plus AgentFleet overrides
while preserving target/wave membership. Reship is triggered by a deterministic
SHA-256 source fingerprint over source namespace/name/digest/runtime/values and
the sanitized source CR set including referents (server-populated fields
stripped), replacing the digest-only trigger; the last shipped fingerprint is
recorded only after `shipWave0` completes. Any fingerprint change re-enters
`shipWave0` with fresh-rollout/abort semantics, while unchanged source does not
reship. Tests cover same-digest source value changes, a same-digest
`weftplane.io/release-namespace` retarget with different values/referents, and
the existing unchanged-source no-reship assertion.

Docs/README: corrected design-fleet §7.6 NetworkPolicy drift (auto-detected
apiserver node CIDRs `/32`, conditional `apiserverPort` 443/6443, hub podCIDR
auto-detection, the single `0.0.0.0/0` rule collapse under
`allowAnyEgress`), §9.1 chart values (`hub.namespace`/`hub.endpoint`/
`hub.ca.configMapRef|secretRef`, template-required `cluster.name`,
`weftplane-bootstrap` Secret, signer keys from a `0400` Secret not a
ConfigMap, no CRD schemas in the agent chart, credentials PVC, `rbacSync`),
§9.3 emitted metrics, §9.4 air-gap wording, §5.8/§11 deferral status,
§12 StatusIngest trust boundary and new decision rows; agent/fleet chart
READMEs now cover install/version, `capabilities`, `defenseProbe.enabled`,
opt-in `rbacSync` (default `false`), `signerKeys.strict`, and `/metrics`; root
README gains badges, install commands, opt-in `rbacSync` guidance, and
corrected `tests/c7` wording. Chart versions are bumped to `1.0.5` for this
release.

Install: `helm pull oci://ghcr.io/weftplane/weftplane-fleet --version
1.0.5` (image tag `v1.0.5`). The agent installs from its own chart:
`helm pull oci://ghcr.io/weftplane/weftplane-agent --version 1.0.5`
(image tag `v1.0.5`).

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
