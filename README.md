# weftplane-fleet

[![CI](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml/badge.svg)](https://github.com/weftplane/weftplane-fleet/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/weftplane/weftplane-fleet)](https://github.com/weftplane/weftplane-fleet/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Fleet chart](https://img.shields.io/badge/chart-ghcr.io%2Fweftplane%2Fweftplane--fleet-blue)](https://github.com/weftplane/weftplane-fleet/pkgs/container/weftplane-fleet)
[![Agent chart](https://img.shields.io/badge/chart-ghcr.io%2Fweftplane%2Fweftplane--agent-blue)](https://github.com/weftplane/weftplane-fleet/pkgs/container/weftplane-agent)

Multi-cluster placement and rollout for [Weftplane](https://github.com/weftplane/weftplane).
Fleet owns the `AgentFleet` controller (placement, rollout waves, abort,
per-cluster status aggregation), the **Weft Agent** (the egress-only connector
deployed in each workload cluster), and contract **C7**: the Weft Agent
registration + control-stream protocol.

- **Placement:** label selectors + per-cluster overrides resolved against the
  Core-fed cluster registry.
- **Ownership marker:** Fleet mirrors the Core-stamped `weftplane.io/workspace`
  UUID annotation from the source `AgentRelease` onto the `AgentFleet` on
  reconcile via a key-scoped JSON merge patch; Core enforces AgentFleet
  ownership from that marker (no release-name or namespace inference). Source
  releases may live in project namespaces (`wp-*`) via the optional
  `weftplane.io/release-namespace` annotation (DNS-1123 label, resolved
  fail-closed; absent/empty = AgentFleet namespace); Fleet reads source CRs
  cross-namespace with a get-only read-only ClusterRole and rendered CRs keep
  their source `metadata.namespace`. Fleet is the sole writer of
  `AgentFleet.status`; source `AgentRelease` status patching (`Placed`) is not
  implemented in v1.0.x.
- **Staged rollout:** all-at-once / rolling / canary waves gated on sustained
  per-cluster `Ready`; manual (`fleet-abort` annotation) and automatic
  regression aborts ship **new** revisions, never in-place edits.
- **Signed delivery:** Fleet cosign-signs each per-cluster digest-set; the
  agent verifies it before server-side apply.
- **Zero-inbound agent:** one outbound control stream to Core, no Service, no
  container ports, exec probes only; `fleet_*` metrics on Fleet's ops port.

## Install

Fleet (management cluster, alongside Core):

```sh
helm pull oci://ghcr.io/weftplane/weftplane-fleet --version 1.0.6
helm install weftplane-fleet oci://ghcr.io/weftplane/weftplane-fleet --version 1.0.6 \
  -n weftplane-system \
  --set signingKey.secretName=<signing-key-secret> \
  --set apiTLS.existingSecret=<api-tls-secret>
```

Installing outside `weftplane-system` requires Core's
`core.config.fleetNamespace` (`CORE_FLEET_NAMESPACE`) and Fleet's watch
namespace (`fleet.fleetNamespace`, or the umbrella release namespace when
empty) to agree.

The Fleet chart's NetworkPolicy is **fail-closed by default**: no apiserver
egress rule renders until `networkPolicy.allowEgressCIDRs` pins the
control-plane/Service CIDR(s) (`--set 'networkPolicy.allowEgressCIDRs={<cidr>}'`)
or `networkPolicy.allowAnyEgress=true` opts into `0.0.0.0/0` (development
only); on post-DNAT CNIs such as Calico/Canal also set
`networkPolicy.apiserverPodPorts={6443}`. Both charts validate every
explicit CIDR strictly as an IPv4/IPv6 `<ip>/<prefix>` string (no whitespace
or zone; IPv4 octets 0–255 with prefix 0–32; IPv6 hex groups with at most
one `::` and prefix 0–128); malformed entries fail the render. A catch-all
`/0` entry (any `<addr>/0`) is refused unless `networkPolicy.allowAnyEgress`
is the boolean `true` (a string `"true"` fails; the fleet chart names the
umbrella path `fleet.networkPolicy.allowAnyEgress`), and the networkPolicy
boolean flags must be booleans. Core 9443 and cluster DNS egress always
render. Both charts accept an optional `image.digest`
(`sha256:<64 lowercase hex>`): when set the image renders as
`<repository>@<digest>` (tag ignored) and a malformed digest fails the render.

The `weftplane-fleet` and `weftplane-agent` images and both OCI charts
(`weftplane-fleet`, `weftplane-agent`) are keyless cosign-signed. Images carry
SPDX JSON SBOM and SLSA-lite provenance attestations (verified in-workflow),
and each release creates a GitHub release with both chart packages attached;
all come from the shared `component-release.yml` workflow in
`weftplane/weftplane`, which requires a successful `ci.yml` push run on `main`
for the tagged commit before publishing.

Agent (each workload cluster; `cluster.name` is required and must equal the
name the bootstrap token was minted for):

```sh
helm pull oci://ghcr.io/weftplane/weftplane-agent --version 1.0.6
helm install weftplane-agent oci://ghcr.io/weftplane/weftplane-agent --version 1.0.6 \
  -n weftplane-agent --create-namespace \
  --set cluster.name=<registered-cluster-name> \
  --set hub.endpoint=<hub-host>:9443   # omit only for same-cluster (defaults to weftplane-core.<hub.namespace>.svc:9443)
```

The optional namespace-creation hook companion (`rbacSync`) is **opt-in and
disabled by default** (`rbacSync.enabled=false`): the default agent install
pre-creates RoleBindings in `rolebindingNamespaces` and the agent ServiceAccount
holds no RoleBinding writer. Enabling `rbacSync.enabled=true` explicitly
acknowledges that the companion ServiceAccount gets cluster-wide `rolebindings`
`create` (a privilege-escalation residual; see `charts/agent/README.md`).

See [`charts/fleet/README.md`](charts/fleet/README.md) and
[`charts/agent/README.md`](charts/agent/README.md) for the value contracts and
footguns (signing key, API TLS, fail-closed network CIDR keys, `image.digest`,
credentials PVC, RBAC scope, opt-in `rbacSync` namespace-creation hook). Release notes:
[`CHANGELOG.md`](CHANGELOG.md).

## Layout

| Path | Contents |
|---|---|
| `api/proto/controlstream/v1/` | Contract C7 — control-stream protobuf (single source) |
| `api/proto/fleetinternal/v1/` | Fleet internal API protobuf (ClusterRegistry, DesiredState, StatusIngest) |
| `internal/agentfleet/` | Hand-written AgentFleet API types and typed watch/client (CRD vendored in `charts/fleet/crds`) |
| `internal/placement/` | Placement engine: selector + overrides against the cluster-registry projection |
| `internal/render/` | Deterministic per-cluster CR set + canonical digest-set |
| `internal/rollout/` | Rollout waves, gating, auto/manual abort, per-cluster revision assignment |
| `internal/fleetctl/` | Rollout controller: AgentFleet wave loop, state ConfigMap persistence, events, preflight/signing seams, `fleet_*` metrics |
| `internal/server/` | Fleet internal API (ConnectRPC on 9443, sa/core caller pin) |
| `internal/envelope/` | Contract C7 CloudEvents envelope builder/checker |
| `internal/verify/` | Vendored cosign/DSSE verification primitives used by the agent trust root |
| `agent/` | Weft Agent: bootstrap, control-stream client, verify → apply → ack, defense probe, `rbac-sync` hook |
| `charts/fleet/` | Management-cluster chart (controller; `:8081` ops + metrics) |
| `charts/agent/` | Workload-cluster chart (agent + opt-in `rbac-sync` companion; zero-inbound) |
| `tests/c7/` | C7 conformance tests (`c7_test.go`) |
| `tests/chart/` | Chart render tests (Fleet NetworkPolicy, namespace and RBAC + agent RBAC/rbac-sync assertions) |

## Development

```sh
make test       # go vet + go test ./...
make proto      # regenerate protobuf types (requires protoc + protoc-gen-go + protoc-gen-connect-go)
make build      # build both binaries
```

Commits are DCO-signed (`git commit -s`) and follow Conventional Commits;
CI enforces both. See [CONTRIBUTING.md](CONTRIBUTING.md).

## Documentation

Component documentation lives in [`docs/`](docs/) — start with
[docs/design-fleet.md](docs/design-fleet.md) for the architecture and
security model, plus the contract documents:
[docs/signature-ref-contract.md](docs/signature-ref-contract.md) and
[docs/attribution-contract.md](docs/attribution-contract.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
