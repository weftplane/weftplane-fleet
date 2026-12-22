# weftplane-fleet

Multi-cluster placement and rollout for [Weftplane](https://github.com/weftplane/weftplane).
Fleet owns the `AgentFleet` controller (placement, rollout waves, abort,
per-cluster status aggregation), the **Weft Agent** (the egress-only connector
deployed in each workload cluster), and contract **C7**: the Weft Agent
registration + control-stream protocol.

## Layout

| Path | Contents |
|---|---|
| `api/proto/controlstream/v1/` | Contract C7 — control-stream protobuf (single source) |
| `api/proto/fleetinternal/v1/` | Fleet internal API protobuf (ClusterRegistry, DesiredState, StatusIngest) |
| `internal/agentfleet/` | Hand-written AgentFleet API types and typed watch/client (CRD vendored in `charts/fleet/crds`) |
| `internal/placement/` | Placement engine: selector + overrides against the cluster-registry projection |
| `internal/render/` | Deterministic per-cluster CR set + canonical digest-set |
| `internal/rollout/` | Rollout waves, gating, auto/manual abort, per-cluster revision assignment |
| `internal/fleetctl/` | Rollout controller: AgentFleet wave loop, state ConfigMap persistence, events, preflight/signing seams |
| `internal/server/` | Fleet internal API (ConnectRPC on 9443) |
| `internal/envelope/` | Contract C7 CloudEvents envelope builder/checker |
| `internal/verify/` | Vendored cosign/DSSE verification primitives used by the agent trust root |
| `agent/` | Weft Agent: bootstrap, control-stream client, verify → apply → ack |
| `charts/fleet/` | Management-cluster chart (controller) |
| `charts/agent/` | Workload-cluster chart (agent; zero-inbound) |
| `tests/c7/` | C7 conformance fixtures |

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
