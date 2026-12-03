# Security Policy

## Reporting a vulnerability

Do **not** open a public issue for security vulnerabilities. Use GitHub
private vulnerability reporting on this repository, or contact the
maintainers listed in [MAINTAINERS.md](MAINTAINERS.md) directly.

Weftplane is an enterprise AI-agent management platform; reports are triaged
against the platform threat model and the
Fleet threat model (`docs/design-fleet.md` §7.1).

## Hard invariants (do not weaken in a PR)

- The Weft Agent is **egress-only**: zero containerPorts, no Service, exec
  probes only, NetworkPolicy with `ingress: []` and destination-pinned
  egress (`allowAnyEgress` exists only for exotic networking).
- Per-cluster authz: an agent authenticated as cluster X may receive
  desired state only for X and publish status only for X — enforced on both
  hub and agent, denied + audited on mismatch.
- Nothing is applied without signature verification over the exact
  digest-set, and nothing ships without the Gate pre-flight
  (fail closed on unavailability).
- The agent never reads Secrets via the API and has no cluster-scoped
  writes; the chart pre-creates RoleBindings — the agent never writes them.
- Rollback/abort ship **new revisions**, never mutate applied state in
  place.
