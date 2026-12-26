# weftplane-fleet chart

Helm chart for Weftplane Fleet: the multi-cluster placement and rollout
control plane (see
[docs/design-fleet.md](https://github.com/weftplane/weftplane-fleet/blob/main/docs/design-fleet.md)).
Installed alongside Core: Core's hub pulls desired state from Fleet's
internal API on `:9443` and relays agent status back to it; the in-process
caller pin accepts only `sa/core`.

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
  deliberately live elsewhere and RBAC is provisioned to match.
- Deleting the state ConfigMap (`weftplane-fleet-state`) resets fleet
  state — registry rows are gone and clusters must be re-seeded via
  ClusterRegistry/Update (Fleet RBAC cannot recreate the object).
- `networkPolicy.apiserverPodPorts` — default `[6443]`. Fleet allows egress
  to `0.0.0.0/0` TCP on port 443 (apiserver Service) plus each listed port
  (apiserver pod port; post-DNAT CNIs such as Calico/Canal enforce after
  kube-proxy DNATs the Service IP to node address port 6443). Set `[]` to omit
  the extra port rule; Core 9443 and DNS egress are unchanged.
