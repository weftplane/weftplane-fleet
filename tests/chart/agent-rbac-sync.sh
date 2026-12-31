#!/usr/bin/env bash
# Agent chart render assertions: namespace-creation hook (rbac-sync),
# capabilities/defenseProbe/strict-signatures flags, and the S-fleet-2.2
# RBAC assertion that the agent ServiceAccount never writes RoleBindings.
set -euo pipefail

chart="charts/agent"
app_version="$(helm show chart "$chart" | awk '/^appVersion:/ { gsub(/"/, "", $2); print $2 }')"
base=(
  --set cluster.name=ci-conformance
  --set credentials.storageClass=standard
  --set hub.endpoint=hub.example:9443
  --set networkPolicy.hubCidr=10.0.0.0/8
  --set networkPolicy.apiserverCidr=10.96.0.0/12
)

render() {
  helm template agent "$chart" "${base[@]}" "$@"
}

fail() {
  echo "::error title=agent-rbac-sync::$1" >&2
  exit 1
}

assert_contains() {
  local out="$1" needle="$2" label="$3"
  grep -Fq -- "$needle" <<<"$out" || fail "$label: expected '$needle'"
}

assert_absent() {
  local out="$1" needle="$2" label="$3"
  if grep -Fq -- "$needle" <<<"$out"; then
    fail "$label: unexpected '$needle'"
  fi
}

assert_render_fails() {
  local label="$1" needle="$2"; shift 2
  local out
  if out="$(render "$@" 2>&1)"; then
    fail "$label: render unexpectedly succeeded"
  fi
  if ! grep -Fq -- "$needle" <<<"$out"; then
    echo "--- output ---" >&2
    printf '%s\n' "$out" >&2
    fail "$label: failure did not mention '$needle'"
  fi
}

# Select one rendered RBAC document by kind.
doc_for_kind() {
  local want="$1"
  awk -v want="$want" '
    BEGIN { pat = "(^|\n)kind:[[:space:]]*" want "([[:space:]]*$|\n)" }
    function check() {
      if (!found && buf ~ pat) { printf "%s", buf; found = 1; buf = "" }
    }
    /^---$/ { check(); if (found) exit; buf = ""; next }
    { buf = buf $0 "\n" }
    END { check(); if (!found) exit 1 }
  '
}

# Print one normalized rule per line: apiGroups|resources|verbs|resourceNames.
# Bracketed lists are whitespace-stripped so exact-set comparisons are stable.
doc_rules() {
  awk '
    function field(block, key,   re, s) {
      re = key ":[[:space:]]*(\\[[^]]*\\])"
      if (!match(block, re)) return ""
      s = substr(block, RSTART, RLENGTH)
      sub("^[^:]*:[[:space:]]*", "", s)
      gsub(/[[:space:]]/, "", s)
      return s
    }
    function emit(block,   g, r, v, rn) {
      if (block == "") return
      g = field(block, "apiGroups")
      r = field(block, "resources")
      v = field(block, "verbs")
      rn = field(block, "resourceNames")
      print g "|" r "|" v "|" rn
      block = ""
    }
    /^rules:[[:space:]]*$/ { in_rules = 1; next }
    in_rules && /^[^[:space:]]/ { emit(block); in_rules = 0; next }
    in_rules && /^[[:space:]]*#/ { next }
    in_rules && /^[[:space:]]*-[[:space:]]/ { emit(block); block = $0; next }
    in_rules && /^[[:space:]]+[^[:space:]]/ { block = block " " $0; next }
    END { emit(block) }
  ' <<<"$1"
}

assert_exact_rules() {
  local doc="$1" label="$2" expected="$3" actual
  actual="$(doc_rules "$doc" | LC_ALL=C sort)"
  [ -n "$actual" ] || fail "$label: no rules parsed"
  expected="$(printf '%s\n' "$expected" | LC_ALL=C sort)"
  if [ "$actual" != "$expected" ]; then
    fail "$label rules mismatch"$'\n'"got:"$'\n'"$actual"$'\n'"want:"$'\n'"$expected"
  fi
}

wildcard_granted() {
  grep -q '\*' <<<"$1"
}

secrets_resource_granted() {
  grep -Eq '(^|[^A-Za-z0-9_-])secrets([^A-Za-z0-9_-]|$)' <<<"$1"
}

role_ref_field() {
  local doc="$1" field="$2"
  awk -v field="$field" '
    /^roleRef:/ { inref = 1; next }
    inref && /^[^[:space:]]/ { inref = 0 }
    inref && $1 == field ":" { print $2; exit }
  ' <<<"$doc"
}

assert_role_ref() {
  local doc="$1" label="$2" kind="$3" name="$4"
  [ "$(role_ref_field "$doc" kind)" = "$kind" ] \
    || fail "$label roleRef kind = '$(role_ref_field "$doc" kind)', want $kind"
  [ "$(role_ref_field "$doc" name)" = "$name" ] \
    || fail "$label roleRef name = '$(role_ref_field "$doc" name)', want $name"
}

subjects_block() {
  awk '
    /^subjects:[[:space:]]*$/ { insub = 1; next }
    insub && /^[^[:space:]]/ { insub = 0 }
    insub { print }
  ' <<<"$1"
}

assert_binding_subject() {
  local doc="$1" label="$2" kind="$3" name="$4" namespace="$5" subjects
  subjects="$(subjects_block "$doc")"
  [ -n "$subjects" ] || fail "$label: subjects missing"
  [ "$(grep -cE '^[[:space:]]*- kind:' <<<"$subjects")" = "1" ] \
    || fail "$label: expected exactly one subject"
  grep -Eq "^[[:space:]]*- kind: ${kind}$" <<<"$subjects" \
    || fail "$label: subject kind must be $kind"
  grep -Eq "^[[:space:]]+name: ${name}$" <<<"$subjects" \
    || fail "$label: subject name must be $name"
  grep -Eq "^[[:space:]]+namespace: ${namespace}$" <<<"$subjects" \
    || fail "$label: subject namespace must be $namespace"
}

assert_rules_clean() {
  local rules="$1" label="$2"
  if wildcard_granted "$rules"; then
    fail "$label: wildcard '*' in apiGroups/resources/verbs/resourceNames"
  fi
  if secrets_resource_granted "$rules"; then
    fail "$label: secrets resource granted"
  fi
}

# Default render: rbacSync is opt-in, so the companion SA/ClusterRole/CRB/
# Deployment are absent; only the agent's own resources render.
out="$(render)"
assert_absent "$out" 'weftplane-agent-rbac-sync' "default: no rbac-sync objects"
assert_absent "$out" 'component: rbac-sync' "default: no rbac-sync labels"
assert_absent "$out" '- -rbac-sync-' "default: no rbac-sync args"
[ "$(grep -c '^kind: Deployment$' <<<"$out")" = "1" ] \
  || fail "default: expected only the agent Deployment"
[ "$(grep -c '^kind: ServiceAccount$' <<<"$out")" = "1" ] \
  || fail "default: expected only the agent ServiceAccount"
[ "$(grep -c '^kind: ClusterRole$' <<<"$out")" = "1" ] \
  || fail "default: expected only the agent ClusterRole"
if grep -q '^kind: ClusterRoleBinding$' <<<"$out"; then
  fail "default: rbac-sync ClusterRoleBinding must be absent"
fi
assert_contains "$out" '- -capabilities=log-proxy' "default: capabilities"
assert_contains "$out" '- -defense-probe=false' "default: defense-probe off"
assert_contains "$out" '- -strict-signatures=false' "default: observe mode"
assert_contains "$out" 'args:' "render sanity"

# Explicitly disabling rbacSync also omits the companion.
out="$(render --set rbacSync.enabled=false)"
assert_absent "$out" 'weftplane-agent-rbac-sync' "disabled: no rbac-sync objects"

# Opt-in render: companion resources present; flags wired from values.
out="$(render --set rbacSync.enabled=true)"
assert_contains "$out" 'name: weftplane-agent-rbac-sync' "enabled: rbac-sync object"
assert_contains "$out" 'kind: Deployment' "enabled: rbac-sync Deployment"
assert_contains "$out" 'serviceAccountName: weftplane-agent-rbac-sync' "enabled: rbac-sync SA"
assert_contains "$out" 'kind: ClusterRoleBinding' "enabled: rbac-sync CRB"
assert_contains "$out" 'resourceNames: ["weftplane-agent"]' "enabled: get pinned to binding name"
assert_contains "$out" '- -rbac-sync-agent-name=weftplane-agent' "enabled: rbac-sync args"
assert_contains "$out" '- -rbac-sync-interval=30s' "enabled: rbac-sync interval"

# Capabilities and defense probe values flow to flags and RBAC.
out="$(render --set 'capabilities={log-proxy,defense-probe}' --set defenseProbe.enabled=true)"
assert_contains "$out" '- -capabilities=log-proxy,defense-probe' "capabilities list"
assert_contains "$out" '- -defense-probe=true' "defense-probe flag"
probe_cr="$(doc_for_kind ClusterRole <<<"$out")" || fail "defense-probe: agent ClusterRole missing"
probe_role="$(doc_for_kind Role <<<"$out")" || fail "defense-probe: agent Role missing"
assert_exact_rules "$probe_cr" "defense-probe agent ClusterRole" '[admissionregistration.k8s.io]|[validatingwebhookconfigurations]|[get]|
[agents.weftplane.io]|[agentreleases,agentdefinitions,mcpartifacts,agentskills,agentprompts]|[get,list,watch,create,update,patch,delete]|
[rbac.authorization.k8s.io]|[rolebindings]|[get]|
[""]|[pods]|[get,list,watch]|
[""]|[pods/log]|[get]|'
assert_exact_rules "$probe_role" "defense-probe agent Role" '[""]|[configmaps]|[get,list,watch,create,update,patch]|
[coordination.k8s.io]|[leases]|[get,list,watch,create,update,patch]|'
probe_rules="$(doc_rules "$probe_cr")"$'\n'"$(doc_rules "$probe_role")"
assert_rules_clean "$probe_rules" "defense-probe RBAC"

# Default render omits the VWC rule (chart-gated).
out="$(render)"
assert_absent "$out" 'validatingwebhookconfigurations' "default: no VWC rule"

# strict-always flip and signer key Secret mount.
out="$(render --set signerKeys.strict=true --set signerKeys.secretName=weftplane-signer-pub)"
assert_contains "$out" '- -strict-signatures=true' "strict flip"
assert_contains "$out" 'secretName: weftplane-signer-pub' "signer Secret mount"
assert_contains "$out" 'defaultMode: 0400' "signer Secret 0400"

# Self-tests pin the wildcard and secrets checks.
wildcard_granted '[rbac.authorization.k8s.io]|[rolebindings]|[*]|' \
  || fail "wildcard self-test failed for verbs"
wildcard_granted '[rbac.authorization.k8s.io]|[*]|[get]|' \
  || fail "wildcard self-test failed for resources"
if wildcard_granted '[rbac.authorization.k8s.io]|[rolebindings]|[get]|'; then
  fail "wildcard self-test matched a literal legal rule"
fi
secrets_resource_granted 'resources: [configmaps, secrets]' \
  || fail "secrets resource check self-test failed on combined rule"
if secrets_resource_granted 'resources: [secrets-backup]'; then
  fail "secrets resource check self-test matched a non-secret resource"
fi

# S-fleet-2.2: the agent ClusterRole (templates/rbac.yaml) never grants
# RoleBinding writes — only get; the companion SA is the sole binding writer.
agent_rbac="$(helm template agent "$chart" "${base[@]}" --show-only templates/rbac.yaml)"
agent_cr="$(doc_for_kind ClusterRole <<<"$agent_rbac")" || fail "agent ClusterRole missing"
agent_role="$(doc_for_kind Role <<<"$agent_rbac")" || fail "agent Role missing"
agent_rb="$(doc_for_kind RoleBinding <<<"$agent_rbac")" || fail "agent RoleBinding missing"
assert_exact_rules "$agent_cr" "agent ClusterRole" '[agents.weftplane.io]|[agentreleases,agentdefinitions,mcpartifacts,agentskills,agentprompts]|[get,list,watch,create,update,patch,delete]|
[rbac.authorization.k8s.io]|[rolebindings]|[get]|
[""]|[pods]|[get,list,watch]|
[""]|[pods/log]|[get]|'
assert_exact_rules "$agent_role" "agent Role" '[""]|[configmaps]|[get,list,watch,create,update,patch]|
[coordination.k8s.io]|[leases]|[get,list,watch,create,update,patch]|'
agent_rules="$(doc_rules "$agent_cr")"$'\n'"$(doc_rules "$agent_role")"
assert_rules_clean "$agent_rules" "agent RBAC"
assert_contains "$agent_rbac" 'mcpartifacts' "agent CRD resource spelling"
assert_absent "$agent_rbac" 'mpcartifacts' "no mpcartifacts typo"
assert_absent "$agent_rbac" 'resources: [namespaces]' "agent SA holds no cluster-scoped namespaces rule"
assert_role_ref "$agent_rb" "agent RoleBinding" "Role" "weftplane-agent"
assert_binding_subject "$agent_rb" "agent RoleBinding" "ServiceAccount" "weftplane-agent" "default"

# The rbac-sync companion is the only RoleBinding writer; its RoleBinding create
# is cluster-wide (inherent residual), get is pinned, and namespaces is list-only.
sync_rbac="$(helm template agent "$chart" "${base[@]}" --set rbacSync.enabled=true --show-only templates/rbac-sync-rbac.yaml)"
sync_cr="$(doc_for_kind ClusterRole <<<"$sync_rbac")" || fail "rbac-sync ClusterRole missing"
sync_crb="$(doc_for_kind ClusterRoleBinding <<<"$sync_rbac")" || fail "rbac-sync ClusterRoleBinding missing"
assert_exact_rules "$sync_cr" "rbac-sync ClusterRole" '[""]|[namespaces]|[list]|
[rbac.authorization.k8s.io]|[rolebindings]|[create]|
[rbac.authorization.k8s.io]|[rolebindings]|[get]|["weftplane-agent"]'
assert_rules_clean "$(doc_rules "$sync_cr")" "rbac-sync RBAC"
assert_contains "$sync_rbac" 'resourceNames: ["weftplane-agent"]' "companion get pinned"
assert_role_ref "$sync_crb" "rbac-sync ClusterRoleBinding" "ClusterRole" "weftplane-agent-rbac-sync"
assert_binding_subject "$sync_crb" "rbac-sync ClusterRoleBinding" "ServiceAccount" "weftplane-agent-rbac-sync" "default"
if doc_for_kind Role <<<"$sync_rbac" >/dev/null 2>&1; then
  fail "rbac-sync companion must not render a namespaced Role"
fi
if doc_for_kind RoleBinding <<<"$sync_rbac" >/dev/null 2>&1; then
  fail "rbac-sync companion must not render a RoleBinding"
fi

# Fail-closed NetworkPolicy: no 0.0.0.0/0 / ::/0 by default; opt-in only.
out="$(render)"
assert_absent "$out" 'ipBlock: { cidr: 0.0.0.0/0 }' "netpol default: no 0.0.0.0/0"
assert_absent "$out" 'ipBlock: { cidr: ::/0 }' "netpol default: no ::/0"
assert_contains "$out" 'ipBlock: { cidr: 10.96.0.0/12 }' "netpol default: apiserver CIDR"
assert_contains "$out" 'ipBlock: { cidr: 10.0.0.0/8 }' "netpol default: hub CIDR"

out="$(render --set networkPolicy.allowAnyEgress=true)"
assert_contains "$out" 'ipBlock: { cidr: 0.0.0.0/0 }' "netpol allowAnyEgress: opt-in 0.0.0.0/0"

# Strict CIDR validation on explicit apiserver/hub values.
out="$(render --set 'networkPolicy.hubCidrs={fd00::/64}' --set 'networkPolicy.apiserverCidrs={2001:db8:1:2:3:4:5:6/64}')"
assert_contains "$out" 'ipBlock: { cidr: fd00::/64 }' "netpol list: compressed IPv6"
assert_contains "$out" 'ipBlock: { cidr: 2001:db8:1:2:3:4:5:6/64 }' "netpol list: 8-group IPv6"
assert_render_fails "cidr apiserver bogus" 'networkPolicy.apiserverCidrs' --set networkPolicy.apiserverCidr=bogus
assert_render_fails "cidr apiserver v4 prefix" 'networkPolicy.apiserverCidrs' --set 'networkPolicy.apiserverCidrs={10.0.0.0/33}'
assert_render_fails "cidr apiserver v4 octet" 'networkPolicy.apiserverCidrs' --set 'networkPolicy.apiserverCidrs={10.0.0.256/24}'
assert_render_fails "cidr hub v6 prefix" 'networkPolicy.hubCidrs' --set networkPolicy.hubCidr=fd00::/129
assert_render_fails "cidr hub v6 double ::" 'networkPolicy.hubCidrs' --set 'networkPolicy.hubCidrs={1::2::3/64}'
assert_render_fails "cidr hub v6 too few groups" 'networkPolicy.hubCidrs' --set 'networkPolicy.hubCidrs={1:2:3:4:5:6:7/64}'
assert_render_fails "cidr hub whitespace" 'networkPolicy.hubCidrs' --set-string 'networkPolicy.hubCidr=10.0.0.0 /8'
assert_render_fails "cidr hub zone" 'networkPolicy.hubCidrs' --set 'networkPolicy.hubCidrs={fe80::1%eth0/64}'
assert_render_fails "cidr apiserver injection" 'networkPolicy.apiserverCidrs' --set 'networkPolicy.apiserverCidr=10.0.0.0/8;22'
assert_render_fails "cidr hubCidrs non-list" 'networkPolicy.hubCidrs' --set-string 'networkPolicy.hubCidrs=10.0.0.0/8'
assert_render_fails "cidr apiserverCidrs non-list" 'networkPolicy.apiserverCidrs' --set-string 'networkPolicy.apiserverCidrs=10.0.0.0/8'

# Catch-all (prefix length 0 for either family) refused unless allowAnyEgress.
assert_render_fails "cidr catch-all apiserver 0.0.0.0/0" 'networkPolicy.allowAnyEgress' --set networkPolicy.apiserverCidr=0.0.0.0/0
assert_render_fails "cidr catch-all hub ::/0" 'networkPolicy.allowAnyEgress' --set networkPolicy.hubCidr=::/0
assert_render_fails "cidr catch-all hub 10.0.0.0/0" 'networkPolicy.allowAnyEgress' --set networkPolicy.hubCidr=10.0.0.0/0
assert_render_fails "cidr catch-all hub fd00::/0" 'networkPolicy.allowAnyEgress' --set 'networkPolicy.hubCidrs={fd00::/0}'
out="$(render --set networkPolicy.allowAnyEgress=true --set networkPolicy.hubCidr=10.0.0.0/0)"
assert_contains "$out" 'ipBlock: { cidr: 0.0.0.0/0 }' "netpol catch-all opt-in: 0.0.0.0/0"
assert_render_fails "cidr malformed with allowAnyEgress" 'networkPolicy.apiserverCidrs' --set networkPolicy.allowAnyEgress=true --set networkPolicy.apiserverCidr=bogus

# Boolean networkPolicy flags reject non-bool values (e.g. string "true").
assert_render_fails "bool allowAnyEgress string" 'networkPolicy.allowAnyEgress' --set-string 'networkPolicy.allowAnyEgress=true'
assert_render_fails "bool autoDetect string" 'networkPolicy.autoDetect' --set-string 'networkPolicy.autoDetect=false'

# Image reference: image.digest (sha256:<64 lowercase hex>) pins agent and
# rbac-sync companion by digest and ignores image.tag; malformed fails.
digest="sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

out="$(render)"
assert_contains "$out" "image: \"ghcr.io/weftplane/weftplane-agent:v${app_version}\"" "default image tag"

out="$(render --set image.tag=1.2.3 --set "image.digest=$digest" --set rbacSync.enabled=true)"
assert_contains "$out" "image: \"ghcr.io/weftplane/weftplane-agent@$digest\"" "digest image"
[ "$(grep -c "ghcr.io/weftplane/weftplane-agent@$digest" <<<"$out")" = "2" ] \
  || fail "digest image: expected agent and rbac-sync companion pinned by digest"
assert_absent "$out" 'weftplane-agent:1.2.3' "digest image: tag ignored"

for bad in "sha256:xyz" "sha256:ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef0123456789" "sha512:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"; do
  if render --set "image.digest=$bad" >/dev/null 2>&1; then
    fail "malformed digest '$bad': render unexpectedly succeeded"
  fi
done

echo "agent rbac-sync assertions passed"
