#!/usr/bin/env bash
# Fleet chart RBAC render assertions: the namespaced Role keeps AgentFleet
# patch/status, events, leases, and pinned state ConfigMap writes; the
# ClusterRole grants get-only cross-namespace source reads (agentreleases and
# render referents, including the mcpartifacts spelling); neither grants
# secrets, wildcards, or extra rules.
set -euo pipefail

chart="charts/fleet"

fail() {
  echo "::error title=fleet-rbac::$1" >&2
  exit 1
}

out="$(helm template fleet "$chart" --show-only templates/rbac.yaml --namespace weftplane-system)" || fail "render failed"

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
  ' <<<"$out"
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

role="$(doc_for_kind Role)" || fail "Role document missing"
clusterrole="$(doc_for_kind ClusterRole)" || fail "ClusterRole document missing"
rolebinding="$(doc_for_kind RoleBinding)" || fail "RoleBinding document missing"
clusterrolebinding="$(doc_for_kind ClusterRoleBinding)" || fail "ClusterRoleBinding document missing"

[ "$(role_ref_field "$rolebinding" kind)" = "Role" ] \
  || fail "RoleBinding roleRef kind = '$(role_ref_field "$rolebinding" kind)', want Role"
[ "$(role_ref_field "$rolebinding" name)" = "weftplane-fleet" ] \
  || fail "RoleBinding roleRef name = '$(role_ref_field "$rolebinding" name)', want weftplane-fleet"
assert_binding_subject "$rolebinding" "RoleBinding" "ServiceAccount" "weftplane-fleet" "weftplane-system"

[ "$(role_ref_field "$clusterrolebinding" kind)" = "ClusterRole" ] \
  || fail "ClusterRoleBinding roleRef kind = '$(role_ref_field "$clusterrolebinding" kind)', want ClusterRole"
[ "$(role_ref_field "$clusterrolebinding" name)" = "weftplane-fleet" ] \
  || fail "ClusterRoleBinding roleRef name = '$(role_ref_field "$clusterrolebinding" name)', want weftplane-fleet"
assert_binding_subject "$clusterrolebinding" "ClusterRoleBinding" "ServiceAccount" "weftplane-fleet" "weftplane-system"

role_rules="$(doc_rules "$role")"
clusterrole_rules="$(doc_rules "$clusterrole")"

if wildcard_granted "$role_rules"$'\n'"$clusterrole_rules"; then
  fail "RBAC rules must not grant wildcard '*' in apiGroups/resources/verbs/resourceNames"
fi
# Pin the wildcard check: verb and resource wildcards must both be rejected.
wildcard_granted '[agents.weftplane.io]|[agentreleases]|[*]|' \
  || fail "wildcard self-test failed for verbs"
wildcard_granted '[agents.weftplane.io]|[*]|[get]|' \
  || fail "wildcard self-test failed for resources"
if wildcard_granted '[agents.weftplane.io]|[agentreleases]|[get]|'; then
  fail "wildcard self-test matched a literal legal rule"
fi

assert_exact_rules "$clusterrole" "ClusterRole" '[agents.weftplane.io]|[agentreleases]|[get]|
[agents.weftplane.io]|[agentdefinitions,mcpartifacts,agentskills,agentprompts]|[get]|'

assert_exact_rules "$role" "Role" '[agents.weftplane.io]|[agentfleets]|[get,list,watch,patch]|
[agents.weftplane.io]|[agentfleets/status]|[update,patch]|
[events.k8s.io]|[events]|[create,patch,update]|
[coordination.k8s.io]|[leases]|[get,create,update]|
[""]|[configmaps]|[get,patch,update]|["weftplane-fleet-state"]'

if grep -q 'agentreleases/status' <<<"$out"; then
  fail "Role must not grant unused agentreleases/status"
fi
if grep -q 'mpcartifacts' <<<"$out"; then
  fail "mpcartifacts typo must be mcpartifacts"
fi
if secrets_resource_granted "$role_rules" || secrets_resource_granted "$clusterrole_rules"; then
  fail "RBAC rules must not grant secrets: $role_rules / $clusterrole_rules"
fi
# Pin the structural check: combined rules must not evade the assertion.
secrets_resource_granted "resources: [configmaps, secrets]" \
  || fail "secrets resource check self-test failed on combined rule"
if secrets_resource_granted "resources: [secrets-backup]"; then
  fail "secrets resource check self-test matched a non-secret resource"
fi

echo "fleet RBAC assertions passed"
