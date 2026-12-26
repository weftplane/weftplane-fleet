#!/usr/bin/env bash
# Fleet chart NetworkPolicy render assertions (apiserverPodPorts hardening).
set -euo pipefail

chart="charts/fleet"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

render() {
  helm template fleet "$chart" --show-only templates/networkpolicy.yaml "$@"
}

fail() {
  echo "::error title=fleet-netpol::$1" >&2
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
  local label="$1"; shift
  if render "$@" >"$tmp/stdout" 2>"$tmp/stderr"; then
    fail "$label: render unexpectedly succeeded"
  fi
  if ! grep -Fq 'networkPolicy.apiserverPodPorts' "$tmp/stderr"; then
    echo "--- stderr ---" >&2
    cat "$tmp/stderr" >&2
    fail "$label: failure did not mention networkPolicy.apiserverPodPorts"
  fi
}

# Default: 443 + 6443 + Core 9443 + DNS 53.
out="$(render)"
assert_contains "$out" 'protocol: TCP, port: 443 }' "default: apiserver 443"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "default: post-DNAT 6443"
assert_contains "$out" 'protocol: TCP, port: 9443 }' "default: Core 9443"
assert_contains "$out" 'protocol: UDP, port: 53 }' "default: DNS UDP 53"
assert_contains "$out" 'protocol: TCP, port: 53 }' "default: DNS TCP 53"

# --set empty list omits 6443 but keeps 443, 9443 and DNS.
out="$(render --set 'networkPolicy.apiserverPodPorts=[]')"
assert_absent "$out" 'port: 6443' "empty []: omits 6443"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty []: keeps 443"
assert_contains "$out" 'protocol: TCP, port: 9443 }' "empty []: keeps Core 9443"
assert_contains "$out" 'protocol: UDP, port: 53 }' "empty []: keeps DNS UDP 53"
assert_contains "$out" 'protocol: TCP, port: 53 }' "empty []: keeps DNS TCP 53"

# --set {} empty omits 6443.
out="$(render --set 'networkPolicy.apiserverPodPorts={}')"
assert_absent "$out" 'port: 6443' "empty {}: omits 6443"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty {}: keeps 443"

# --set custom list.
out="$(render --set 'networkPolicy.apiserverPodPorts={6444,6445}')"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "custom list: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "custom list: 6445"
assert_absent "$out" 'port: 6443' "custom list: omits default 6443"

# Scalar integer.
out="$(render --set 'networkPolicy.apiserverPodPorts=6443')"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "scalar int: 6443"
assert_absent "$out" 'port: 6444' "scalar int: no extra 6444"

# Helm string forms: [6443, 6444], CSV and scalar string.
out="$(render --set-string 'networkPolicy.apiserverPodPorts=[6443\,6444]')"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "bracket --set-string: 6443"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "bracket --set-string: 6444"

out="$(render --set-string 'networkPolicy.apiserverPodPorts=6444\,6445')"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "csv --set-string: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "csv --set-string: 6445"

cat >"$tmp/bracket.yaml" <<'EOF'
networkPolicy:
  apiserverPodPorts: "[6443, 6444]"
EOF
out="$(render -f "$tmp/bracket.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "bracket string: 6443"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "bracket string: 6444"

cat >"$tmp/csv.yaml" <<'EOF'
networkPolicy:
  apiserverPodPorts: "6444,6445"
EOF
out="$(render -f "$tmp/csv.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "csv string: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "csv string: 6445"

cat >"$tmp/scalar-string.yaml" <<'EOF'
networkPolicy:
  apiserverPodPorts: "6443"
EOF
out="$(render -f "$tmp/scalar-string.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "scalar string: 6443"

# Empty and null entries in a list are skipped.
cat >"$tmp/empty-entries.yaml" <<'EOF'
networkPolicy:
  apiserverPodPorts: ["", null]
EOF
out="$(render -f "$tmp/empty-entries.yaml")"
assert_absent "$out" 'port: 6443' "empty entries: omits rule"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty entries: keeps 443"

# Invalid values fail rendering.
assert_render_fails "notaport" --set 'networkPolicy.apiserverPodPorts=notaport'
assert_render_fails "70000" --set 'networkPolicy.apiserverPodPorts=70000'
assert_render_fails "zero" --set 'networkPolicy.apiserverPodPorts=0'
assert_render_fails "negative" --set 'networkPolicy.apiserverPodPorts=-1'
assert_render_fails "null" --set 'networkPolicy.apiserverPodPorts=null'
assert_render_fails "injection --set" --set 'networkPolicy.apiserverPodPorts=6443;22'
cat >"$tmp/injection.yaml" <<'EOF'
networkPolicy:
  apiserverPodPorts: ["6443} - {protocol: TCP, port: 22"]
EOF
assert_render_fails "injection values" -f "$tmp/injection.yaml"

echo "fleet NetworkPolicy assertions passed"
