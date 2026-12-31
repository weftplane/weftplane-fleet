#!/usr/bin/env bash
# Fleet chart NetworkPolicy render assertions: fail-closed apiserver egress
# defaults (allowEgressCIDRs [], allowAnyEgress false, apiserverPodPorts []).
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
  local label="$1" needle="$2"; shift 2
  if render "$@" >"$tmp/stdout" 2>"$tmp/stderr"; then
    fail "$label: render unexpectedly succeeded"
  fi
  if ! grep -Fq -- "$needle" "$tmp/stderr"; then
    echo "--- stderr ---" >&2
    cat "$tmp/stderr" >&2
    fail "$label: failure did not mention '$needle'"
  fi
}

# Default: fail-closed. No apiserver ipBlock egress rule, no 443/6443, no
# 0.0.0.0/0; only Core 9443 and cluster DNS 53 egress render.
out="$(render)"
assert_absent "$out" 'ipBlock' "default: no ipBlock egress rule"
assert_absent "$out" '0.0.0.0/0' "default: no 0.0.0.0/0"
assert_absent "$out" 'port: 443' "default: no apiserver 443"
assert_absent "$out" 'port: 6443' "default: no post-DNAT 6443"
assert_contains "$out" 'protocol: TCP, port: 9443 }' "default: Core 9443"
assert_contains "$out" 'protocol: UDP, port: 53 }' "default: DNS UDP 53"
assert_contains "$out" 'protocol: TCP, port: 53 }' "default: DNS TCP 53"

# Empty/absent forms render no apiserver rule.
for form in '[]' '{}' 'null'; do
  out="$(render --set "networkPolicy.allowEgressCIDRs=$form")"
  assert_absent "$out" 'ipBlock' "allowEgressCIDRs=$form: no ipBlock"
  assert_contains "$out" 'protocol: TCP, port: 9443 }' "allowEgressCIDRs=$form: keeps Core 9443"
done

out="$(render --set-string 'networkPolicy.allowEgressCIDRs=')"
assert_absent "$out" 'ipBlock' "allowEgressCIDRs empty string: no ipBlock"

# Explicit destination CIDRs render one ipBlock rule per CIDR with 443.
out="$(render --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/8}')"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "single CIDR: ipBlock"
assert_contains "$out" 'protocol: TCP, port: 443 }' "single CIDR: 443"
assert_absent "$out" 'port: 6443' "single CIDR: no 6443 by default"
assert_absent "$out" '0.0.0.0/0' "single CIDR: no 0.0.0.0/0"

out="$(render --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/8,fd00::/64}')"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "multi CIDR: IPv4"
assert_contains "$out" 'ipBlock: { cidr: "fd00::/64" }' "multi CIDR: IPv6"
[ "$(grep -c 'ipBlock:' <<<"$out")" = "2" ] || fail "multi CIDR: expected 2 ipBlock rules"

# Helm string forms: bracket, CSV, scalar.
out="$(render --set-string 'networkPolicy.allowEgressCIDRs=[10.0.0.0/8\,fd00::/64]')"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "bracket string: IPv4"
assert_contains "$out" 'ipBlock: { cidr: "fd00::/64" }' "bracket string: IPv6"

out="$(render --set-string 'networkPolicy.allowEgressCIDRs=10.0.0.0/8\,fd00::/64')"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "csv string: IPv4"
assert_contains "$out" 'ipBlock: { cidr: "fd00::/64" }' "csv string: IPv6"

out="$(render --set-string 'networkPolicy.allowEgressCIDRs=10.0.0.0/8')"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "scalar string: IPv4"

cat >"$tmp/bracket.yaml" <<'EOF'
networkPolicy:
  allowEgressCIDRs:
    - 10.0.0.0/8
    - fd00::/64
EOF
out="$(render -f "$tmp/bracket.yaml")"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "list values: IPv4"
assert_contains "$out" 'ipBlock: { cidr: "fd00::/64" }' "list values: IPv6"

# Duplicate and empty entries are skipped.
cat >"$tmp/dupes.yaml" <<'EOF'
networkPolicy:
  allowEgressCIDRs: ["10.0.0.0/8", "10.0.0.0/8", "", null]
EOF
out="$(render -f "$tmp/dupes.yaml")"
[ "$(grep -c 'ipBlock:' <<<"$out")" = "1" ] || fail "dupes/empty: expected 1 ipBlock rule"

# allowAnyEgress opts into 0.0.0.0/0; apiserverPodPorts add post-DNAT ports
# only on rendered rules.
out="$(render --set networkPolicy.allowAnyEgress=true)"
assert_contains "$out" 'ipBlock: { cidr: "0.0.0.0/0" }' "allowAnyEgress: 0.0.0.0/0"
assert_contains "$out" 'protocol: TCP, port: 443 }' "allowAnyEgress: 443"
assert_absent "$out" 'port: 6443' "allowAnyEgress: no 6443 by default"

out="$(render --set networkPolicy.allowAnyEgress=true --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/8}')"
assert_contains "$out" 'ipBlock: { cidr: "0.0.0.0/0" }' "allowAnyEgress+CIDRs: 0.0.0.0/0"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/8" }' "allowAnyEgress+CIDRs: pinned CIDR"
[ "$(grep -c 'ipBlock:' <<<"$out")" = "2" ] || fail "allowAnyEgress+CIDRs: expected 2 ipBlock rules"

# apiserverPodPorts renders only when an egress destination exists.
out="$(render --set 'networkPolicy.apiserverPodPorts={6443}')"
assert_absent "$out" 'port: 6443' "ports without CIDRs: no rule"
assert_absent "$out" 'port: 443' "ports without CIDRs: no 443"

out="$(render --set networkPolicy.allowAnyEgress=true --set 'networkPolicy.apiserverPodPorts={6443}')"
assert_contains "$out" 'protocol: TCP, port: 443 }' "ports+any: 443"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "ports+any: 6443"

out="$(render --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/8}' --set 'networkPolicy.apiserverPodPorts={6443}')"
assert_contains "$out" 'protocol: TCP, port: 443 }' "ports+CIDR: 443"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "ports+CIDR: 6443"

# apiserverPodPorts value forms (parsed when egress is opted in).
ports_any=(--set networkPolicy.allowAnyEgress=true)

out="$(render "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=[]')"
assert_absent "$out" 'port: 6443' "empty []: omits 6443"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty []: keeps 443"

out="$(render "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts={}')"
assert_absent "$out" 'port: 6443' "empty {}: omits 6443"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty {}: keeps 443"

out="$(render "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts={6444,6445}')"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "custom list: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "custom list: 6445"
assert_absent "$out" 'port: 6443' "custom list: omits default 6443"

out="$(render "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=6443')"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "scalar int: 6443"
assert_absent "$out" 'port: 6444' "scalar int: no extra 6444"

out="$(render "${ports_any[@]}" --set-string 'networkPolicy.apiserverPodPorts=[6443\,6444]')"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "bracket --set-string: 6443"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "bracket --set-string: 6444"

out="$(render "${ports_any[@]}" --set-string 'networkPolicy.apiserverPodPorts=6444\,6445')"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "csv --set-string: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "csv --set-string: 6445"

cat >"$tmp/bracket-ports.yaml" <<'EOF'
networkPolicy:
  allowAnyEgress: true
  apiserverPodPorts: "[6443, 6444]"
EOF
out="$(render -f "$tmp/bracket-ports.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "bracket string: 6443"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "bracket string: 6444"

cat >"$tmp/csv-ports.yaml" <<'EOF'
networkPolicy:
  allowAnyEgress: true
  apiserverPodPorts: "6444,6445"
EOF
out="$(render -f "$tmp/csv-ports.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6444 }' "csv string: 6444"
assert_contains "$out" 'protocol: TCP, port: 6445 }' "csv string: 6445"

cat >"$tmp/scalar-string.yaml" <<'EOF'
networkPolicy:
  allowAnyEgress: true
  apiserverPodPorts: "6443"
EOF
out="$(render -f "$tmp/scalar-string.yaml")"
assert_contains "$out" 'protocol: TCP, port: 6443 }' "scalar string: 6443"

cat >"$tmp/empty-entries.yaml" <<'EOF'
networkPolicy:
  allowAnyEgress: true
  apiserverPodPorts: ["", null]
EOF
out="$(render -f "$tmp/empty-entries.yaml")"
assert_absent "$out" 'port: 6443' "empty entries: omits rule"
assert_contains "$out" 'protocol: TCP, port: 443 }' "empty entries: keeps 443"

# Invalid apiserverPodPorts values fail rendering.
assert_render_fails "notaport" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=notaport'
assert_render_fails "70000" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=70000'
assert_render_fails "zero" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=0'
assert_render_fails "negative" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=-1'
assert_render_fails "null" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=null'
assert_render_fails "injection --set" 'networkPolicy.apiserverPodPorts' "${ports_any[@]}" --set 'networkPolicy.apiserverPodPorts=6443;22'
cat >"$tmp/injection.yaml" <<'EOF'
networkPolicy:
  allowAnyEgress: true
  apiserverPodPorts: ["6443} - {protocol: TCP, port: 22"]
EOF
assert_render_fails "injection values" 'networkPolicy.apiserverPodPorts' -f "$tmp/injection.yaml"

# Invalid allowEgressCIDRs values fail rendering.
assert_render_fails "cidr bogus" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={bogus}'
assert_render_fails "cidr no prefix" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0}'
assert_render_fails "cidr v4 prefix" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/33}'
assert_render_fails "cidr v4 octet" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.256/24}'
assert_render_fails "cidr v4 short" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0/8}'
assert_render_fails "cidr v6 prefix" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={fd00::/129}'
assert_render_fails "cidr v6 garbage" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={fd00:::zz/64}'
assert_render_fails "cidr bad prefix" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/x}'
assert_render_fails "cidr injection" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/8;22}'
assert_render_fails "cidr scalar int" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs=42'
cat >"$tmp/cidr-map.yaml" <<'EOF'
networkPolicy:
  allowEgressCIDRs:
    a: b
EOF
assert_render_fails "cidr non-empty map" 'networkPolicy.allowEgressCIDRs' -f "$tmp/cidr-map.yaml"

# Strict CIDR syntax: no whitespace/zone; exact IPv4 octets/prefix and IPv6
# group/compression rules.
assert_render_fails "cidr v4 space before prefix" 'networkPolicy.allowEgressCIDRs' --set-string 'networkPolicy.allowEgressCIDRs=10.0.0.0 /8'
assert_render_fails "cidr v4 space after slash" 'networkPolicy.allowEgressCIDRs' --set-string 'networkPolicy.allowEgressCIDRs=10.0.0.0/ 8'
assert_render_fails "cidr v4 five octets" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0.1/8}'
assert_render_fails "cidr v6 zone" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={fe80::1%eth0/64}'
assert_render_fails "cidr v6 too many groups" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1:2:3:4:5:6:7:8:9/64}'
assert_render_fails "cidr v6 too few groups" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1:2:3:4:5:6:7/64}'
assert_render_fails "cidr v6 double ::" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1::2::3/64}'
assert_render_fails "cidr v6 triple colon" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1:::2/64}'
assert_render_fails "cidr v6 8 groups with ::" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1:2:3:4:5:6:7:8::/64}'
assert_render_fails "cidr v6 5-digit group" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={12345::/64}'
assert_render_fails "cidr v6 trailing colon" 'networkPolicy.allowEgressCIDRs' --set 'networkPolicy.allowEgressCIDRs={1::2:/64}'

# Valid strict forms (8-group IPv6, compressed IPv6, ::/128, 0.0.0.0/32).
out="$(render --set 'networkPolicy.allowEgressCIDRs={2001:db8:1:2:3:4:5:6/64,2001:db8::/32,::/128,0.0.0.0/32}')"
assert_contains "$out" 'ipBlock: { cidr: "2001:db8:1:2:3:4:5:6/64" }' "strict v6 8 groups"
assert_contains "$out" 'ipBlock: { cidr: "2001:db8::/32" }' "strict v6 compressed"
assert_contains "$out" 'ipBlock: { cidr: "::/128" }' "strict v6 ::/128"
assert_contains "$out" 'ipBlock: { cidr: "0.0.0.0/32" }' "strict v4 0.0.0.0/32"

# Catch-all = prefix length 0 for either family; refused unless allowAnyEgress.
assert_render_fails "cidr catch-all 0.0.0.0/0" 'fleet.networkPolicy.allowAnyEgress' --set 'networkPolicy.allowEgressCIDRs={0.0.0.0/0}'
assert_render_fails "cidr catch-all ::/0" 'fleet.networkPolicy.allowAnyEgress' --set 'networkPolicy.allowEgressCIDRs={::/0}'
assert_render_fails "cidr catch-all 10.0.0.0/0" 'fleet.networkPolicy.allowAnyEgress' --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/0}'
assert_render_fails "cidr catch-all fd00::/0" 'fleet.networkPolicy.allowAnyEgress' --set 'networkPolicy.allowEgressCIDRs={fd00::/0}'
out="$(render --set networkPolicy.allowAnyEgress=true --set 'networkPolicy.allowEgressCIDRs={10.0.0.0/0}')"
assert_contains "$out" 'ipBlock: { cidr: "0.0.0.0/0" }' "catch-all opt-in: 0.0.0.0/0"
assert_contains "$out" 'ipBlock: { cidr: "10.0.0.0/0" }' "catch-all opt-in: accepted entry"

# Boolean networkPolicy flags reject non-bool values (e.g. string "true").
assert_render_fails "bool allowAnyEgress string" 'networkPolicy.allowAnyEgress' --set-string 'networkPolicy.allowAnyEgress=true'
assert_render_fails "bool enabled string" 'networkPolicy.enabled' --set-string 'networkPolicy.enabled=true'

echo "fleet NetworkPolicy assertions passed"
