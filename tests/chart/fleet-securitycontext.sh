#!/usr/bin/env bash
# Fleet chart securityContext render assertions: hardened pod + container
# defaults (distroless nonroot 65532, RuntimeDefault seccomp, no privilege
# escalation, ALL capabilities dropped, read-only rootfs) and values overrides.
set -euo pipefail

chart="charts/fleet"

fail() {
  echo "::error title=fleet-securitycontext::$1" >&2
  exit 1
}

render() {
  helm template fleet "$chart" --show-only templates/deployment.yaml "$@"
}

# Pod-level securityContext lives at pod-spec indent (6 spaces); container
# securityContext lives at container indent (10 spaces). Blocks end at the
# next sibling key of the same indent.
pod_sc() {
  awk '
    /^      securityContext:[[:space:]]*$/ { inblock = 1; next }
    inblock && /^      [^[:space:]]/ { inblock = 0 }
    inblock { print }
  '
}

container_sc() {
  awk '
    /^          securityContext:[[:space:]]*$/ { inblock = 1; next }
    inblock && /^          [^[:space:]]/ { inblock = 0 }
    inblock { print }
  '
}

normalize() {
  tr -s '[:space:]' ' ' | sed 's/^ //; s/ $//'
}

assert_contains() {
  local block="$1" needle="$2" label="$3"
  [ -n "$block" ] || fail "$label: securityContext block missing"
  grep -Fq -- "$needle" <<<"$block" || fail "$label: expected '$needle' in: $block"
}

assert_absent() {
  local block="$1" needle="$2" label="$3"
  if grep -Fq -- "$needle" <<<"$block"; then
    fail "$label: unexpected '$needle' in: $block"
  fi
}

default_out="$(render --namespace weftplane-system)" || fail "default render failed"
pod="$(pod_sc <<<"$default_out" | normalize)"
ctr="$(container_sc <<<"$default_out" | normalize)"

for want in "runAsNonRoot: true" "runAsUser: 65532" "runAsGroup: 65532" "fsGroup: 65532" "type: RuntimeDefault"; do
  assert_contains "$pod" "$want" "default pod securityContext"
done
assert_absent "$pod" "allowPrivilegeEscalation" "default pod securityContext"

for want in "allowPrivilegeEscalation: false" "drop: - ALL" "runAsNonRoot: true" "readOnlyRootFilesystem: true"; do
  assert_contains "$ctr" "$want" "default container securityContext"
done
assert_absent "$ctr" "fsGroup" "default container securityContext"

# Overrides render verbatim.
override_out="$(render --namespace weftplane-system \
  --set podSecurityContext.runAsUser=1000 \
  --set podSecurityContext.runAsGroup=1000 \
  --set podSecurityContext.fsGroup=1000 \
  --set podSecurityContext.runAsNonRoot=true \
  --set securityContext.readOnlyRootFilesystem=false)" || fail "override render failed"
pod="$(pod_sc <<<"$override_out" | normalize)"
ctr="$(container_sc <<<"$override_out" | normalize)"
assert_contains "$pod" "runAsUser: 1000" "override pod securityContext"
assert_contains "$pod" "fsGroup: 1000" "override pod securityContext"
assert_contains "$pod" "type: RuntimeDefault" "override pod securityContext keeps unset defaults"
assert_absent "$pod" "65532" "override pod securityContext"
assert_contains "$ctr" "readOnlyRootFilesystem: false" "override container securityContext"
assert_contains "$ctr" "allowPrivilegeEscalation: false" "override container securityContext keeps unset defaults"
assert_contains "$ctr" "drop: - ALL" "override container securityContext keeps unset defaults"

# null removes the key from the coalesced values and omits the blocks.
empty_out="$(render --namespace weftplane-system \
  --set podSecurityContext=null --set securityContext=null)" || fail "null render failed"
[ -z "$(pod_sc <<<"$empty_out")" ] || fail "podSecurityContext=null must omit pod securityContext"
[ -z "$(container_sc <<<"$empty_out")" ] || fail "securityContext=null must omit container securityContext"

# Image reference: image.digest (sha256:<64 lowercase hex>) pins by digest
# and ignores image.tag; empty digest keeps the tag form; malformed fails.
digest="sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

tag_out="$(render --namespace weftplane-system --set image.tag=1.2.3)" || fail "tag render failed"
grep -Fq 'image: "ghcr.io/weftplane/weftplane-fleet:1.2.3"' <<<"$tag_out" \
  || fail "tag image: expected repo:tag"

digest_out="$(render --namespace weftplane-system \
  --set image.tag=1.2.3 --set "image.digest=$digest")" || fail "digest render failed"
grep -Fq "image: \"ghcr.io/weftplane/weftplane-fleet@$digest\"" <<<"$digest_out" \
  || fail "digest image: expected repo@digest"
if grep -Fq 'weftplane-fleet:1.2.3' <<<"$digest_out"; then
  fail "digest image: tag must be ignored when digest is set"
fi

for bad in "sha256:xyz" "sha256:ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef0123456789" "sha512:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"; do
  if render --namespace weftplane-system --set "image.digest=$bad" >/dev/null 2>&1; then
    fail "malformed digest '$bad': render unexpectedly succeeded"
  fi
done

echo "fleet securityContext assertions passed"
