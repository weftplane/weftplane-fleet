#!/usr/bin/env bash
# Fleet chart namespace render assertions: the chart always passes
# -fleet-namespace explicitly, defaulting to the release namespace and
# honouring fleetNamespace overrides (the standalone binary default is
# weftplane-system; pinned in cmd/fleet/main_test.go).
set -euo pipefail

chart="charts/fleet"

fail() {
  echo "::error title=fleet-namespace::$1" >&2
  exit 1
}

fleet_ns_arg() {
  helm template fleet "$chart" --show-only templates/deployment.yaml "$@" \
    | awk '
      /^[[:space:]]*- -fleet-namespace[[:space:]]*$/ {
        if (getline <= 0) exit 1
        sub(/^[[:space:]]*- /, "")
        gsub(/^"|"$/, "")
        print
        exit
      }
    '
}

assert_ns() {
  local label="$1" want="$2"; shift 2
  local got
  got="$(fleet_ns_arg "$@")" || fail "$label: render failed"
  [ -n "$got" ] || fail "$label: chart did not pass -fleet-namespace explicitly"
  [ "$got" = "$want" ] || fail "$label: got '$got', want '$want'"
}

# Empty fleetNamespace follows the release namespace, even when it is not
# weftplane-system (the standalone binary default).
assert_ns "default custom release namespace" "custom-ns" --namespace custom-ns
# An explicit fleetNamespace overrides the release namespace.
assert_ns "explicit override" "agents-ns" --namespace custom-ns --set fleetNamespace=agents-ns
# Default umbrella/standalone namespace matches the binary default.
assert_ns "default weftplane-system" "weftplane-system" --namespace weftplane-system

echo "fleet namespace assertions passed"
