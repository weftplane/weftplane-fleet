{{- define "weftplane-fleet.name" -}}
{{- default "weftplane-fleet" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-fleet.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-fleet.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- /*
Container image reference: image.digest (sha256:<64 lowercase hex>) pins
by digest and ignores image.tag; malformed digests fail the render. Empty
digest keeps the tag form (default v<appVersion>).
*/ -}}
{{- define "weftplane-fleet.image" -}}
{{- $repo := .Values.image.repository -}}
{{- $digest := .Values.image.digest | default "" -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[0-9a-f]{64}$" (toString $digest)) -}}
{{- fail (printf "image.digest must be sha256:<64 lowercase hex>, got %q" (toString $digest)) -}}
{{- end -}}
{{- printf "%s@%s" $repo (toString $digest) -}}
{{- else -}}
{{- printf "%s:%s" $repo (.Values.image.tag | default (printf "v%s" .Chart.AppVersion)) -}}
{{- end -}}
{{- end -}}

{{- /*
Apiserver egress destination CIDRs as a JSON list of validated IPv4/IPv6
CIDRs. networkPolicy.allowEgressCIDRs accepts a list, empty map, or Helm
--set string form ([] / {} / [10.0.0.0/8, fd00::/64] / CSV).
networkPolicy.allowAnyEgress must be a boolean; true adds 0.0.0.0/0.
Entries are validated strictly (<ip>/<prefix>, no whitespace or zone):
IPv4 = 4 decimal octets 0..255 with prefix 0..32; IPv6 = 1..4 hex-digit
groups, at most one "::", fewer than 8 groups with "::" / exactly 8 without,
prefix 0..128. A prefix length of 0 (any <addr>/0) is catch-all and is
refused unless allowAnyEgress=true. Empty/nil list entries are skipped;
malformed entries or unsupported types fail the render. Empty result ⇒ no
apiserver ipBlock egress rule (fail-closed).
*/ -}}
{{- define "weftplane-fleet.egressCIDRs" -}}
{{- if not (kindIs "bool" .Values.networkPolicy.allowAnyEgress) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowAnyEgress must be a boolean (true/false), got %s" (kindOf .Values.networkPolicy.allowAnyEgress)) -}}
{{- end -}}
{{- $allowAny := .Values.networkPolicy.allowAnyEgress -}}
{{- $out := list -}}
{{- if $allowAny -}}
{{- $out = append $out "0.0.0.0/0" -}}
{{- end -}}
{{- $raw := .Values.networkPolicy.allowEgressCIDRs -}}
{{- $items := list -}}
{{- if kindIs "invalid" $raw -}}
{{- $items = list -}}
{{- else if kindIs "slice" $raw -}}
{{- $items = $raw -}}
{{- else if kindIs "map" $raw -}}
{{- if gt (len $raw) 0 -}}
{{- fail "weftplane-fleet: networkPolicy.allowEgressCIDRs must be a list of IPv4/IPv6 CIDRs; got a non-empty map" -}}
{{- end -}}
{{- else if kindIs "string" $raw -}}
{{- $s := trim $raw -}}
{{- if or (eq $s "") (eq $s "[]") (eq $s "{}") -}}
{{- else if and (hasPrefix "[" $s) (hasSuffix "]" $s) -}}
{{- $s = trim (trimSuffix "]" (trimPrefix "[" $s)) -}}
{{- if $s -}}
{{- $items = splitList "," $s -}}
{{- end -}}
{{- else if and (hasPrefix "{" $s) (hasSuffix "}" $s) -}}
{{- $s = trim (trimSuffix "}" (trimPrefix "{" $s)) -}}
{{- if $s -}}
{{- $items = splitList "," $s -}}
{{- end -}}
{{- else -}}
{{- $items = splitList "," $s -}}
{{- end -}}
{{- else -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs must be a list of IPv4/IPv6 CIDRs, got %s" (kindOf $raw)) -}}
{{- end -}}
{{- range $item := $items -}}
{{- if not (kindIs "invalid" $item) -}}
{{- $c := trim (toString $item) -}}
{{- if ne $c "" -}}
{{- $parts := splitList "/" $c -}}
{{- if ne (len $parts) 2 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q must be an IPv4/IPv6 CIDR (address/prefix)" $c) -}}
{{- end -}}
{{- $addr := index $parts 0 -}}
{{- $prefix := index $parts 1 -}}
{{- if not (regexMatch "^[0-9]{1,3}$" $prefix) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q has an invalid prefix length" $c) -}}
{{- end -}}
{{- $prefixNum := atoi $prefix -}}
{{- if contains ":" $addr -}}
{{- if not (regexMatch "^[0-9A-Fa-f:]+$" $addr) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is not a valid IPv6 CIDR" $c) -}}
{{- end -}}
{{- if or (contains ":::" $addr) (and (hasPrefix ":" $addr) (not (hasPrefix "::" $addr))) (and (hasSuffix ":" $addr) (not (hasSuffix "::" $addr))) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is not a valid IPv6 CIDR" $c) -}}
{{- end -}}
{{- $dbl := splitList "::" $addr -}}
{{- if gt (len $dbl) 2 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q has more than one IPv6 :: compression" $c) -}}
{{- end -}}
{{- $groups := 0 -}}
{{- range $g := splitList ":" $addr -}}
{{- if ne $g "" -}}
{{- if not (regexMatch "^[0-9A-Fa-f]{1,4}$" $g) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is not a valid IPv6 CIDR (groups must be 1-4 hex digits)" $c) -}}
{{- end -}}
{{- $groups = add $groups 1 -}}
{{- end -}}
{{- end -}}
{{- if eq (len $dbl) 2 -}}
{{- if ge $groups 8 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q has too many IPv6 groups for a :: compression (must be fewer than 8)" $c) -}}
{{- end -}}
{{- else -}}
{{- if ne $groups 8 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q must have exactly 8 IPv6 groups (or one :: compression)" $c) -}}
{{- end -}}
{{- end -}}
{{- if gt $prefixNum 128 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q has an IPv6 prefix out of range (0..128)" $c) -}}
{{- end -}}
{{- else -}}
{{- $octets := splitList "." $addr -}}
{{- if ne (len $octets) 4 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is not a valid IPv4 CIDR" $c) -}}
{{- end -}}
{{- range $octet := $octets -}}
{{- if or (not (regexMatch "^[0-9]{1,3}$" $octet)) (gt (atoi $octet) 255) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is not a valid IPv4 CIDR" $c) -}}
{{- end -}}
{{- end -}}
{{- if gt $prefixNum 32 -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q has an IPv4 prefix out of range (0..32)" $c) -}}
{{- end -}}
{{- end -}}
{{- if eq $prefixNum 0 -}}
{{- if not $allowAny -}}
{{- fail (printf "weftplane-fleet: networkPolicy.allowEgressCIDRs entry %q is a catch-all (/0) CIDR. Set fleet.networkPolicy.allowAnyEgress=true (networkPolicy.allowAnyEgress in the fleet chart) to opt into unrestricted egress, or pin narrower CIDRs." $c) -}}
{{- end -}}
{{- end -}}
{{- if not (has $c $out) -}}
{{- $out = append $out $c -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
Extra apiserver pod ports as a JSON list of validated TCP ports (1-65535).
Accepts a list, scalar, or Helm --set string form ([] / {} / [6443, 6444] /
CSV / "6443"); null fails rather than silently disabling the rule (use []
to opt out). Empty/nil list entries are skipped. Non-numeric, non-integer,
or out-of-range entries fail the render.
*/}}
{{- define "weftplane-fleet.apiserverPodPorts" -}}
{{- $out := list -}}
{{- $raw := .Values.networkPolicy.apiserverPodPorts -}}
{{- $items := list -}}
{{- if kindIs "invalid" $raw -}}
{{- fail "weftplane-fleet: networkPolicy.apiserverPodPorts must be a list of TCP ports (1-65535); set [] to omit" -}}
{{- else if kindIs "slice" $raw -}}
{{- $items = $raw -}}
{{- else if kindIs "map" $raw -}}
{{- if gt (len $raw) 0 -}}
{{- fail "weftplane-fleet: networkPolicy.apiserverPodPorts must be a list of TCP ports (1-65535); got a non-empty map" -}}
{{- end -}}
{{- else if kindIs "string" $raw -}}
{{- $s := trim $raw -}}
{{- if and (hasPrefix "[" $s) (hasSuffix "]" $s) -}}
{{- $s = trim (trimSuffix "]" (trimPrefix "[" $s)) -}}
{{- else if and (hasPrefix "{" $s) (hasSuffix "}" $s) -}}
{{- $s = trim (trimSuffix "}" (trimPrefix "{" $s)) -}}
{{- end -}}
{{- range (splitList "," $s) -}}
{{- $p := trim . -}}
{{- if $p -}}
{{- $items = append $items $p -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- $items = list $raw -}}
{{- end -}}
{{- range $item := $items -}}
{{- if not (kindIs "invalid" $item) -}}
{{- $s := trim (toString $item) -}}
{{- if ne $s "" -}}
{{- if not (regexMatch "^[0-9]+$" $s) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.apiserverPodPorts entry %q is not a TCP port number (1-65535)" $s) -}}
{{- end -}}
{{- $i := atoi $s -}}
{{- if or (lt $i 1) (gt $i 65535) -}}
{{- fail (printf "weftplane-fleet: networkPolicy.apiserverPodPorts entry %q is out of range (must be 1-65535)" $s) -}}
{{- end -}}
{{- $out = append $out $i -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}
