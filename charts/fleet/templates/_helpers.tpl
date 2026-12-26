{{- define "weftplane-fleet.name" -}}
{{- default "weftplane-fleet" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-fleet.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-fleet.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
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
