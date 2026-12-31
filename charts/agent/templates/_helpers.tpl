{{- define "weftplane-agent.name" -}}
{{- default "weftplane-agent" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-agent.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- /*
Container image reference: image.digest (sha256:<64 lowercase hex>) pins
by digest and ignores image.tag; malformed digests fail the render. Empty
digest keeps the tag form (default v<appVersion>). Used by the agent and
the opt-in rbac-sync companion (same image).
*/ -}}
{{- define "weftplane-agent.image" -}}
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

{{/*
Hub endpoint: explicit value wins; empty ⇒ the in-cluster Core Service.
The Service DNS default only resolves when the agent runs in the same
cluster as Core (single-cluster / T2 dev); remote hubs MUST set it.
*/}}
{{- define "weftplane-agent.hubEndpoint" -}}
{{- if .Values.hub.endpoint -}}
{{- .Values.hub.endpoint -}}
{{- else -}}
{{- printf "weftplane-core.%s.svc:9443" .Values.hub.namespace -}}
{{- end -}}
{{- end -}}

{{/*
Strict CIDR validation shared by the explicit and resolved apiserver/hub
lists. Input dict: cidrs (list), allowAnyEgress (must be bool), key (value
path used in error messages). Entries are validated as <ip>/<prefix> with no
whitespace or zone: IPv4 = 4 decimal octets 0..255, prefix 0..32; IPv6 =
1..4 hex-digit groups, at most one "::" (fewer than 8 groups with "::",
exactly 8 without), prefix 0..128. A prefix length of 0 (any <addr>/0) is
catch-all and is refused unless allowAnyEgress=true. Empty/nil entries are
skipped. Returns a JSON list of validated, deduplicated CIDRs.
*/}}
{{- define "weftplane-agent.validateCIDRs" -}}
{{- if not (kindIs "bool" .allowAnyEgress) -}}
{{- fail (printf "weftplane-agent: networkPolicy.allowAnyEgress must be a boolean (true/false), got %s" (kindOf .allowAnyEgress)) -}}
{{- end -}}
{{- $allowAny := .allowAnyEgress -}}
{{- $key := .key -}}
{{- $out := list -}}
{{- range $item := .cidrs -}}
{{- if not (kindIs "invalid" $item) -}}
{{- $c := trim (toString $item) -}}
{{- if ne $c "" -}}
{{- $parts := splitList "/" $c -}}
{{- if ne (len $parts) 2 -}}
{{- fail (printf "weftplane-agent: %s entry %q must be an IPv4/IPv6 CIDR (address/prefix)" $key $c) -}}
{{- end -}}
{{- $addr := index $parts 0 -}}
{{- $prefix := index $parts 1 -}}
{{- if not (regexMatch "^[0-9]{1,3}$" $prefix) -}}
{{- fail (printf "weftplane-agent: %s entry %q has an invalid prefix length" $key $c) -}}
{{- end -}}
{{- $prefixNum := atoi $prefix -}}
{{- if contains ":" $addr -}}
{{- if not (regexMatch "^[0-9A-Fa-f:]+$" $addr) -}}
{{- fail (printf "weftplane-agent: %s entry %q is not a valid IPv6 CIDR" $key $c) -}}
{{- end -}}
{{- if or (contains ":::" $addr) (and (hasPrefix ":" $addr) (not (hasPrefix "::" $addr))) (and (hasSuffix ":" $addr) (not (hasSuffix "::" $addr))) -}}
{{- fail (printf "weftplane-agent: %s entry %q is not a valid IPv6 CIDR" $key $c) -}}
{{- end -}}
{{- $dbl := splitList "::" $addr -}}
{{- if gt (len $dbl) 2 -}}
{{- fail (printf "weftplane-agent: %s entry %q has more than one IPv6 :: compression" $key $c) -}}
{{- end -}}
{{- $groups := 0 -}}
{{- range $g := splitList ":" $addr -}}
{{- if ne $g "" -}}
{{- if not (regexMatch "^[0-9A-Fa-f]{1,4}$" $g) -}}
{{- fail (printf "weftplane-agent: %s entry %q is not a valid IPv6 CIDR (groups must be 1-4 hex digits)" $key $c) -}}
{{- end -}}
{{- $groups = add $groups 1 -}}
{{- end -}}
{{- end -}}
{{- if eq (len $dbl) 2 -}}
{{- if ge $groups 8 -}}
{{- fail (printf "weftplane-agent: %s entry %q has too many IPv6 groups for a :: compression (must be fewer than 8)" $key $c) -}}
{{- end -}}
{{- else -}}
{{- if ne $groups 8 -}}
{{- fail (printf "weftplane-agent: %s entry %q must have exactly 8 IPv6 groups (or one :: compression)" $key $c) -}}
{{- end -}}
{{- end -}}
{{- if gt $prefixNum 128 -}}
{{- fail (printf "weftplane-agent: %s entry %q has an IPv6 prefix out of range (0..128)" $key $c) -}}
{{- end -}}
{{- else -}}
{{- $octets := splitList "." $addr -}}
{{- if ne (len $octets) 4 -}}
{{- fail (printf "weftplane-agent: %s entry %q is not a valid IPv4 CIDR" $key $c) -}}
{{- end -}}
{{- range $octet := $octets -}}
{{- if or (not (regexMatch "^[0-9]{1,3}$" $octet)) (gt (atoi $octet) 255) -}}
{{- fail (printf "weftplane-agent: %s entry %q is not a valid IPv4 CIDR" $key $c) -}}
{{- end -}}
{{- end -}}
{{- if gt $prefixNum 32 -}}
{{- fail (printf "weftplane-agent: %s entry %q has an IPv4 prefix out of range (0..32)" $key $c) -}}
{{- end -}}
{{- end -}}
{{- if eq $prefixNum 0 -}}
{{- if not $allowAny -}}
{{- fail (printf "weftplane-agent: %s entry %q is a catch-all (/0) CIDR. Set networkPolicy.allowAnyEgress=true to opt into unrestricted egress, or pin narrower CIDRs." $key $c) -}}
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
Type-check the boolean networkPolicy flags (a string "true"/"false" must not
silently behave as a boolean).
*/}}
{{- define "weftplane-agent.checkNetworkPolicyTypes" -}}
{{- if not (kindIs "bool" .Values.networkPolicy.allowAnyEgress) -}}
{{- fail (printf "weftplane-agent: networkPolicy.allowAnyEgress must be a boolean (true/false), got %s" (kindOf .Values.networkPolicy.allowAnyEgress)) -}}
{{- end -}}
{{- if not (kindIs "bool" .Values.networkPolicy.autoDetect) -}}
{{- fail (printf "weftplane-agent: networkPolicy.autoDetect must be a boolean (true/false), got %s" (kindOf .Values.networkPolicy.autoDetect)) -}}
{{- end -}}
{{- end -}}

{{/*
Explicit apiserver CIDR(s) as a JSON list of validated CIDRs; empty entries
are dropped and an empty list means "not set" (auto-detect may take over).
apiserverCidrs wins over the legacy singular apiserverCidr.
*/}}
{{- define "weftplane-agent.explicitApiserverCidrs" -}}
{{- $vals := .Values.networkPolicy.apiserverCidrs -}}
{{- if kindIs "invalid" $vals -}}
{{- $vals = list -}}
{{- else if not (kindIs "slice" $vals) -}}
{{- fail (printf "weftplane-agent: networkPolicy.apiserverCidrs must be a list of IPv4/IPv6 CIDRs, got %s" (kindOf $vals)) -}}
{{- end -}}
{{- $collected := list -}}
{{- range $vals -}}
{{- if not (kindIs "invalid" .) -}}
{{- $cidr := trim (toString .) -}}
{{- if $cidr -}}
{{- $collected = append $collected $cidr -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $collected -}}
{{- $legacy := .Values.networkPolicy.apiserverCidr -}}
{{- if not (kindIs "invalid" $legacy) -}}
{{- if not (kindIs "string" $legacy) -}}
{{- fail (printf "weftplane-agent: networkPolicy.apiserverCidr must be an IPv4/IPv6 CIDR string, got %s" (kindOf $legacy)) -}}
{{- end -}}
{{- $s := trim $legacy -}}
{{- if $s -}}
{{- $collected = list $s -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- include "weftplane-agent.validateCIDRs" (dict "cidrs" $collected "allowAnyEgress" .Values.networkPolicy.allowAnyEgress "key" "networkPolicy.apiserverCidrs") -}}
{{- end -}}

{{/*
Apiserver egress CIDRs as a JSON list.
Explicit apiserverCidrs/apiserverCidr ALWAYS win. Otherwise, when
networkPolicy.autoDetect is on, derive one /32 per control-plane node
InternalIP (the post-DNAT destination the CNI sees; /128 for IPv6).
Lookup returns nothing under `helm template`/client dry-run ⇒ empty list,
and the validate helper fails the render with the values to set.
*/}}
{{- define "weftplane-agent.apiserverCidrs" -}}
{{- $explicit := include "weftplane-agent.explicitApiserverCidrs" . | fromJsonArray -}}
{{- if $explicit -}}
{{- toJson $explicit -}}
{{- else if .Values.networkPolicy.autoDetect -}}
{{- $cidrs := list -}}
{{- with (lookup "v1" "Node" "" "") -}}
{{- range (.items | default list) -}}
{{- $labels := default (dict) .metadata.labels -}}
{{- if or (hasKey $labels "node-role.kubernetes.io/control-plane") (hasKey $labels "node-role.kubernetes.io/master") -}}
{{- range (.status.addresses | default list) -}}
{{- if eq .type "InternalIP" -}}
{{- $suffix := ternary "/128" "/32" (contains ":" .address) -}}
{{- $cidrs = append $cidrs (printf "%s%s" .address $suffix) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- include "weftplane-agent.validateCIDRs" (dict "cidrs" (uniq $cidrs) "allowAnyEgress" .Values.networkPolicy.allowAnyEgress "key" "networkPolicy.apiserverCidrs (auto-detected)") -}}
{{- else -}}
[]
{{- end -}}
{{- end -}}

{{/*
Apiserver egress port. An explicit networkPolicy.apiserverPort always wins.
When unset, preserve the 1.0.1 behavior for explicit CIDRs (443 — the
in-cluster Service ClusterIP), and use 6443 for auto-derived CIDRs (node
InternalIP is the post-DNAT destination the CNI sees).
*/}}
{{- define "weftplane-agent.apiserverPort" -}}
{{- if .Values.networkPolicy.apiserverPort -}}
{{- .Values.networkPolicy.apiserverPort -}}
{{- else if (include "weftplane-agent.explicitApiserverCidrs" . | fromJsonArray) -}}
{{- 443 -}}
{{- else -}}
{{- 6443 -}}
{{- end -}}
{{- end -}}

{{/*
Explicit hub CIDR(s) as a JSON list of validated CIDRs; empty entries are
dropped and an empty list means "not set" (auto-detect may take over).
hubCidrs wins over the legacy singular hubCidr.
*/}}
{{- define "weftplane-agent.explicitHubCidrs" -}}
{{- $vals := .Values.networkPolicy.hubCidrs -}}
{{- if kindIs "invalid" $vals -}}
{{- $vals = list -}}
{{- else if not (kindIs "slice" $vals) -}}
{{- fail (printf "weftplane-agent: networkPolicy.hubCidrs must be a list of IPv4/IPv6 CIDRs, got %s" (kindOf $vals)) -}}
{{- end -}}
{{- $collected := list -}}
{{- range $vals -}}
{{- if not (kindIs "invalid" .) -}}
{{- $cidr := trim (toString .) -}}
{{- if $cidr -}}
{{- $collected = append $collected $cidr -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $collected -}}
{{- $legacy := .Values.networkPolicy.hubCidr -}}
{{- if not (kindIs "invalid" $legacy) -}}
{{- if not (kindIs "string" $legacy) -}}
{{- fail (printf "weftplane-agent: networkPolicy.hubCidr must be an IPv4/IPv6 CIDR string, got %s" (kindOf $legacy)) -}}
{{- end -}}
{{- $s := trim $legacy -}}
{{- if $s -}}
{{- $collected = list $s -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- include "weftplane-agent.validateCIDRs" (dict "cidrs" $collected "allowAnyEgress" .Values.networkPolicy.allowAnyEgress "key" "networkPolicy.hubCidrs") -}}
{{- end -}}

{{/*
Hub egress CIDRs as a JSON list.
Explicit hubCidrs/hubCidr ALWAYS win. Otherwise, when autoDetect is on:
  - Core pods found in hub.namespace (label
    app.kubernetes.io/name in {weftplane-core, core}) ⇒ the podCIDR of
    their node(s);
  - no Core pod and hub.endpoint EMPTY (same-cluster default) ⇒ all node
    podCIDRs;
  - no Core pod and hub.endpoint EXPLICIT (remote hub) ⇒ empty list, so
    validate fails and asks for hubCidr/hubCidrs. Falling back to local
    podCIDRs here would silently pin egress to the wrong network.
*/}}
{{- define "weftplane-agent.hubCidrs" -}}
{{- $explicit := include "weftplane-agent.explicitHubCidrs" . | fromJsonArray -}}
{{- if $explicit -}}
{{- toJson $explicit -}}
{{- else if .Values.networkPolicy.autoDetect -}}
{{- $nodeNames := list -}}
{{- with (lookup "v1" "Pod" .Values.hub.namespace "") -}}
{{- range (.items | default list) -}}
{{- $labels := default (dict) .metadata.labels -}}
{{- if has (index $labels "app.kubernetes.io/name" | default "") (list "weftplane-core" "core") -}}
{{- with .spec.nodeName -}}
{{- $nodeNames = append $nodeNames . -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $nodeNames = uniq $nodeNames -}}
{{- $cidrs := list -}}
{{- if or $nodeNames (not .Values.hub.endpoint) -}}
{{- with (lookup "v1" "Node" "" "") -}}
{{- range (.items | default list) -}}
{{- $use := true -}}
{{- if $nodeNames -}}
{{- $use = has .metadata.name $nodeNames -}}
{{- end -}}
{{- if $use -}}
{{- $podCidrs := .spec.podCIDRs | default list -}}
{{- if not $podCidrs -}}
{{- with .spec.podCIDR -}}
{{- $podCidrs = list . -}}
{{- end -}}
{{- end -}}
{{- range $podCidrs -}}
{{- $cidrs = append $cidrs . -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- include "weftplane-agent.validateCIDRs" (dict "cidrs" (uniq $cidrs) "allowAnyEgress" .Values.networkPolicy.allowAnyEgress "key" "networkPolicy.hubCidrs (auto-detected)") -}}
{{- else -}}
[]
{{- end -}}
{{- end -}}

{{/*
Credential StorageClass: explicit credentials.storageClass wins. Otherwise,
when autoDetect is on, pick the default StorageClass (stable annotation,
then the legacy beta one; sorted for determinism). Empty ⇒ validate fails.
*/}}
{{- define "weftplane-agent.storageClass" -}}
{{- if .Values.credentials.storageClass -}}
{{- .Values.credentials.storageClass -}}
{{- else if .Values.networkPolicy.autoDetect -}}
{{- $defaults := list -}}
{{- with (lookup "storage.k8s.io/v1" "StorageClass" "" "") -}}
{{- range (.items | default list) -}}
{{- $annotations := default (dict) .metadata.annotations -}}
{{- $stable := index $annotations "storageclass.kubernetes.io/is-default-class" | default "" -}}
{{- $beta := index $annotations "storageclass.beta.kubernetes.io/is-default-class" | default "" -}}
{{- if or (eq $stable "true") (eq $beta "true") -}}
{{- $defaults = append $defaults .metadata.name -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $defaults -}}
{{- first (sortAlpha $defaults) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
RoleBinding namespaces as a JSON list: explicit entries merged with
namespaces matching managedNamespacePrefix (lookup), deduped, release
namespace excluded (the own-namespace binding covers it).
*/}}
{{- define "weftplane-agent.rolebindingNamespaces" -}}
{{- $explicit := .Values.rolebindingNamespaces | default list -}}
{{- $auto := list -}}
{{- if and .Values.networkPolicy.autoDetect .Values.managedNamespacePrefix -}}
{{- $prefix := .Values.managedNamespacePrefix -}}
{{- with (lookup "v1" "Namespace" "" "") -}}
{{- range (.items | default list) -}}
{{- $name := .metadata.name -}}
{{- if and (hasPrefix $prefix $name) (ne $name $.Release.Namespace) -}}
{{- $auto = append $auto $name -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $out := list -}}
{{- range (concat $explicit $auto | uniq) -}}
{{- $ns := toString . -}}
{{- if and (ne $ns "") (ne $ns $.Release.Namespace) -}}
{{- $out = append $out $ns -}}
{{- end -}}
{{- end -}}
{{- toJson (sortAlpha $out) -}}
{{- end -}}

{{/*
Render-time validation. Collects every value that is both unset explicitly
and not derivable via lookup, then fails once with the full checklist.
`helm template`/client dry-run has no cluster, so lookup is empty there —
explicit values are required in that mode.
*/}}
{{- define "weftplane-agent.validate" -}}
{{- include "weftplane-agent.checkNetworkPolicyTypes" . -}}
{{- $missing := list -}}
{{- if not .Values.cluster.name -}}
{{- $missing = append $missing "cluster.name — the cluster identity the bootstrap token was minted for (POST /v1/clusters)" -}}
{{- end -}}
{{- /*
hub.namespace is only needed by the in-cluster endpoint default (hub.endpoint
empty) and by the Core-pod lookup for auto-detected hub CIDRs. A remote hub
with an explicit endpoint + explicit hubCidr(s) does not need it.
*/ -}}
{{- $hubExplicit := include "weftplane-agent.explicitHubCidrs" . | fromJsonArray -}}
{{- $_ := include "weftplane-agent.explicitApiserverCidrs" . -}}
{{- $hubAuto := and .Values.networkPolicy.autoDetect (not $hubExplicit) (not .Values.networkPolicy.allowAnyEgress) -}}
{{- if and (not .Values.hub.namespace) (or (not .Values.hub.endpoint) $hubAuto) -}}
{{- $missing = append $missing "hub.namespace — namespace Core runs in (needed for the in-cluster endpoint default or hub-CIDR auto-detection; weftplane-system for the umbrella install)" -}}
{{- end -}}
{{- if and (not .Values.hub.ca.secretRef.name) (not .Values.hub.ca.configMapRef.name) -}}
{{- $missing = append $missing "hub.ca.secretRef.name or hub.ca.configMapRef.name — the pinned platform CA source" -}}
{{- end -}}
{{- if not .Values.networkPolicy.allowAnyEgress -}}
{{- $apiserver := include "weftplane-agent.apiserverCidrs" . | fromJsonArray -}}
{{- $hub := include "weftplane-agent.hubCidrs" . | fromJsonArray -}}
{{- if not $apiserver -}}
{{- $missing = append $missing "networkPolicy.apiserverCidr or networkPolicy.apiserverCidrs — control-plane node InternalIP(s) as /32 CIDRs (autoDetect could not read Nodes)" -}}
{{- end -}}
{{- if not $hub -}}
{{- $missing = append $missing "networkPolicy.hubCidr or networkPolicy.hubCidrs — podCIDR of the node(s) running Core pods in hub.namespace (autoDetect could not read Pods/Nodes, or hub.endpoint is explicit = remote hub)" -}}
{{- end -}}
{{- end -}}
{{- $sc := include "weftplane-agent.storageClass" . -}}
{{- if not $sc -}}
{{- $missing = append $missing "credentials.storageClass — a dynamic-provisioner StorageClass for the credential PVC (required explicitly under helm template/offline rendering; live installs auto-detect the cluster default)" -}}
{{- end -}}
{{- if $missing -}}
{{- fail (printf "weftplane-agent: %d required value(s) are unset and could not be auto-detected. Helm lookup returns no cluster data under `helm template`/client dry-run, and the live cluster exposed no matching objects. Set them explicitly:\n  - %s" (len $missing) (join "\n  - " $missing)) -}}
{{- end -}}
{{- end -}}
