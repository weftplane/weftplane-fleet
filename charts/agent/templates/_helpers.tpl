{{- define "weftplane-agent.name" -}}
{{- default "weftplane-agent" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-agent.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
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

{{/* Explicit apiserver CIDR(s) as a JSON list; empty list when unset. */}}
{{- define "weftplane-agent.explicitApiserverCidrs" -}}
{{- if .Values.networkPolicy.apiserverCidrs -}}
{{- toJson .Values.networkPolicy.apiserverCidrs -}}
{{- else if .Values.networkPolicy.apiserverCidr -}}
{{- toJson (list .Values.networkPolicy.apiserverCidr) -}}
{{- else -}}
[]
{{- end -}}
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
{{- toJson (uniq $cidrs) -}}
{{- else -}}
[]
{{- end -}}
{{- end -}}

{{/* Explicit hub CIDR(s) as a JSON list; empty list when unset. */}}
{{- define "weftplane-agent.explicitHubCidrs" -}}
{{- if .Values.networkPolicy.hubCidrs -}}
{{- toJson .Values.networkPolicy.hubCidrs -}}
{{- else if .Values.networkPolicy.hubCidr -}}
{{- toJson (list .Values.networkPolicy.hubCidr) -}}
{{- else -}}
[]
{{- end -}}
{{- end -}}

{{/*
Hub egress CIDRs as a JSON list.
Explicit hubCidrs/hubCidr ALWAYS win. Otherwise, when autoDetect is on,
use the podCIDR of the node(s) running Core pods (label
app.kubernetes.io/name=weftplane-core) in hub.namespace; if no Core pod is
found, all node podCIDRs. Same-cluster topology only — a remote hub lives
in a different cluster, so set hubCidr explicitly there.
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
{{- if eq (index $labels "app.kubernetes.io/name" | default "") "weftplane-core" -}}
{{- with .spec.nodeName -}}
{{- $nodeNames = append $nodeNames . -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $nodeNames = uniq $nodeNames -}}
{{- $cidrs := list -}}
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
{{- toJson (uniq $cidrs) -}}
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
{{- $missing := list -}}
{{- if not .Values.cluster.name -}}
{{- $missing = append $missing "cluster.name — the cluster identity the bootstrap token was minted for (POST /v1/clusters)" -}}
{{- end -}}
{{- if not .Values.hub.namespace -}}
{{- $missing = append $missing "hub.namespace — namespace Core runs in (weftplane-system for the umbrella install)" -}}
{{- end -}}
{{- if and (not .Values.hub.ca.secretRef.name) (not .Values.hub.ca.configMapRef.name) -}}
{{- $missing = append $missing "hub.ca.secretRef.name or hub.ca.configMapRef.name — the pinned platform CA source" -}}
{{- end -}}
{{- if not .Values.networkPolicy.allowAnyEgress -}}
{{- $apiserver := include "weftplane-agent.apiserverCidrs" . | fromJsonArray -}}
{{- if not $apiserver -}}
{{- $missing = append $missing "networkPolicy.apiserverCidr or networkPolicy.apiserverCidrs — control-plane node InternalIP(s) as /32 CIDRs (autoDetect could not read Nodes)" -}}
{{- end -}}
{{- $hub := include "weftplane-agent.hubCidrs" . | fromJsonArray -}}
{{- if not $hub -}}
{{- $missing = append $missing "networkPolicy.hubCidr or networkPolicy.hubCidrs — podCIDR of the node(s) running weftplane-core in hub.namespace (autoDetect could not read Pods/Nodes)" -}}
{{- end -}}
{{- end -}}
{{- $sc := include "weftplane-agent.storageClass" . -}}
{{- if not $sc -}}
{{- $missing = append $missing "credentials.storageClass — a dynamic-provisioner StorageClass for the credential PVC (autoDetect found no default StorageClass)" -}}
{{- end -}}
{{- if $missing -}}
{{- fail (printf "weftplane-agent: %d required value(s) are unset and could not be auto-detected. Helm lookup returns no cluster data under `helm template`/client dry-run, and the live cluster exposed no matching objects. Set them explicitly:\n  - %s" (len $missing) (join "\n  - " $missing)) -}}
{{- end -}}
{{- end -}}
