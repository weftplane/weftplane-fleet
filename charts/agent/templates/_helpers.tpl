{{- define "weftplane-agent.name" -}}
{{- default "weftplane-agent" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-agent.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-agent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
