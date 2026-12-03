{{- define "weftplane-fleet.name" -}}
{{- default "weftplane-fleet" .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "weftplane-fleet.labels" -}}
app.kubernetes.io/name: {{ include "weftplane-fleet.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
