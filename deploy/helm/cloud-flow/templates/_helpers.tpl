{{- define "cloud-flow.name" -}}
{{- .Release.Name | trunc 48 | trimSuffix "-" -}}
{{- end -}}
{{- define "cloud-flow.selector" -}}
app.kubernetes.io/name: cloud-flow
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}
