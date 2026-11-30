{{- define "temporal-dlq-redriver.labels" -}}
app.kubernetes.io/name: temporal-dlq-redriver
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
