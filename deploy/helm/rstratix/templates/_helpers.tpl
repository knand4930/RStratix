{{- define "rstratix.fullname" -}}{{ .Release.Name }}-rstratix{{- end -}}
{{- define "rstratix.labels" -}}
app.kubernetes.io/name: rstratix
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}
{{- define "rstratix.selector" -}}
app.kubernetes.io/name: rstratix
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
