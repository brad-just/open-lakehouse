{{/* Stable generated secret value: reuse the existing Secret's key if present, else random. */}}
{{- define "lakehouse.stableSecret" -}}
{{- $existing := lookup "v1" "Secret" .ns .secret -}}
{{- if and $existing (hasKey $existing.data .key) -}}
{{- index $existing.data .key | b64dec -}}
{{- else -}}
{{- randAlphaNum 32 -}}
{{- end -}}
{{- end -}}

{{- define "lakehouse.pgHost" -}}
{{- if eq .Values.postgres.backend "in-cluster" -}}
lakehouse-pg-rw.{{ .Release.Namespace }}.svc.cluster.local
{{- else -}}
{{ required "postgres.host is required for external postgres backends" .Values.postgres.host }}
{{- end -}}
{{- end -}}

{{/* Role/user and database names for a consumer. */}}
{{- define "lakehouse.dbName" -}}{{ . | replace "-" "_" }}_db{{- end -}}
{{- define "lakehouse.dbUser" -}}{{ . | replace "-" "_" }}{{- end -}}
