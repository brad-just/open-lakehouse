{{/* Kubernetes name of a stream: StreamSpec.job_name. */}}
{{- define "stream-jobs.name" -}}{{ . | replace "_" "-" }}{{- end -}}

{{/* A stream's directory as ConfigMap data. */}}
{{- define "stream-jobs.data" -}}
{{- range $file, $content := . }}
{{ $file }}: |
{{ $content | trim | indent 2 }}
{{- end }}
{{- end -}}

{{/* Kafka and registry settings from one Secret with the keys of the streaming contract (docs/contracts.md). */}}
{{- define "stream-jobs.streamingEnv" -}}
{{- $secret := . -}}
{{- range $variable, $key := dict "KAFKA_BOOTSTRAP_SERVERS" "bootstrap-servers" "KAFKA_SECURITY_PROTOCOL" "security-protocol" "KAFKA_SASL_MECHANISM" "sasl-mechanism" "KAFKA_USERNAME" "username" "KAFKA_PASSWORD" "password" "SCHEMA_REGISTRY_URL" "registry-url" }}
- {name: {{ $variable }}, valueFrom: {secretKeyRef: {name: {{ $secret }}, key: {{ $key }}}}}
{{- end }}
{{- end -}}
