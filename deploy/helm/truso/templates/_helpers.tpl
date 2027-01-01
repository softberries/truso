{{/*
The name of the release's objects. At most 40 characters, which leaves room
for the suffixes that the StatefulSet and its pods add. A Service's name has no
dots, and starts with a letter ("truso.validate").
*/}}
{{- define "truso.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | replace "." "-" | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | replace "." "-" | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Labels that select the pods of a component: list <root> <component>. */}}
{{- define "truso.selectorLabels" -}}
{{- $root := index . 0 -}}
app.kubernetes.io/name: {{ $root.Chart.Name }}
app.kubernetes.io/instance: {{ $root.Release.Name | quote }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{/* All labels of an object of a component: list <root> <component>. */}}
{{- define "truso.labels" -}}
{{- $root := index . 0 -}}
{{ include "truso.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ $root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" $root.Chart.Name $root.Chart.Version | replace "+" "_" }}
{{- end -}}

{{/* The environment that names the storage, for nodes and gateway. */}}
{{- define "truso.storageEnv" -}}
- name: TRUSO_STORAGE
  value: {{ .Values.storage.kind | quote }}
{{- if eq .Values.storage.kind "kafka" }}
- name: TRUSO_KAFKA_BOOTSTRAP
  value: {{ .Values.storage.kafka.bootstrap | quote }}
{{- else }}
- name: TRUSO_POSTGRES_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.storage.postgres.existingSecret | quote }}
      key: {{ .Values.storage.postgres.urlKey | quote }}
{{- with .Values.storage.postgres.schema }}
- name: TRUSO_POSTGRES_SCHEMA
  value: {{ . | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/* Fails with the name of the first required value that is missing. */}}
{{- define "truso.validate" -}}
{{- $v := .Values -}}
{{- if not (regexMatch "^[a-z]" .Release.Name) }}{{ fail "the release name must start with a letter: the names of Services do" }}{{ end -}}
{{- if not $v.storage.kind }}{{ fail "storage.kind is required: kafka or postgres" }}{{ end -}}
{{- if and (eq $v.storage.kind "kafka") (not $v.storage.kafka.bootstrap) }}{{ fail "storage.kafka.bootstrap is required with storage.kind=kafka: host:port[,host:port...]" }}{{ end -}}
{{- if and (eq $v.storage.kind "postgres") (not $v.storage.postgres.existingSecret) }}{{ fail "storage.postgres.existingSecret is required with storage.kind=postgres: the name of a Secret that holds the connection URL" }}{{ end -}}
{{- if and (eq $v.storage.kind "postgres") $v.node.livenessTimeoutMs (le (mul $v.node.minReadySeconds 1000) (int64 $v.node.livenessTimeoutMs)) }}{{ fail "node.minReadySeconds must be longer than node.livenessTimeoutMs with storage.kind=postgres: a node that cannot reach the database exits only after that, and the rollout would go on to the next" }}{{ end -}}
{{- if not $v.node.partitions }}{{ fail "node.partitions is required: the partition count of the agent type, fixed once it is set up" }}{{ end -}}
{{- if not $v.image.repository }}{{ fail "image.repository is required: the image with your node binary and the truso CLI" }}{{ end -}}
{{- if not $v.image.tag }}{{ fail "image.tag is required" }}{{ end -}}
{{- if not $v.node.command }}{{ fail "node.command is required: the node binary in the image" }}{{ end -}}
{{- if $v.gateway.enabled -}}
{{- if not $v.gateway.types }}{{ fail "gateway.types is required: the agent types to serve (or set gateway.enabled=false)" }}{{ end -}}
{{- if not $v.gateway.tokens.existingSecret }}{{ fail "gateway.tokens.existingSecret is required: the name of a Secret that holds the tokens file (or set gateway.enabled=false)" }}{{ end -}}
{{- end -}}
{{- /* Not in the schema, whose message would quote what was pasted. */ -}}
{{- range $name, $secret := dict "storage.postgres.existingSecret" $v.storage.postgres.existingSecret "gateway.tokens.existingSecret" $v.gateway.tokens.existingSecret -}}
{{- if and $secret (not (regexMatch "^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$" $secret)) }}{{ fail (printf "%s must be the name of a Secret, not what the Secret holds" $name) }}{{ end -}}
{{- end -}}
{{- $set := dict "TRUSO_STORAGE" "storage.kind" "TRUSO_KAFKA_BOOTSTRAP" "storage.kafka.bootstrap" "TRUSO_POSTGRES_URL" "storage.postgres.existingSecret" "TRUSO_POSTGRES_SCHEMA" "storage.postgres.schema" "TRUSO_PARTITIONS" "node.partitions" "TRUSO_AGENT_NAME" "node.agentName" "TRUSO_LIVENESS_TIMEOUT_MS" "node.livenessTimeoutMs" "TRUSO_STATE_DIR" "node.persistence" -}}
{{- range $list, $env := dict "node.env" $v.node.env "gateway.env" $v.gateway.env -}}
{{- range $env -}}
{{- if hasKey $set .name }}{{ fail (printf "%s must not set %s: use %s" $list .name (get $set .name)) }}{{ end -}}
{{- if and (regexMatch "(?i)_(KEY|TOKEN|PASSWORD)$" .name) .value }}{{ fail (printf "%s must not hold the value of %s: take it from a Secret with valueFrom" $list .name) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end -}}
