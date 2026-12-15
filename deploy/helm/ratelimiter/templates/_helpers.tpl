{{- define "ratelimiter.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "ratelimiter.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "ratelimiter.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "ratelimiter.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ratelimiter.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "ratelimiter.labels" -}}
helm.sh/chart: {{ include "ratelimiter.chart" . }}
{{ include "ratelimiter.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "ratelimiter.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "ratelimiter.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "ratelimiter.redisName" -}}
{{- printf "%s-redis" (include "ratelimiter.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Address of Redis: the bundled one, or redis.addr (required otherwise). */}}
{{- define "ratelimiter.redisAddr" -}}
{{- if .Values.redis.bundled }}
{{- printf "%s:6379" (include "ratelimiter.redisName" .) }}
{{- else }}
{{- required "redis.addr is required when redis.bundled is false" .Values.redis.addr }}
{{- end }}
{{- end }}

{{/* Pods that share the limits, which the local fallback divides by. */}}
{{- define "ratelimiter.replicas" -}}
{{- if .Values.autoscaling.enabled }}
{{- .Values.autoscaling.maxReplicas | int }}
{{- else }}
{{- .Values.replicaCount | int }}
{{- end }}
{{- end }}

{{/* The rules file: content as written, with local_replicas filled in when it
     does not set one. The string is kept verbatim (no fromYaml/toYaml round
     trip), so comments survive and large integers never turn into floats. */}}
{{- define "ratelimiter.rules" -}}
{{- $content := required "rules.content is required unless rules.existingConfigMap is set" .Values.rules.content }}
{{- if regexMatch "(?m)^local_replicas\\s*:" $content }}
{{- $content }}
{{- else }}
{{- printf "local_replicas: %s # set by the Helm chart from the replica count\n%s" (include "ratelimiter.replicas" .) $content }}
{{- end }}
{{- end }}

{{- define "ratelimiter.secretName" -}}
{{- include "ratelimiter.fullname" . }}
{{- end }}

{{- define "ratelimiter.createSecret" -}}
{{- if or (and .Values.adminToken.value (not .Values.adminToken.existingSecret)) (and .Values.redis.password (not .Values.redis.existingSecret)) }}true{{ end }}
{{- end }}

{{/* The limiter pods. The component label keeps the bundled Redis pods,
     which share name/instance, out of the limiter's selectors. */}}
{{- define "ratelimiter.limiterSelectorLabels" -}}
{{ include "ratelimiter.selectorLabels" . }}
app.kubernetes.io/component: limiter
{{- end }}
