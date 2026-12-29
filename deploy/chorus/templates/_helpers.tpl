{{/*
Expand the name of the chart.
*/}}
{{- define "chorus.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "chorus.fullname" -}}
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

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "chorus.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels (metadata only, never selectors)
*/}}
{{- define "chorus.labels" -}}
helm.sh/chart: {{ include "chorus.chart" . }}
{{ include "chorus.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
Common annotations merged with a resource's own annotations (resource wins).
Usage: {{- with (include "chorus.annotations" (list .Values.x.annotations .)) }}
*/}}
{{- define "chorus.annotations" -}}
{{- $local := index . 0 | default dict -}}
{{- $root := index . 1 -}}
{{- $merged := merge (deepCopy $local) ($root.Values.commonAnnotations | default dict) -}}
{{- with $merged -}}
{{- toYaml . -}}
{{- end -}}
{{- end }}

{{/*
Pod-level user labels: podLabels merged over commonLabels (podLabels win).
Emitted alongside the structural selector/component labels in pod templates.
*/}}
{{- define "chorus.podLabels" -}}
{{- $local := index . 0 | default dict -}}
{{- $root := index . 1 -}}
{{- $merged := merge (deepCopy $local) ($root.Values.commonLabels | default dict) -}}
{{- with $merged -}}
{{- toYaml . -}}
{{- end -}}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "chorus.selectorLabels" -}}
app.kubernetes.io/name: {{ include "chorus.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Metrics port. Single source for the app (via CFG_METRICS_PORT), container port
and metrics Service; matches the app default (pkg/config/config.yaml: metrics.port).
*/}}
{{- define "chorus.metricsPort" -}}
9090
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "chorus.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "chorus.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Credentials secret name
*/}}
{{- define "chorus.credentialsSecretName" -}}
{{- if .Values.existingCredentialsSecret }}
{{- .Values.existingCredentialsSecret }}
{{- else }}
{{- printf "%s-credentials" (include "chorus.fullname" .) }}
{{- end }}
{{- end }}

{{/*
Proxy can use a separate Secret or share the Worker's storage credentials.
An empty name leaves the credentials volume unmounted.
*/}}
{{- define "chorus.proxyCredentialsSecretName" -}}
{{- if .Values.existingProxyCredentialsSecret -}}
{{- .Values.existingProxyCredentialsSecret -}}
{{- else if include "chorus.createProxyCredentialsSecret" . -}}
{{- printf "%s-proxy-credentials" (include "chorus.fullname" .) -}}
{{- else if or .Values.existingCredentialsSecret (include "chorus.createCredentialsSecret" .) -}}
{{- include "chorus.credentialsSecretName" . -}}
{{- end -}}
{{- end }}

{{/*
Redis secret name
*/}}
{{- define "chorus.redisSecretName" -}}
{{- if .Values.redis.enabled }}
{{- if .Values.redis.auth.existingSecret }}
{{- .Values.redis.auth.existingSecret }}
{{- else }}
{{- /* Use Bitnami Redis chart's auto-generated secret */}}
{{- printf "%s-redis" .Release.Name }}
{{- end }}
{{- else }}
{{- if .Values.externalRedis.existingSecret }}
{{- .Values.externalRedis.existingSecret }}
{{- else }}
{{- printf "%s-redis-external" (include "chorus.fullname" .) }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Redis secret key
*/}}
{{- define "chorus.redisSecretKey" -}}
{{- if .Values.redis.enabled }}
{{- .Values.redis.auth.existingSecretPasswordKey | default "redis-password" }}
{{- else }}
{{- .Values.externalRedis.existingSecretPasswordKey | default "password" }}
{{- end }}
{{- end }}

{{/*
Redis addresses
*/}}
{{- define "chorus.redisAddresses" -}}
{{- if .Values.redis.enabled }}
{{- printf "%s-redis-master:6379" .Release.Name }}
{{- else }}
{{- join "," .Values.externalRedis.addresses }}
{{- end }}
{{- end }}

{{/*
Check if credentials secret should be created
*/}}
{{- define "chorus.createCredentialsSecret" -}}
{{- if and (not .Values.existingCredentialsSecret) .Values.credentials.storages }}
true
{{- end }}
{{- end }}

{{/*
Create the separate Secret only for a deployed Proxy with inline credentials.
*/}}
{{- define "chorus.createProxyCredentialsSecret" -}}
{{- $credentials := .Values.proxyCredentials | default dict -}}
{{- if and .Values.proxy.enabled (not .Values.existingProxyCredentialsSecret) $credentials.storages }}
true
{{- end }}
{{- end }}

{{/*
Dynamic credentials secret name
*/}}
{{- define "chorus.dynamicCredentialsSecretName" -}}
{{- if .Values.dynamicCredentials.existingSecret }}
{{- .Values.dynamicCredentials.existingSecret }}
{{- else }}
{{- printf "%s-dynamic-credentials" (include "chorus.fullname" .) }}
{{- end }}
{{- end }}

{{/*
Dynamic credentials secret key
*/}}
{{- define "chorus.dynamicCredentialsSecretKey" -}}
{{- .Values.dynamicCredentials.existingSecretKey | default "master-password" }}
{{- end }}

{{/*
Check if dynamic credentials secret should be created
*/}}
{{- define "chorus.createDynamicCredentialsSecret" -}}
{{- if and .Values.dynamicCredentials.enabled (not .Values.dynamicCredentials.existingSecret) .Values.dynamicCredentials.masterPassword }}
true
{{- end }}
{{- end }}

{{/*
Check if redis secret should be created (for external redis with inline password)
*/}}
{{- define "chorus.createRedisSecret" -}}
{{- if and (not .Values.redis.enabled) (not .Values.externalRedis.existingSecret) .Values.externalRedis.password }}
true
{{- end }}
{{- end }}

{{- define "chorus.operatorEnabled" -}}
{{- if (.Values.operator | default dict).enabled }}
true
{{- end }}
{{- end }}

{{/*
Name of the operator's service account. It can read Secrets, so it is never
shared with the other components or replaced by the namespace default.
*/}}
{{- define "chorus.operatorServiceAccountName" -}}
{{- if .Values.operator.serviceAccount.create }}
{{- default (printf "%s-operator" (include "chorus.fullname" .)) .Values.operator.serviceAccount.name }}
{{- else }}
{{- required "operator.serviceAccount.name is required with operator.serviceAccount.create: false" .Values.operator.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
JSON list of the namespaces the operator watches, starting with its own
*/}}
{{- define "chorus.operatorNamespaces" -}}
{{- prepend (.Values.operator.watchNamespaces | default list | compact) .Release.Namespace | uniq | toJson }}
{{- end }}

{{/*
Secret with the storage credentials collected by the operator. The operator
creates it; worker and proxy mount it and read it with a filesystem provider.
*/}}
{{- define "chorus.operatorCredentialsSecretName" -}}
{{- printf "%s-operator-credentials" (include "chorus.fullname" .) }}
{{- end }}

{{- define "chorus.operatorCredentialsProvider" -}}
chorus-operator
{{- end }}

{{- define "chorus.operatorCredentialsPath" -}}
/run/chorus/operator-credentials
{{- end }}

{{- define "chorus.operatorCredentialsVolume" -}}
- name: operator-credentials
  secret:
    secretName: {{ include "chorus.operatorCredentialsSecretName" . }}
    optional: true
{{- end }}

{{/* A subPath mount would not receive Secret updates. */}}
{{- define "chorus.operatorCredentialsVolumeMount" -}}
- name: operator-credentials
  mountPath: {{ include "chorus.operatorCredentialsPath" . }}
  readOnly: true
{{- end }}

{{/*
Worker or proxy config, with the credential provider of the operator if enabled.
Usage: {{ include "chorus.componentConfig" (list "worker" .) }}
*/}}
{{- define "chorus.componentConfig" -}}
{{- $component := index . 0 -}}
{{- $root := index . 1 -}}
{{- $config := (index $root.Values $component).config -}}
{{- if include "chorus.operatorEnabled" $root -}}
{{- $provider := include "chorus.operatorCredentialsProvider" $root -}}
{{- $providers := deepCopy ($config.credentialProviders | default dict) -}}
{{- range $name, $_ := $providers -}}
{{- /* Chorus rejects provider names that differ only in case. */ -}}
{{- if eq (lower $name) $provider -}}
{{- fail (printf "%s.config.credentialProviders.%s: the name %q is reserved for the operator. Rename the provider." $component $name $provider) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $providers $provider (dict "type" "filesystem" "directory" (include "chorus.operatorCredentialsPath" $root)) -}}
{{- $config = set (deepCopy $config) "credentialProviders" $providers -}}
{{- end -}}
{{- toYaml $config -}}
{{- end }}

{{/*
Build storage config for worker (full config including authURL for Swift)
*/}}
{{- define "chorus.workerStorageConfig" -}}
storage:
  {{- if not .Values.proxy.enabled }}
  disableProxy: true
  {{- end }}
  {{- if .Values.storage.main }}
  main: {{ .Values.storage.main | quote }}
  {{- end }}
  {{- if .Values.dynamicCredentials.enabled }}
  dynamicCredentials:
    enabled: true
    disableEncryption: {{ .Values.dynamicCredentials.disableEncryption }}
    pollInterval: {{ .Values.dynamicCredentials.pollInterval }}
  {{- end }}
  {{- if .Values.storage.storages }}
  storages:
    {{- range $name, $storage := .Values.storage.storages }}
    {{ $name }}:
      {{- /* Swift endpoints and S3 credential groups are Proxy settings. */}}
      {{- range $key, $value := $storage }}
      {{- if not (has $key (list "storageURL" "credentialAliases")) }}
      {{ $key }}:{{ if or (kindIs "map" $value) (kindIs "slice" $value) }}{{ $value | toYaml | nindent 8 }}{{ else }} {{ $value | toYaml | nindent 8 | trim }}{{ end }}
      {{- end }}
      {{- end }}
    {{- end }}
  {{- end }}
{{- end }}

{{/*
Build storage config for proxy (uses storageURL for Swift, excludes authURL and worker-only fields)
*/}}
{{- define "chorus.proxyStorageConfig" -}}
storage:
  {{- if .Values.storage.main }}
  main: {{ .Values.storage.main | quote }}
  {{- end }}
  {{- if .Values.dynamicCredentials.enabled }}
  dynamicCredentials:
    enabled: true
    disableEncryption: {{ .Values.dynamicCredentials.disableEncryption }}
    pollInterval: {{ .Values.dynamicCredentials.pollInterval }}
  {{- end }}
  {{- if .Values.storage.storages }}
  storages:
    {{- range $name, $storage := .Values.storage.storages }}
    {{ $name }}:
      {{- $isSwift := eq (toString (index $storage "type")) "SWIFT" }}
      {{- range $key, $value := $storage }}
      {{- /* For Swift: use storageURL, skip authURL and Keystone fields */}}
      {{- if $isSwift }}
        {{- if not (or (eq $key "authURL") (eq $key "storageEndpointName") (eq $key "storageEndpointType") (eq $key "region")) }}
      {{ $key }}:{{ if or (kindIs "map" $value) (kindIs "slice" $value) }}{{ $value | toYaml | nindent 8 }}{{ else }} {{ $value | toYaml | nindent 8 | trim }}{{ end }}
        {{- end }}
      {{- else }}
        {{- /* For S3: copy all fields except storageURL */}}
        {{- if ne $key "storageURL" }}
      {{ $key }}:{{ if or (kindIs "map" $value) (kindIs "slice" $value) }}{{ $value | toYaml | nindent 8 }}{{ else }} {{ $value | toYaml | nindent 8 | trim }}{{ end }}
        {{- end }}
      {{- end }}
      {{- end }}
    {{- end }}
  {{- end }}
{{- end }}

{{/*
Merge node selector with global
*/}}
{{- define "chorus.nodeSelector" -}}
{{- $local := index . 0 }}
{{- $global := index . 1 }}
{{- $merged := merge ($local | default dict) ($global | default dict) }}
{{- if $merged }}
{{- toYaml $merged }}
{{- end }}
{{- end }}

{{/*
Merge tolerations with global
*/}}
{{- define "chorus.tolerations" -}}
{{- $local := index . 0 }}
{{- $global := index . 1 }}
{{- $merged := concat ($local | default list) ($global | default list) }}
{{- if $merged }}
{{- toYaml $merged }}
{{- end }}
{{- end }}

{{/*
Merge affinity with global
*/}}
{{- define "chorus.affinity" -}}
{{- $local := index . 0 }}
{{- $global := index . 1 }}
{{- $merged := merge ($local | default dict) ($global | default dict) }}
{{- if $merged }}
{{- toYaml $merged }}
{{- end }}
{{- end }}
