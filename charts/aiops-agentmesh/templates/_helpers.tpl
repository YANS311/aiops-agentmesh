{{/*
Expand the name of the chart.
*/}}
{{- define "aiops-agentmesh.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "aiops-agentmesh.fullname" -}}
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
{{- define "aiops-agentmesh.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "aiops-agentmesh.labels" -}}
helm.sh/chart: {{ include "aiops-agentmesh.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
{{- end }}

{{/*
Component selector labels (expects dict "root" . "component" "backend-api")
*/}}
{{- define "aiops-agentmesh.selectorLabels" -}}
app.kubernetes.io/name: {{ include "aiops-agentmesh.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{/*
Backend image reference
*/}}
{{- define "aiops-agentmesh.backendImage" -}}
{{- $tag := default .Chart.AppVersion .Values.image.backend.tag -}}
{{- printf "%s:%s" .Values.image.backend.repository $tag -}}
{{- end }}

{{/*
Frontend image reference
*/}}
{{- define "aiops-agentmesh.frontendImage" -}}
{{- $tag := default .Chart.AppVersion .Values.image.frontend.tag -}}
{{- printf "%s:%s" .Values.image.frontend.repository $tag -}}
{{- end }}

{{/*
ConfigMap name
*/}}
{{- define "aiops-agentmesh.configMapName" -}}
{{- printf "%s-config" (include "aiops-agentmesh.fullname" .) -}}
{{- end }}

{{/*
ServiceAccount name
*/}}
{{- define "aiops-agentmesh.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "aiops-agentmesh.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end }}

{{/*
Secret name (prefers externally managed Secret)
*/}}
{{- define "aiops-agentmesh.secretName" -}}
{{- if .Values.secrets.existingSecret -}}
{{- .Values.secrets.existingSecret -}}
{{- else -}}
{{- printf "%s-secrets" (include "aiops-agentmesh.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
Secret name used by pre-install/pre-upgrade Migration Job Hook:
- Prefers dedicated `secrets.migrationExistingSecret` (DDL/runtime privilege separation).
- Falls back to `secrets.existingSecret` when provided.
- Otherwise references the pre-install hook Secret (<fullname>-migration-secret, hook-weight -10)
  so DATABASE_URL is never exposed as plaintext in the Job Pod spec.
*/}}
{{- define "aiops-agentmesh.migrationSecretName" -}}
{{- if .Values.secrets.migrationExistingSecret -}}
{{- .Values.secrets.migrationExistingSecret -}}
{{- else if .Values.secrets.existingSecret -}}
{{- .Values.secrets.existingSecret -}}
{{- else -}}
{{- printf "%s-migration-secret" (include "aiops-agentmesh.fullname" .) -}}
{{- end -}}
{{- end }}

{{/*
Fail-Closed deployment & security configuration validator (SRE-01 & NET-01).
*/}}
{{- define "aiops-agentmesh.validateRequiredConfig" -}}
{{- if ne (.Values.backendApi.service.type | default "ClusterIP") "ClusterIP" -}}
{{- fail "NET-01 SECURITY GATE: backendApi.service.type must remain ClusterIP so internal /metrics cannot be bypassed via NodePort or LoadBalancer." -}}
{{- end -}}
{{- if and (not .Values.secrets.existingSecret) (or (not .Values.secrets.databaseUrl) (not .Values.secrets.redisUrl)) -}}
{{- fail "SRE-01 CONFIG GATE: Database/Redis secret configuration missing. Set 'secrets.existingSecret' (recommended) or pass both 'secrets.databaseUrl' and 'secrets.redisUrl'. Refusing to render silent empty DATABASE_URL." -}}
{{- end -}}
{{- end }}
