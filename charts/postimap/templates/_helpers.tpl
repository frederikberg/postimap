{{/*
Expand the name of the chart.
*/}}
{{- define "postimap.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "postimap.fullname" -}}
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
{{- define "postimap.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "postimap.labels" -}}
helm.sh/chart: {{ include "postimap.chart" . }}
{{ include "postimap.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "postimap.selectorLabels" -}}
app.kubernetes.io/name: {{ include "postimap.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Name of the ServiceAccount to use.
*/}}
{{- define "postimap.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "postimap.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- required "serviceAccount.name: the keeper knows this service by a service account of its own" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the Secret to reference for DB_PASSWORD.
*/}}
{{- define "postimap.secretName" -}}
{{- if .Values.existingSecret }}
{{- .Values.existingSecret }}
{{- else }}
{{- include "postimap.fullname" . }}
{{- end }}
{{- end }}

{{/*
Image tag, falling back to the chart's appVersion.
*/}}
{{- define "postimap.imageTag" -}}
{{- default .Chart.AppVersion .Values.image.tag }}
{{- end }}

{{/*
Port the application actually listens on.

`config.health.port` is the value the app reads, so it wins when set. The
Service port stays independent: it is what clients connect to, and defaults to
the same number only for convenience.
*/}}
{{- define "postimap.healthPort" -}}
{{- dig "health" "port" .Values.service.port .Values.config }}
{{- end }}

{{/*
The pod's spec. The Deployment runs it, and shape.yaml tells the keeper what it looks like: both
come from here, so they cannot differ. A compared field is written the way the API server returns
it (explicit expirationSeconds, strings quoted).
*/}}
{{- define "postimap.podSpec" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
serviceAccountName: {{ include "postimap.serviceAccountName" . }}
automountServiceAccountToken: false
# A Service called postimap would otherwise put POSTIMAP_* variables into the pod.
enableServiceLinks: false
securityContext:
  {{- toYaml .Values.podSecurityContext | nindent 2 }}
containers:
  - name: postimap
    securityContext:
      {{- toYaml .Values.securityContext | nindent 6 }}
    image: "{{ .Values.image.repository }}:{{ include "postimap.imageTag" . }}"
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    ports:
      # Derived from `config.health.port` when set, since that is the
      # port the application binds; otherwise it follows `service.port`.
      - name: http
        containerPort: {{ include "postimap.healthPort" . }}
        protocol: TCP
      - name: recipient
        containerPort: {{ .Values.keeper.recipientPort }}
        protocol: TCP
    env:
      - name: CONFIG_OVERRIDE_PATH
        value: {{ .Values.configOverridePath | quote }}
      - name: DB_PASSWORD
        valueFrom:
          secretKeyRef:
            name: {{ include "postimap.secretName" . }}
            key: {{ .Values.existingSecretKeys.dbPassword }}
      {{- if .Values.databaseTls.caSecret.name }}
      - name: DB_SSL_CA_FILE
        value: /etc/postimap/database-ca/ca.crt
      {{- end }}
      - name: POSTIMAP_KEEPER_GATE
        value: kubernetes
      - name: POSTIMAP_KEEPER_HOST
        value: {{ .Values.keeper.host | quote }}
      - name: POSTIMAP_KEEPER_PORT
        value: {{ .Values.keeper.port | quote }}
      - name: POSTIMAP_KEEPER_TOKEN_FILE
        value: /var/run/secrets/keeper/token
      - name: POSTIMAP_KEEPER_RECIPIENT_PORT
        value: {{ .Values.keeper.recipientPort | quote }}
      {{- with .Values.extraEnv }}
      {{- toYaml . | nindent 6 }}
      {{- end }}
    {{- with .Values.extraEnvFrom }}
    envFrom:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    livenessProbe:
      {{- toYaml .Values.livenessProbe | nindent 6 }}
    startupProbe:
      {{- toYaml .Values.startupProbe | nindent 6 }}
    {{- if .Values.readinessProbe.enabled }}
    readinessProbe:
      httpGet:
        path: {{ .Values.readinessProbe.path }}
        port: http
      initialDelaySeconds: {{ .Values.readinessProbe.initialDelaySeconds }}
      periodSeconds: {{ .Values.readinessProbe.periodSeconds }}
      timeoutSeconds: {{ .Values.readinessProbe.timeoutSeconds }}
      failureThreshold: {{ .Values.readinessProbe.failureThreshold }}
      successThreshold: {{ .Values.readinessProbe.successThreshold }}
    {{- end }}
    resources:
      {{- toYaml .Values.resources | nindent 6 }}
    volumeMounts:
      - name: config-override
        mountPath: {{ .Values.configOverridePath }}
        subPath: config.override.yaml
        readOnly: true
      - name: tmp
        mountPath: /tmp
      - name: keeper-token
        mountPath: /var/run/secrets/keeper
        readOnly: true
      {{- if .Values.databaseTls.caSecret.name }}
      - name: database-ca
        mountPath: /etc/postimap/database-ca
        readOnly: true
      {{- end }}
      {{- with .Values.extraVolumeMounts }}
      {{- toYaml . | nindent 6 }}
      {{- end }}
volumes:
  - name: config-override
    configMap:
      name: {{ include "postimap.fullname" . }}
  - name: tmp
    emptyDir: {}
  # Names this pod to the keeper and is good for nothing else: the API server refuses it.
  - name: keeper-token
    projected:
      sources:
        - serviceAccountToken:
            audience: {{ .Values.keeper.audience }}
            expirationSeconds: 3600
            path: token
  {{- with .Values.databaseTls.caSecret }}
  {{- if .name }}
  - name: database-ca
    secret:
      secretName: {{ .name }}
      # The Secret may hold the CA's private key as well; only the certificate is mounted.
      items:
        - key: {{ .key }}
          path: ca.crt
  {{- end }}
  {{- end }}
  {{- with .Values.extraVolumes }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- with .Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
