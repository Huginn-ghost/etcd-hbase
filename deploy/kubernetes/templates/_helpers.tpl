{{- define "etcd-hbase.fullname" -}}
{{- printf "%s-etcd-hbase" .Release.Name | trunc 48 | trimSuffix "-" -}}
{{- end -}}

{{- define "etcd-hbase.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "etcd-hbase.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "etcd-hbase.validate" -}}
{{- $termination := .Values.termination -}}
{{- $totalShutdownBudget := add (int $termination.loadBalancerRemovalWindowSeconds) (int $termination.applicationCloseBudgetSeconds) -}}
{{- if ge $totalShutdownBudget (int $termination.gracePeriodSeconds) -}}
{{- fail "termination.gracePeriodSeconds must exceed loadBalancerRemovalWindowSeconds plus applicationCloseBudgetSeconds" -}}
{{- end -}}
{{- if lt (mul (int $termination.applicationCloseBudgetSeconds) 1000) (int .Values.runtimeValidation.shutdownTimeoutMs) -}}
{{- fail "termination.applicationCloseBudgetSeconds must cover runtimeValidation.shutdownTimeoutMs" -}}
{{- end -}}
{{- if ne (int .Values.listener.port) (int .Values.runtimeValidation.listenerPort) -}}
{{- fail "listener.port must match runtimeValidation.listenerPort from the verified runtime configuration" -}}
{{- end -}}
{{- if ne (int .Values.networkPolicy.internalTransferPort) (int .Values.runtimeValidation.internalTransferPort) -}}
{{- fail "networkPolicy.internalTransferPort must match runtimeValidation.internalTransferPort from the verified runtime configuration" -}}
{{- end -}}
{{- if eq (int .Values.listener.port) (int .Values.networkPolicy.internalTransferPort) -}}
{{- fail "listener.port and networkPolicy.internalTransferPort must be distinct" -}}
{{- end -}}
{{- if eq .Values.runtimeValidation.tlsCertificateKey .Values.runtimeValidation.tlsPrivateKeyKey -}}
{{- fail "runtimeValidation TLS certificate and private-key Secret keys must differ" -}}
{{- end -}}
{{- $tlsSecretName := .Values.runtimeValidation.tlsSecretName -}}
{{- $tlsCertificateKey := .Values.runtimeValidation.tlsCertificateKey -}}
{{- $tlsPrivateKeyKey := .Values.runtimeValidation.tlsPrivateKeyKey -}}
{{- $tlsSecretHasKeyPair := false -}}
{{- range $secretVolume := .Values.secretVolumes -}}
  {{- if eq $secretVolume.secretName $tlsSecretName -}}
    {{- $hasCertificate := false -}}
    {{- $hasPrivateKey := false -}}
    {{- range $secretItem := $secretVolume.items -}}
      {{- if eq $secretItem.key $tlsCertificateKey -}}
        {{- $hasCertificate = true -}}
      {{- end -}}
      {{- if eq $secretItem.key $tlsPrivateKeyKey -}}
        {{- $hasPrivateKey = true -}}
      {{- end -}}
    {{- end -}}
    {{- if and $hasCertificate $hasPrivateKey -}}
      {{- $tlsSecretHasKeyPair = true -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if not $tlsSecretHasKeyPair -}}
{{- fail "runtimeValidation TLS Secret name and keys must match a single secretVolumes entry" -}}
{{- end -}}
{{- $ownerIdentityEnabled := false -}}
{{- with .Values.ownerIdentity -}}
  {{- $ownerIdentityEnabled = .enabled -}}
  {{- if .enabled -}}
    {{- if or (eq .csi.driver "") (eq (len .csi.volumeAttributes) 0) -}}
      {{- fail "ownerIdentity requires a configured per-Pod CSI driver and volume attributes" -}}
    {{- end -}}
    {{- if or (not (hasPrefix "/" .mountPath)) (not (hasPrefix "/" .issuer.mountPath))
        (hasPrefix .mountPath .issuer.mountPath) (hasPrefix .issuer.mountPath .mountPath) -}}
      {{- fail "ownerIdentity mount paths must be distinct absolute paths" -}}
    {{- end -}}
    {{- if or (eq .issuer.configMapName "") (eq .issuer.publicKeyKey "") -}}
      {{- fail "ownerIdentity requires an administrator-managed issuer public-key ConfigMap" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if $ownerIdentityEnabled -}}
  {{- range .Values.secretVolumes -}}
    {{- if or (eq .name "owner-credentials") (eq .name "owner-issuer") -}}
      {{- fail "ownerIdentity volume names are reserved" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- if ne $ownerIdentityEnabled (eq .Values.runtimeValidation.ownerIdentityMode "dynamic") -}}
{{- fail "runtimeValidation.ownerIdentityMode must match ownerIdentity.enabled" -}}
{{- end -}}
{{- $maxSurge := trimSuffix "%" (printf "%v" .Values.rollout.maxSurge) -}}
{{- $maxUnavailable := trimSuffix "%" (printf "%v" .Values.rollout.maxUnavailable) -}}
{{- if and (eq (int $maxSurge) 0) (eq (int $maxUnavailable) 0) -}}
{{- fail "rollout.maxSurge and rollout.maxUnavailable cannot both be zero" -}}
{{- end -}}
{{- end -}}
