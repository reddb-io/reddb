{{/*
Expand the name of the chart.
*/}}
{{- define "reddb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Fully qualified app name.
*/}}
{{- define "reddb.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "reddb.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels.
*/}}
{{- define "reddb.labels" -}}
helm.sh/chart: {{ include "reddb.chart" . }}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: reddb
{{- end -}}

{{- define "reddb.selectorLabels" -}}
app.kubernetes.io/name: {{ include "reddb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
Component-specific names.
*/}}
{{- define "reddb.primary.fullname" -}}
{{- printf "%s-primary" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.primary.headless" -}}
{{- printf "%s-headless" (include "reddb.primary.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.replica.fullname" -}}
{{- printf "%s-replica" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.replica.headless" -}}
{{- printf "%s-headless" (include "reddb.replica.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.cluster.fullname" -}}
{{- printf "%s-cluster" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.cluster.headless" -}}
{{- printf "%s-headless" (include "reddb.cluster.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.witness.fullname" -}}
{{- printf "%s-witness" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.witness.headless" -}}
{{- printf "%s-headless" (include "reddb.witness.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.router.fullname" -}}
{{- printf "%s-router" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "reddb.primary.selectorLabels" -}}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/component: primary
{{- end -}}

{{- define "reddb.replica.selectorLabels" -}}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/component: replica
{{- end -}}

{{- define "reddb.cluster.selectorLabels" -}}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/component: cluster
{{- end -}}

{{- define "reddb.witness.selectorLabels" -}}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/component: witness
{{- end -}}

{{- define "reddb.router.selectorLabels" -}}
{{ include "reddb.selectorLabels" . }}
app.kubernetes.io/component: router
{{- end -}}

{{/*
ServiceAccount name.
*/}}
{{- define "reddb.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "reddb.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
Image reference.
*/}}
{{- define "reddb.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{- define "reddb.witness.image" -}}
{{- $repo := default .Values.image.repository (dig "witness" "image" "repository" "" .Values.cluster) -}}
{{- $tag := default (default .Chart.AppVersion .Values.image.tag) (dig "witness" "image" "tag" "" .Values.cluster) -}}
{{- printf "%s:%s" $repo $tag -}}
{{- end -}}

{{/*
Resolve the auth password.
An explicit `auth.password` always wins; otherwise reuse an existing cluster
Secret on upgrade or generate a 32-character random password on first install.
*/}}
{{- define "reddb.authPassword" -}}
{{- if .Values.auth.password -}}
{{- .Values.auth.password -}}
{{- else -}}
{{- $name := printf "%s-auth" (include "reddb.fullname" .) -}}
{{- $existing := (lookup "v1" "Secret" .Release.Namespace $name) -}}
{{- if and $existing $existing.data (index $existing.data "password") -}}
{{- index $existing.data "password" | b64dec -}}
{{- else -}}
{{- randAlphaNum 32 -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "reddb.authSecretName" -}}
{{- if .Values.auth.existingSecret -}}
{{- .Values.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-auth" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
Supervisor shared secret helpers (REDDB_SUPERVISOR_SHARED_SECRET).
Used in `cluster` and `primary-replica` modes to authenticate internal
cluster/replication supervisor RPCs (B-97).
*/}}
{{- define "reddb.supervisorSecretEnabled" -}}
{{- if or (eq .Values.mode "cluster") (eq .Values.mode "primary-replica") .Values.router.enabled -}}
{{- if or .Values.supervisor.sharedSecret.existingSecret .Values.supervisor.sharedSecret.value .Values.supervisor.sharedSecret.autoGenerate -}}
true
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "reddb.supervisorSecretName" -}}
{{- if .Values.supervisor.sharedSecret.existingSecret -}}
{{- .Values.supervisor.sharedSecret.existingSecret -}}
{{- else -}}
{{- printf "%s-supervisor" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "reddb.supervisorSecretKey" -}}
{{- default "shared-secret" .Values.supervisor.sharedSecret.existingSecretKey -}}
{{- end -}}

{{- define "reddb.supervisorSecretValue" -}}
{{- if .Values.supervisor.sharedSecret.value -}}
{{- .Values.supervisor.sharedSecret.value -}}
{{- else -}}
{{- $name := include "reddb.supervisorSecretName" . -}}
{{- $key := include "reddb.supervisorSecretKey" . -}}
{{- $existing := (lookup "v1" "Secret" .Release.Namespace $name) -}}
{{- if and $existing $existing.data (index $existing.data $key) -}}
{{- index $existing.data $key | b64dec -}}
{{- else -}}
{{- randAlphaNum 32 -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "reddb.supervisorSecretEnv" -}}
{{- if include "reddb.supervisorSecretEnabled" . }}
- name: REDDB_SUPERVISOR_SHARED_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ include "reddb.supervisorSecretName" . }}
      key: {{ include "reddb.supervisorSecretKey" . }}
{{- end }}
{{- end -}}

{{/*
Vault certificate secret helpers.
*/}}
{{- define "reddb.vaultCertSecretName" -}}
{{- if .Values.auth.vault.certificate.existingSecret -}}
{{- .Values.auth.vault.certificate.existingSecret -}}
{{- else -}}
{{- include "reddb.authSecretName" . -}}
{{- end -}}
{{- end -}}

{{- define "reddb.vaultCertSecretKey" -}}
{{- default "certificate" .Values.auth.vault.certificate.existingSecretKey -}}
{{- end -}}

{{- define "reddb.vaultCertConfigured" -}}
{{- if and .Values.auth.vault.enabled (or .Values.auth.vault.certificate.value .Values.auth.vault.certificate.existingSecret) -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when something may supply the vault key. extraEnvFrom counts because its
contents are unknown at render time; the pod still fails closed without a key.
*/}}
{{- define "reddb.vaultKeyConfigured" -}}
{{- $found := or (dig "vaultPassphrase" "existingSecret" "" .Values.auth) (include "reddb.vaultCertConfigured" .) .Values.config.extraEnvFrom -}}
{{- range .Values.config.extraEnv -}}
{{- if regexMatch "^REDDB_(VAULT_PASSPHRASE|BOOTSTRAP_CERT_OUT|CERTIFICATE)" .name -}}
{{- $found = true -}}
{{- end -}}
{{- end -}}
{{- range .Values.config.extraArgs -}}
{{- if hasPrefix "--bootstrap-cert-out" (toString .) -}}
{{- $found = true -}}
{{- end -}}
{{- end -}}
{{- if $found -}}
true
{{- end -}}
{{- end -}}

{{- define "reddb.vaultPassphraseEnv" -}}
{{- if and .Values.auth.enabled (dig "vaultPassphrase" "existingSecret" "" .Values.auth) }}
- name: REDDB_VAULT_PASSPHRASE
  valueFrom:
    secretKeyRef:
      name: {{ dig "vaultPassphrase" "existingSecret" "" .Values.auth }}
      key: {{ dig "vaultPassphrase" "existingSecretKey" "vault-passphrase" .Values.auth }}
{{- end }}
{{- end -}}

{{- define "reddb.replicationSecretName" -}}
{{- if dig "credentials" "existingSecret" "" .Values.replication -}}
{{- .Values.replication.credentials.existingSecret -}}
{{- else -}}
{{- printf "%s-replication" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "reddb.configFileEnabled" -}}
{{- if .Values.config.file.enabled -}}
true
{{- end -}}
{{- end -}}

{{- define "reddb.configMapName" -}}
{{- if .Values.config.file.existingConfigMap -}}
{{- .Values.config.file.existingConfigMap -}}
{{- else -}}
{{- printf "%s-config" (include "reddb.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "reddb.normalizeStorageMode" -}}
{{- regexReplaceAll "[^A-Za-z0-9]" (toString .) "" | lower -}}
{{- end -}}

{{/*
Validate the deployment mode and fail-closed security contracts.
*/}}
{{- define "reddb.validateMode" -}}
{{- if not (has .Values.mode (list "standalone" "serverless" "primary-replica" "cluster")) -}}
{{- fail (printf "values.mode must be 'standalone', 'serverless', 'primary-replica', or 'cluster' (got %q)" .Values.mode) -}}
{{- end -}}
{{- if or (hasKey .Values.replica.persistence "existingClaim") (hasKey .Values.cluster.persistence "existingClaim") -}}
{{- fail "Only primary.persistence.existingClaim is supported. Replicas and cluster members need separate claims." -}}
{{- end -}}
{{- $persistence := .Values.primary.persistence -}}
{{- if $persistence.existingClaim -}}
{{- if ne .Values.mode "standalone" -}}
{{- fail "primary.persistence.existingClaim requires mode=standalone" -}}
{{- end -}}
{{- if not $persistence.enabled -}}
{{- fail "primary.persistence.existingClaim requires primary.persistence.enabled=true" -}}
{{- end -}}
{{- if or $persistence.storageClass $persistence.annotations (ne $persistence.size "10Gi") (not (deepEqual $persistence.accessModes (list "ReadWriteOnce"))) -}}
{{- fail "primary.persistence.existingClaim requires the defaults for storageClass, annotations, size and accessModes. Configure the existing PVC separately." -}}
{{- end -}}
{{- end -}}
{{- if and .Values.config.file.enabled (not .Values.config.file.existingConfigMap) (empty .Values.config.file.inline) -}}
{{- fail "config.file.enabled=true requires config.file.existingConfigMap or non-empty config.file.inline" -}}
{{- end -}}
{{- if and (eq .Values.mode "cluster") .Values.auth.enabled -}}
{{- fail "mode=cluster needs auth.enabled=false. auth.enabled chart-managed bootstrap is not supported in mode=cluster: a symmetric member cannot prove it is the reserved global system range owner (ADR 0058), so the runtime fails closed on a cluster-shaped credentialled boot. This gate keeps the chart fail-closed in lockstep with the runtime until the reserved-range owner path lands (PRD #1227). Run a no-auth/dev cluster, or bootstrap auth on a non-cluster topology. See charts/reddb/README.md (Cluster) and docs/deployment/first-boot.md (Cluster Bootstrap Authority)." -}}
{{- end -}}
{{- $hasSupervisorSecret := or .Values.supervisor.sharedSecret.existingSecret .Values.supervisor.sharedSecret.value .Values.supervisor.sharedSecret.autoGenerate -}}
{{- if and (eq .Values.mode "cluster") .Values.supervisor.sharedSecret.required (not $hasSupervisorSecret) -}}
{{- fail "mode=cluster requires REDDB_SUPERVISOR_SHARED_SECRET: set supervisor.sharedSecret.existingSecret, supervisor.sharedSecret.value, or supervisor.sharedSecret.autoGenerate=true" -}}
{{- end -}}
{{- if and (eq .Values.mode "primary-replica") .Values.auth.enabled (not $hasSupervisorSecret) -}}
{{- fail "mode=primary-replica with auth.enabled=true requires REDDB_SUPERVISOR_SHARED_SECRET: set supervisor.sharedSecret.existingSecret, supervisor.sharedSecret.value, or supervisor.sharedSecret.autoGenerate=true" -}}
{{- end -}}
{{- if and .Values.auth.enabled (not (include "reddb.vaultKeyConfigured" .)) -}}
{{- fail "auth.enabled=true (the default) needs a key for the vault that stores the credentials: set auth.vaultPassphrase.existingSecret, or pass REDDB_VAULT_PASSPHRASE or REDDB_BOOTSTRAP_CERT_OUT through config.extraEnv. Set auth.enabled=false only if anonymous full access is acceptable. See charts/reddb/README.md (Quick Start)." -}}
{{- end -}}
{{- if and .Values.cluster.witness .Values.cluster.witness.enabled -}}
{{- if ne .Values.mode "cluster" -}}
{{- fail (printf "cluster.witness.enabled=true is only supported in mode=cluster (got %q)" .Values.mode) -}}
{{- end -}}
{{- if lt (int .Values.cluster.witness.replicas) 1 -}}
{{- fail (printf "cluster.witness.replicas must be at least 1 when cluster.witness.enabled=true (got %d)" (int .Values.cluster.witness.replicas)) -}}
{{- end -}}
{{- if eq (toString .Values.cluster.witness.persistence.enabled) "true" -}}
{{- $wsize := toString .Values.cluster.witness.persistence.size -}}
{{- if not (and (regexMatch "^[+]?([0-9]+[.]?[0-9]*|[.][0-9]+)([EPTGMK]i|[EPTGMkmun]|[eE][+-]?[0-9]+)?$" $wsize) (regexMatch "^[+0.]*[1-9]" $wsize)) -}}
{{- fail "cluster.witness.persistence.size must be a positive storage quantity, for example 1Gi" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if .Values.router.enabled -}}
{{- if ne .Values.mode "cluster" -}}
{{- fail (printf "router.enabled=true is only supported in mode=cluster (got %q)" .Values.mode) -}}
{{- end -}}
{{- if not $hasSupervisorSecret -}}
{{- fail "router.enabled=true requires REDDB_SUPERVISOR_SHARED_SECRET: set supervisor.sharedSecret.existingSecret, supervisor.sharedSecret.value, or supervisor.sharedSecret.autoGenerate=true" -}}
{{- end -}}
{{- if eq (int .Values.router.service.wirePort) (int .Values.router.service.httpPort) -}}
{{- fail "router HTTP and RedWire ports must be distinct" -}}
{{- end -}}
{{- if and .Values.router.pgWire .Values.router.pgWire.enabled -}}
{{- if or (eq (int .Values.router.service.pgPort) (int .Values.router.service.wirePort)) (eq (int .Values.router.service.pgPort) (int .Values.router.service.httpPort)) -}}
{{- fail "router PGWire service port must be distinct from HTTP and RedWire ports" -}}
{{- end -}}
{{- if or (eq (int .Values.router.pgWire.port) (int .Values.router.service.wirePort)) (eq (int .Values.router.pgWire.port) (int .Values.router.service.httpPort)) -}}
{{- fail "router PGWire container port must be distinct from HTTP and RedWire ports" -}}
{{- end -}}
{{- end -}}
{{- if .Values.router.autoscaling.enabled -}}
{{- if gt (int .Values.router.autoscaling.minReplicas) (int .Values.router.autoscaling.maxReplicas) -}}
{{- fail "router.autoscaling.minReplicas must not exceed maxReplicas" -}}
{{- end -}}
{{- if not (or .Values.router.autoscaling.targetCPUUtilizationPercentage .Values.router.autoscaling.targetMemoryUtilizationPercentage) -}}
{{- fail "router autoscaling requires a CPU or memory utilization target" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if .Values.auth.vault.bootstrapJob.enabled -}}
{{- fail "auth.vault.bootstrapJob.enabled is disabled: the legacy hook bootstraps an emptyDir DB, not the StatefulSet PVC. Run red bootstrap against the real volume or use HTTP bootstrap after the writer starts." -}}
{{- end -}}
{{- if and .Values.grpc.tls.enabled .Values.http.tls.enabled (eq .Values.grpc.tls.bindAddr .Values.http.tls.bindAddr) -}}
{{- fail "grpc.tls.bindAddr and http.tls.bindAddr cannot use the same address when both TLS listeners are enabled" -}}
{{- end -}}
{{- if and .Values.wire.tls.enabled (not .Values.wire.tls.secretName) -}}
{{- fail "wire.tls.secretName is required when wire.tls.enabled=true" -}}
{{- end -}}
{{- $preset := default "" .Values.storage.preset -}}
{{- if and $preset (not (has $preset (list "embedded" "serverless" "primary-replica-dev" "primary-replica-small" "primary-replica-production-ha" "primary-replica-backup" "primary-replica-wal-retention" "cluster"))) -}}
{{- fail (printf "values.storage.preset is not supported (got %q)" $preset) -}}
{{- end -}}
{{- $profile := default "" .Values.storage.profile -}}
{{- if and $profile (not (has $profile (list "embedded" "serverless" "primary-replica" "cluster"))) -}}
{{- fail (printf "values.storage.profile is not supported (got %q)" $profile) -}}
{{- end -}}
{{- $storageModes := list .Values.mode $preset $profile -}}
{{- range .Values.config.extraEnv -}}
{{- if has .name (list "REDDB_TOPOLOGY" "REDDB_STORAGE_PRESET" "REDDB_STORAGE_PROFILE" "REDDB_DEPLOY_PROFILE") -}}
{{- $storageModes = append $storageModes (include "reddb.normalizeStorageMode" .value) -}}
{{- end -}}
{{- end -}}
{{- $args := .Values.config.extraArgs -}}
{{- range $i, $arg := $args -}}
{{- $flag := splitn "=" 2 (toString $arg) -}}
{{- if has $flag._0 (list "--topology" "--storage-preset" "--storage-profile") -}}
{{- if contains "=" (toString $arg) -}}
{{- $storageModes = append $storageModes (include "reddb.normalizeStorageMode" $flag._1) -}}
{{- else if lt (add1 $i) (len $args) -}}
{{- $storageModes = append $storageModes (include "reddb.normalizeStorageMode" (index $args (add1 $i))) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $persistence.existingClaim -}}
{{- range $mode := $storageModes -}}
{{- if not (has (include "reddb.normalizeStorageMode" $mode) (list "" "standalone" "embedded")) -}}
{{- fail "primary.persistence.existingClaim requires standalone storage. Check storage.preset, storage.profile, config.extraEnv and config.extraArgs" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and (has "serverless" $storageModes) (has "cluster" $storageModes) -}}
{{- fail "cluster and serverless cannot be combined. Check mode, storage.preset, storage.profile, config.extraEnv and config.extraArgs" -}}
{{- end -}}
{{- if eq .Values.mode "cluster" -}}
{{- if ne (toString .Values.cluster.persistence.enabled) "true" -}}
{{- fail "mode=cluster requires cluster.persistence.enabled=true for a separate volume per member" -}}
{{- end -}}
{{- $size := toString .Values.cluster.persistence.size -}}
{{- if not (and (regexMatch "^[+]?([0-9]+[.]?[0-9]*|[.][0-9]+)([EPTGMK]i|[EPTGMkmun]|[eE][+-]?[0-9]+)?$" $size) (regexMatch "^[+0.]*[1-9]" $size)) -}}
{{- fail "cluster.persistence.size must be a positive storage quantity per member, for example 20Gi" -}}
{{- end -}}
{{- $rf := int .Values.cluster.replicationFactor -}}
{{- $replicas := int .Values.cluster.replicaCount -}}
{{- if gt $rf $replicas -}}
{{- fail (printf "cluster.replicationFactor (%d) cannot exceed cluster.replicaCount (%d)" $rf $replicas) -}}
{{- end -}}
{{- $witnessReplicas := 0 -}}
{{- if and .Values.cluster.witness .Values.cluster.witness.enabled -}}
{{- $witnessReplicas = int .Values.cluster.witness.replicas -}}
{{- end -}}
{{- $totalMembers := int (add $replicas $witnessReplicas) -}}
{{- $voters := default (list) .Values.cluster.voters -}}
{{- if gt (len $voters) 0 -}}
{{- $uniqueVoters := uniq $voters -}}
{{- if ne (len $uniqueVoters) (len $voters) -}}
{{- fail "cluster.voters must contain distinct member IDs" -}}
{{- end -}}
{{- $effectiveVoters := splitList "," (include "reddb.clusterVoters" .) -}}
{{- if or (lt (len $effectiveVoters) 3) (eq (int (mod (len $effectiveVoters) 2)) 0) -}}
{{- fail (printf "cluster.voters must have an odd count of at least 3 voters (got %d)" (len $effectiveVoters)) -}}
{{- end -}}
{{- if gt (len $effectiveVoters) $totalMembers -}}
{{- fail (printf "cluster.voters count (%d) cannot exceed total cluster member count (%d)" (len $effectiveVoters) $totalMembers) -}}
{{- end -}}
{{- end -}}
{{- $spreadPreset := default "none" .Values.cluster.topologySpreadPreset -}}
{{- if not (has $spreadPreset (list "none" "zone" "hostname")) -}}
{{- fail (printf "cluster.topologySpreadPreset must be 'none', 'zone', or 'hostname' (got %q)" $spreadPreset) -}}
{{- end -}}
{{- $spreadKey := trim (default "" .Values.cluster.spreadKey) -}}
{{- if $spreadKey -}}
{{- $explicitDomains := trim (default "" .Values.cluster.failureDomains) -}}
{{- $zones := default (list) .Values.cluster.zones -}}
{{- if $explicitDomains -}}
{{- $entries := list -}}
{{- if contains ";" $explicitDomains -}}
{{- $entries = splitList ";" $explicitDomains -}}
{{- else -}}
{{- $entries = splitList "," $explicitDomains -}}
{{- end -}}
{{- $distinctVals := list -}}
{{- range $entry := $entries -}}
{{- $trimmed := trim $entry -}}
{{- if $trimmed -}}
{{- $eqParts := splitn "=" 2 $trimmed -}}
{{- if hasKey $eqParts "_1" -}}
{{- $spec := trim $eqParts._1 -}}
{{- if contains "=" $spec -}}
{{- $pairs := ternary (splitList "," $spec) (splitList ":" $spec) (contains "," $spec) -}}
{{- range $pair := $pairs -}}
{{- $kv := splitn "=" 2 (trim $pair) -}}
{{- if and (hasKey $kv "_1") (eq (trim $kv._0) $spreadKey) (ne (trim $kv._1) "") -}}
{{- $distinctVals = append $distinctVals (trim $kv._1) -}}
{{- end -}}
{{- end -}}
{{- else if eq $spreadKey "host" -}}
{{- $hd := splitn "/" 2 $spec -}}
{{- if ne (trim $hd._0) "" -}}
{{- $distinctVals = append $distinctVals (trim $hd._0) -}}
{{- end -}}
{{- else if eq $spreadKey "disk" -}}
{{- $hd := splitn "/" 2 $spec -}}
{{- if and (hasKey $hd "_1") (ne (trim $hd._1) "") -}}
{{- $distinctVals = append $distinctVals (trim $hd._1) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $uniqueDomains := uniq $distinctVals -}}
{{- if lt (len $uniqueDomains) $rf -}}
{{- fail (printf "cluster.spreadKey=%q requires at least %d distinct domains in cluster.failureDomains (found %d)" $spreadKey $rf (len $uniqueDomains)) -}}
{{- end -}}
{{- else if gt (len $zones) 0 -}}
{{- if eq $spreadKey "zone" -}}
{{- $assignedZones := list -}}
{{- range $i := until $replicas -}}
{{- $assignedZones = append $assignedZones (index $zones (int (mod $i (len $zones)))) -}}
{{- end -}}
{{- $uniqueZones := uniq $assignedZones -}}
{{- if lt (len $uniqueZones) $rf -}}
{{- fail (printf "cluster.spreadKey=%q requires at least %d distinct cluster.zones across %d pods (found %d)" $spreadKey $rf $replicas (len $uniqueZones)) -}}
{{- end -}}
{{- else if eq $spreadKey "region" -}}
{{- $regionCount := ternary 1 0 (ne (trim (default "" .Values.cluster.region)) "") -}}
{{- if lt $regionCount $rf -}}
{{- fail (printf "cluster.spreadKey=%q requires at least %d distinct regions; configure cluster.failureDomains for multi-region spread" $spreadKey $rf) -}}
{{- end -}}
{{- else if ne $spreadKey "host" -}}
{{- fail (printf "cluster.spreadKey=%q requires cluster.failureDomains with at least %d distinct %q domains" $spreadKey $rf $spreadKey) -}}
{{- end -}}
{{- else -}}
{{- if eq $spreadKey "zone" -}}
{{- fail (printf "cluster.spreadKey=%q requires cluster.zones (with at least %d distinct zones) or cluster.failureDomains" $spreadKey $rf) -}}
{{- else if ne $spreadKey "host" -}}
{{- fail (printf "cluster.spreadKey=%q requires cluster.failureDomains with at least %d distinct %q domains" $spreadKey $rf $spreadKey) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $packaging := default "" .Values.storage.packaging -}}
{{- if and $packaging (not (has $packaging (list "single-file" "operational-directory"))) -}}
{{- fail (printf "values.storage.packaging must be 'single-file' or 'operational-directory' (got %q)" $packaging) -}}
{{- end -}}
{{- end -}}

{{- define "reddb.storagePreset" -}}
{{- if .Values.storage.preset -}}
{{- .Values.storage.preset -}}
{{- else if eq .Values.mode "serverless" -}}
serverless
{{- else if eq .Values.mode "primary-replica" -}}
primary-replica-production-ha
{{- else if eq .Values.mode "cluster" -}}
cluster
{{- else -}}
embedded
{{- end -}}
{{- end -}}

{{- define "reddb.storageProfile" -}}
{{- if .Values.storage.profile -}}
{{- .Values.storage.profile -}}
{{- else if eq .Values.mode "serverless" -}}
serverless
{{- else if eq .Values.mode "primary-replica" -}}
primary-replica
{{- else if eq .Values.mode "cluster" -}}
cluster
{{- else -}}
embedded
{{- end -}}
{{- end -}}

{{- define "reddb.storagePackaging" -}}
{{- if .Values.storage.packaging -}}
{{- .Values.storage.packaging -}}
{{- else if eq .Values.mode "standalone" -}}
single-file
{{- else -}}
operational-directory
{{- end -}}
{{- end -}}

{{- define "reddb.storageReplicaCount" -}}
{{- if eq .Values.mode "primary-replica" -}}
{{- .Values.replica.replicaCount -}}
{{- else if eq .Values.mode "cluster" -}}
{{- .Values.cluster.replicaCount -}}
{{- else -}}
0
{{- end -}}
{{- end -}}

{{- define "reddb.storageEnv" -}}
- name: REDDB_TOPOLOGY
  value: {{ .Values.mode | quote }}
- name: REDDB_STORAGE_PRESET
  value: {{ include "reddb.storagePreset" . | quote }}
- name: REDDB_STORAGE_PROFILE
  value: {{ include "reddb.storageProfile" . | quote }}
- name: REDDB_STORAGE_PACKAGING
  value: {{ include "reddb.storagePackaging" . | quote }}
{{- $replicaCount := include "reddb.storageReplicaCount" . }}
- name: REDDB_REPLICA_COUNT
  value: {{ $replicaCount | quote }}
{{- if ne (toString .Values.storage.managedBackup) "" }}
- name: REDDB_MANAGED_BACKUP
  value: {{ .Values.storage.managedBackup | quote }}
{{- end }}
{{- if ne (toString .Values.storage.walRetention) "" }}
- name: REDDB_WAL_RETENTION
  value: {{ .Values.storage.walRetention | quote }}
{{- end }}
{{- with .Values.storage.memoryBudget }}
- name: REDDB_MEMORY_BUDGET
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{- define "reddb.remoteEnv" -}}
{{- if .Values.remote.enabled }}
{{- $backend := lower .Values.remote.backend -}}
{{- $s3Configured := or (eq $backend "s3") (eq $backend "minio") (eq $backend "r2") .Values.remote.s3.endpoint .Values.remote.s3.bucket .Values.remote.s3.keyPrefix .Values.remote.s3.accessKey .Values.remote.s3.secretKey .Values.remote.s3.existingSecret -}}
- name: RED_BACKEND
  value: {{ required "remote.backend is required when remote.enabled=true" .Values.remote.backend | quote }}
{{- with .Values.remote.key }}
- name: RED_REMOTE_KEY
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.fs.path }}
- name: RED_FS_PATH
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.http.url }}
- name: RED_HTTP_BACKEND_URL
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.http.prefix }}
- name: RED_HTTP_BACKEND_PREFIX
  value: {{ . | quote }}
{{- end }}
{{- if .Values.remote.http.conditionalWrites }}
- name: RED_HTTP_CONDITIONAL_WRITES
  value: "true"
{{- end }}
{{- if .Values.remote.http.authHeader.existingSecret }}
- name: RED_HTTP_BACKEND_AUTH_HEADER
  valueFrom:
    secretKeyRef:
      name: {{ .Values.remote.http.authHeader.existingSecret }}
      key: {{ .Values.remote.http.authHeader.existingSecretKey }}
{{- else if .Values.remote.http.authHeader.value }}
- name: RED_HTTP_BACKEND_AUTH_HEADER
  value: {{ .Values.remote.http.authHeader.value | quote }}
{{- end }}
{{- if $s3Configured }}
{{- with .Values.remote.s3.endpoint }}
- name: RED_S3_ENDPOINT
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.s3.bucket }}
- name: RED_S3_BUCKET
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.s3.region }}
- name: RED_S3_REGION
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.s3.keyPrefix }}
- name: RED_S3_KEY_PREFIX
  value: {{ . | quote }}
{{- end }}
- name: RED_S3_PATH_STYLE
  value: {{ .Values.remote.s3.pathStyle | quote }}
{{- if .Values.remote.s3.existingSecret }}
- name: RED_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.remote.s3.existingSecret }}
      key: {{ .Values.remote.s3.accessKeyKey }}
- name: RED_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.remote.s3.existingSecret }}
      key: {{ .Values.remote.s3.secretKeyKey }}
{{- else }}
{{- with .Values.remote.s3.accessKey }}
- name: RED_S3_ACCESS_KEY
  value: {{ . | quote }}
{{- end }}
{{- with .Values.remote.s3.secretKey }}
- name: RED_S3_SECRET_KEY
  value: {{ . | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.serverlessEnv" -}}
{{- if eq .Values.mode "serverless" }}
- name: RED_AUTO_RESTORE
  value: {{ .Values.serverless.autoRestore | quote }}
- name: RED_BACKUP_ON_SHUTDOWN
  value: {{ .Values.serverless.backupOnShutdown | quote }}
- name: RED_SHUTDOWN_TIMEOUT_SECS
  value: {{ .Values.serverless.shutdownTimeoutSeconds | quote }}
- name: RED_DRAIN_TIMEOUT_SECS
  value: {{ .Values.serverless.drainTimeoutSeconds | quote }}
- name: RED_LEASE_REQUIRED
  value: {{ .Values.serverless.lease.required | quote }}
- name: RED_LEASE_TTL_SECS
  value: {{ .Values.serverless.lease.ttlSeconds | quote }}
- name: RED_LEASE_PREFIX
  value: {{ .Values.serverless.lease.prefix | quote }}
{{- end }}
{{- end -}}

{{- define "reddb.replicationEnv" -}}
{{- if eq .Values.mode "primary-replica" }}
{{- $policy := toString .Values.replication.commitPolicy }}
{{- $ackN := int .Values.replication.commitAckN }}
{{- if and (eq $policy "ack_n") (lt $ackN 1) }}
{{- fail "replication.commitPolicy=ack_n needs replication.commitAckN: how many replicas must confirm a write" }}
{{- else if and $ackN (ne $policy "ack_n") }}
{{- fail "replication.commitAckN needs replication.commitPolicy=ack_n" }}
{{- else if eq $policy "ack_n" }}
{{- $policy = printf "ack_n=%d" $ackN }}
{{- end }}
{{- with $policy }}
- name: RED_PRIMARY_COMMIT_POLICY
  value: {{ . | quote }}
{{- end }}
{{- if eq $policy "quorum" }}
# The quorum policy rejects writes without these. The minimum is a majority of
# all nodes, counting the primary.
- name: RED_REPLICATION_QUORUM_MODE
  value: "sync"
- name: RED_REPLICATION_QUORUM_MIN_REPLICAS
  value: {{ max 1 (div (add1 (int .Values.replica.replicaCount)) 2) | quote }}
{{- end }}
{{- with .Values.replication.commitDeadlineMs }}
- name: RED_REPLICATION_ACK_TIMEOUT_MS
  value: {{ int . | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Cluster peer list in `node_id=http(s)://<pod>.<headless>.<ns>.svc.cluster.local:<grpcPort>[|witness]`
format understood by both `parse_cluster_peers` and `parse_supervisor_peers`.
*/}}
{{- define "reddb.clusterPeers" -}}
{{- if .Values.cluster.discovery.staticPeers -}}
{{- join "," .Values.cluster.discovery.staticPeers -}}
{{- else -}}
{{- $peers := list -}}
{{- $fullname := include "reddb.cluster.fullname" . -}}
{{- $headless := include "reddb.cluster.headless" . -}}
{{- $namespace := .Release.Namespace -}}
{{- $scheme := ternary "https" "http" .Values.grpc.tls.enabled -}}
{{- $port := ternary (.Values.cluster.service.grpcTlsPort | default 55555) .Values.cluster.service.grpcPort .Values.grpc.tls.enabled -}}
{{- range $i := until (int .Values.cluster.replicaCount) -}}
{{- $pod := printf "%s-%d" $fullname $i -}}
{{- $peers = append $peers (printf "%s=%s://%s.%s.%s.svc.cluster.local:%v" $pod $scheme $pod $headless $namespace $port) -}}
{{- end -}}
{{- if and .Values.cluster.witness .Values.cluster.witness.enabled -}}
{{- $wname := include "reddb.witness.fullname" . -}}
{{- $wheadless := include "reddb.witness.headless" . -}}
{{- range $i := until (int .Values.cluster.witness.replicas) -}}
{{- $wpod := printf "%s-%d" $wname $i -}}
{{- $peers = append $peers (printf "%s=%s://%s.%s.%s.svc.cluster.local:%v|witness" $wpod $scheme $wpod $wheadless $namespace $port) -}}
{{- end -}}
{{- end -}}
{{- join "," $peers -}}
{{- end -}}
{{- end -}}

{{/*
Effective control-plane voter list emitted as REDDB_CLUSTER_VOTERS when explicit
`cluster.voters` is configured. When `cluster.witness.enabled` is true, witness
pod IDs are automatically appended (without duplicates) because managed clusters
require every witness peer to be a control voter.
*/}}
{{- define "reddb.clusterVoters" -}}
{{- $voters := default (list) .Values.cluster.voters -}}
{{- if gt (len $voters) 0 -}}
{{- $effective := list -}}
{{- range $v := $voters -}}
{{- $effective = append $effective $v -}}
{{- end -}}
{{- if and .Values.cluster.witness .Values.cluster.witness.enabled -}}
{{- $wname := include "reddb.witness.fullname" . -}}
{{- range $i := until (int .Values.cluster.witness.replicas) -}}
{{- $wpod := printf "%s-%d" $wname $i -}}
{{- if not (has $wpod $effective) -}}
{{- $effective = append $effective $wpod -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join "," $effective -}}
{{- end -}}
{{- end -}}

{{- define "reddb.clusterFailureDomains" -}}
{{- $explicit := trim (default "" .Values.cluster.failureDomains) -}}
{{- if $explicit -}}
{{- $explicit -}}
{{- else -}}
{{- $zones := default (list) .Values.cluster.zones -}}
{{- $region := trim (default "" .Values.cluster.region) -}}
{{- $entries := list -}}
{{- if gt (len $zones) 0 -}}
{{- $fullname := include "reddb.cluster.fullname" . -}}
{{- range $i := until (int .Values.cluster.replicaCount) -}}
{{- $pod := printf "%s-%d" $fullname $i -}}
{{- $zone := index $zones (int (mod $i (len $zones))) -}}
{{- if $region -}}
{{- $entries = append $entries (printf "%s=region=%s,zone=%s" $pod $region $zone) -}}
{{- else -}}
{{- $entries = append $entries (printf "%s=zone=%s" $pod $zone) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .Values.cluster.witness .Values.cluster.witness.enabled -}}
{{- $wname := include "reddb.witness.fullname" . -}}
{{- $wfd := trim (default "" .Values.cluster.witness.failureDomain) -}}
{{- $wzone := trim (default "" .Values.cluster.witness.zone) -}}
{{- if or $wfd $wzone (gt (len $zones) 0) -}}
{{- $dataCount := int .Values.cluster.replicaCount -}}
{{- range $i := until (int .Values.cluster.witness.replicas) -}}
{{- $wpod := printf "%s-%d" $wname $i -}}
{{- if $wfd -}}
{{- $entries = append $entries (printf "%s=%s" $wpod $wfd) -}}
{{- else if $wzone -}}
{{- if $region -}}
{{- $entries = append $entries (printf "%s=region=%s,zone=%s" $wpod $region $wzone) -}}
{{- else -}}
{{- $entries = append $entries (printf "%s=zone=%s" $wpod $wzone) -}}
{{- end -}}
{{- else -}}
{{- $zone := index $zones (int (mod (add $dataCount $i) (len $zones))) -}}
{{- if $region -}}
{{- $entries = append $entries (printf "%s=region=%s,zone=%s" $wpod $region $zone) -}}
{{- else -}}
{{- $entries = append $entries (printf "%s=zone=%s" $wpod $zone) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if gt (len $entries) 0 -}}
{{- join ";" $entries -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "reddb.clusterEnv" -}}
{{- $headless := include "reddb.cluster.headless" . -}}
{{- $namespace := .Release.Namespace -}}
{{- $grpcScheme := ternary "https" "http" .Values.grpc.tls.enabled -}}
{{- $grpcPort := ternary .Values.cluster.service.grpcTlsPort .Values.cluster.service.grpcPort .Values.grpc.tls.enabled -}}
{{- $httpScheme := ternary "https" "http" .Values.http.tls.enabled -}}
{{- $httpPort := ternary .Values.cluster.service.httpTlsPort .Values.cluster.service.httpPort .Values.http.tls.enabled -}}
- name: RED_CLUSTER_HA_INTENT
  value: "declared"
- name: REDDB_CLUSTER_ID
  value: {{ include "reddb.fullname" . | quote }}
- name: REDDB_NODE_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: REDDB_CLUSTER_NODE_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: REDDB_CLUSTER_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: REDDB_CLUSTER_HEADLESS_SERVICE
  value: {{ $headless | quote }}
- name: REDDB_CLUSTER_REPLICATION_FACTOR
  value: {{ .Values.cluster.replicationFactor | quote }}
{{- with .Values.cluster.rangesPerCollection }}
- name: REDDB_CLUSTER_RANGES_PER_COLLECTION
  value: {{ . | quote }}
{{- end }}
{{- with .Values.cluster.commitPolicy }}
- name: REDDB_CLUSTER_COMMIT_POLICY
  value: {{ . | quote }}
{{- end }}
{{- with .Values.cluster.routingPolicy }}
- name: REDDB_CLUSTER_ROUTING_POLICY
  value: {{ . | quote }}
{{- end }}
{{- with .Values.cluster.failoverMs }}
- name: REDDB_CLUSTER_FAILOVER_MS
  value: {{ . | quote }}
{{- end }}
{{- with .Values.cluster.spreadKey }}
- name: REDDB_CLUSTER_SPREAD_KEY
  value: {{ . | quote }}
{{- end }}
{{- $clusterFailureDomains := include "reddb.clusterFailureDomains" . }}
{{- if $clusterFailureDomains }}
- name: REDDB_CLUSTER_FAILURE_DOMAINS
  value: {{ $clusterFailureDomains | quote }}
{{- end }}
{{- $clusterVoters := include "reddb.clusterVoters" . }}
{{- if $clusterVoters }}
- name: REDDB_CLUSTER_VOTERS
  value: {{ $clusterVoters | quote }}
{{- end }}
{{- if hasKey .Values.cluster "distributedTxn" }}
- name: REDDB_CLUSTER_DISTRIBUTED_TXN
  value: {{ .Values.cluster.distributedTxn | quote }}
{{- end }}
{{- with .Values.cluster.gossip }}
{{- if hasKey . "enabled" }}
- name: REDDB_CLUSTER_GOSSIP_ENABLED
  value: {{ .enabled | quote }}
{{- end }}
{{- if and (hasKey . "intervalMs") (ne (toString .intervalMs) "") }}
- name: REDDB_CLUSTER_GOSSIP_INTERVAL_MS
  value: {{ int64 .intervalMs | quote }}
{{- end }}
{{- if and (hasKey . "fanout") (ne (toString .fanout) "") }}
- name: REDDB_CLUSTER_GOSSIP_FANOUT
  value: {{ int64 .fanout | quote }}
{{- end }}
{{- if and (hasKey . "maxPayloadMessages") (ne (toString .maxPayloadMessages) "") }}
- name: REDDB_CLUSTER_GOSSIP_MAX_PAYLOAD_MESSAGES
  value: {{ int64 .maxPayloadMessages | quote }}
{{- end }}
{{- if and (hasKey . "rpcTimeoutMs") (ne (toString .rpcTimeoutMs) "") }}
- name: REDDB_CLUSTER_GOSSIP_RPC_TIMEOUT_MS
  value: {{ int64 .rpcTimeoutMs | quote }}
{{- end }}
{{- if and (hasKey . "maxTrackedMembers") (ne (toString .maxTrackedMembers) "") }}
- name: REDDB_CLUSTER_GOSSIP_MAX_TRACKED_MEMBERS
  value: {{ int64 .maxTrackedMembers | quote }}
{{- end }}
{{- end }}
{{- with .Values.cluster.autonomousPlacement }}
{{- if hasKey . "enabled" }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT
  value: {{ .enabled | quote }}
{{- end }}
{{- if and (hasKey . "intervalMs") (ne (toString .intervalMs) "") }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_INTERVAL_MS
  value: {{ int64 .intervalMs | quote }}
{{- end }}
{{- if and (hasKey . "maxMoves") (ne (toString .maxMoves) "") }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_MOVES
  value: {{ int64 .maxMoves | quote }}
{{- end }}
{{- if and (hasKey . "maxSplits") (ne (toString .maxSplits) "") }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_SPLITS
  value: {{ int64 .maxSplits | quote }}
{{- end }}
{{- if and (hasKey . "maxAborts") (ne (toString .maxAborts) "") }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_MAX_ABORTS
  value: {{ int64 .maxAborts | quote }}
{{- end }}
{{- if and (hasKey . "cooldownMs") (ne (toString .cooldownMs) "") }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_COOLDOWN_MS
  value: {{ int64 .cooldownMs | quote }}
{{- end }}
{{- if hasKey . "policyOnly" }}
- name: REDDB_CLUSTER_AUTONOMOUS_PLACEMENT_POLICY_ONLY
  value: {{ .policyOnly | quote }}
{{- end }}
{{- end }}
- name: REDDB_GRPC_ADVERTISE_ADDR
  value: {{ printf "%s://$(POD_NAME).%s.%s.svc.cluster.local:%v" $grpcScheme $headless $namespace $grpcPort | quote }}
- name: REDDB_HTTP_ADVERTISE_ADDR
  value: {{ printf "%s://$(POD_NAME).%s.%s.svc.cluster.local:%v" $httpScheme $headless $namespace $httpPort | quote }}
- name: REDDB_REDWIRE_ADVERTISE_ADDR
  value: {{ printf "$(POD_NAME).%s.%s.svc.cluster.local:%v" $headless $namespace .Values.cluster.service.wirePort | quote }}
- name: REDDB_CLUSTER_PEERS
  value: {{ include "reddb.clusterPeers" . | quote }}
- name: REDDB_SUPERVISOR_PEERS
  value: {{ include "reddb.clusterPeers" . | quote }}
{{- include "reddb.supervisorSecretEnv" . }}
{{- end -}}

{{- define "reddb.activeHttpServiceName" -}}
{{- if .Values.router.enabled -}}
{{- include "reddb.router.fullname" . -}}
{{- else if eq .Values.mode "cluster" -}}
{{- include "reddb.cluster.fullname" . -}}
{{- else -}}
{{- include "reddb.primary.fullname" . -}}
{{- end -}}
{{- end -}}

{{- define "reddb.activeHttpServicePort" -}}
{{- if .Values.router.enabled -}}
{{- .Values.router.service.httpPort -}}
{{- else if eq .Values.mode "cluster" -}}
{{- .Values.cluster.service.httpPort -}}
{{- else -}}
{{- .Values.primary.service.httpPort -}}
{{- end -}}
{{- end -}}

{{/*
Server CLI args shared across StatefulSets (PGWire and RedWire TLS CLI flags).
*/}}
{{- define "reddb.serverArgs" -}}
- server
{{- if .Values.pgWire.enabled }}
- --pg-bind
- 0.0.0.0:{{ .Values.pgWire.port }}
{{- end }}
{{- if .Values.wire.tls.enabled }}
- --wire-tls-bind
- {{ .Values.wire.tls.bindAddr | quote }}
- --wire-tls-cert
- {{ printf "%s/%s" .Values.wire.tls.mountPath .Values.wire.tls.certKey | quote }}
- --wire-tls-key
- {{ printf "%s/%s" .Values.wire.tls.mountPath .Values.wire.tls.keyKey | quote }}
{{- end }}
{{- with .Values.config.extraArgs }}
{{- toYaml . }}
{{- end }}
{{- end -}}

{{/*
Common environment variables for all RedDB pods.
*/}}
{{- define "reddb.commonEnv" -}}
- name: RUST_LOG
  value: {{ .Values.config.logLevel | quote }}
{{- with .Values.config.startupPolicy }}
- name: REDDB_STARTUP_POLICY
  value: {{ . | quote }}
{{- end }}
- name: REDDB_DATA_PATH
  value: /data/data.rdb
- name: REDDB_VAULT
  value: {{ or .Values.config.vault .Values.auth.enabled | quote }}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
{{ include "reddb.storageEnv" . }}
{{ include "reddb.remoteEnv" . }}
{{ include "reddb.serverlessEnv" . }}
{{ include "reddb.replicationEnv" . }}
{{ if include "reddb.configFileEnabled" . }}
- name: REDDB_CONFIG_FILE
  value: {{ .Values.config.file.mountPath | quote }}
{{- end }}
{{- if include "reddb.vaultCertConfigured" . }}
{{- if .Values.auth.vault.certificate.fileMount.enabled }}
- name: REDDB_CERTIFICATE_FILE
  value: {{ .Values.auth.vault.certificate.fileMount.path | quote }}
{{- else }}
- name: REDDB_CERTIFICATE
  valueFrom:
    secretKeyRef:
      name: {{ include "reddb.vaultCertSecretName" . }}
      key: {{ include "reddb.vaultCertSecretKey" . }}
{{- end }}
{{- end }}
{{- include "reddb.anonymousEnv" . }}
{{- include "reddb.vaultPassphraseEnv" . }}
{{- with .Values.config.extraEnv }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
"true" when auth.enabled=false really means anonymous. Anything that suggests
the operator supplies auth another way keeps the image's required-auth defaults,
so a chart upgrade never opens a database that was protected. extraEnvFrom
counts because its contents are unknown at render time.
*/}}
{{- define "reddb.anonymous" -}}
{{- $managed := or .Values.auth.enabled .Values.auth.vault.enabled .Values.config.vault .Values.config.extraEnvFrom -}}
{{- range .Values.config.extraEnv -}}
{{- if regexMatch "^REDDB_(NO_AUTH|DEV|AUTH|REQUIRE_AUTH|VAULT|PRESET|BOOTSTRAP|USERNAME|PASSWORD|CERTIFICATE|CLOUD|CUSTOMER|BROWSER_TOKEN)" .name -}}
{{- $managed = true -}}
{{- end -}}
{{- end -}}
{{- range .Values.config.extraArgs -}}
{{- if regexMatch "^--(no-auth|dev|auth|require-auth|vault|bootstrap|cloud|customer)" (toString .) -}}
{{- $managed = true -}}
{{- end -}}
{{- end -}}
{{- if not $managed -}}
true
{{- end -}}
{{- end -}}

{{/*
Release images bake REDDB_BOOTSTRAP_PRESET=production and required auth, so an
anonymous pod must override them. The runtime rejects every cluster-shaped boot
that is not explicitly no-auth, even without a preset (ADR 0058). Render before
config.extraEnv.
*/}}
{{- define "reddb.anonymousEnv" -}}
{{- if include "reddb.anonymous" . }}
- name: REDDB_BOOTSTRAP_PRESET
  value: ""
- name: REDDB_AUTH
  value: "false"
- name: REDDB_REQUIRE_AUTH
  value: "false"
- name: REDDB_NO_AUTH
  value: "true"
{{- end }}
{{- end -}}

{{- define "reddb.bootstrapEnv" -}}
{{- if .Values.auth.enabled }}
- name: REDDB_PRESET
  value: "production"
- name: REDDB_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ include "reddb.authSecretName" . }}
      key: username
- name: REDDB_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "reddb.authSecretName" . }}
      key: password
{{- end }}
{{- end -}}

{{- define "reddb.extraEnvFrom" -}}
{{- with .Values.config.extraEnvFrom }}
envFrom:
{{ toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{- define "reddb.configFileVolume" -}}
{{- if include "reddb.configFileEnabled" . }}
- name: reddb-config
  configMap:
    name: {{ include "reddb.configMapName" . }}
    items:
      - key: {{ .Values.config.file.key }}
        path: config.json
{{- end }}
{{- end -}}

{{- define "reddb.configFileVolumeMount" -}}
{{- if include "reddb.configFileEnabled" . }}
- name: reddb-config
  mountPath: {{ .Values.config.file.mountPath | quote }}
  subPath: config.json
  readOnly: true
{{- end }}
{{- end -}}

{{- define "reddb.wireTlsVolume" -}}
{{- if .Values.wire.tls.enabled }}
- name: wire-tls
  secret:
    secretName: {{ required "wire.tls.secretName is required when wire.tls.enabled" .Values.wire.tls.secretName }}
    defaultMode: 0o400
{{- end }}
{{- end -}}

{{- define "reddb.wireTlsVolumeMount" -}}
{{- if .Values.wire.tls.enabled }}
- name: wire-tls
  mountPath: {{ .Values.wire.tls.mountPath }}
  readOnly: true
{{- end }}
{{- end -}}

{{/*
Vault certificate volume + volumeMount snippets.
*/}}
{{- define "reddb.vaultVolume" -}}
{{- if and (include "reddb.vaultCertConfigured" .) .Values.auth.vault.certificate.fileMount.enabled }}
- name: reddb-vault-cert
  secret:
    secretName: {{ include "reddb.vaultCertSecretName" . }}
    defaultMode: 0400
{{- end }}
{{- end -}}

{{- define "reddb.vaultVolumeMount" -}}
{{- if and (include "reddb.vaultCertConfigured" .) .Values.auth.vault.certificate.fileMount.enabled }}
- name: reddb-vault-cert
  mountPath: {{ .Values.auth.vault.certificate.fileMount.path | quote }}
  subPath: {{ include "reddb.vaultCertSecretKey" . | quote }}
  readOnly: true
{{- end }}
{{- end -}}

{{/*
Extra arbitrary secret mounts (operator-supplied list).
*/}}
{{- define "reddb.extraSecretVolumes" -}}
{{- range .Values.extraSecretMounts }}
- name: {{ .name }}
  secret:
    secretName: {{ .secretName }}
    defaultMode: 0400
    {{- with .items }}
    items:
      {{- toYaml . | nindent 6 }}
    {{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.extraSecretVolumeMounts" -}}
{{- range .Values.extraSecretMounts }}
- name: {{ .name }}
  mountPath: {{ .mountPath | quote }}
  readOnly: {{ default true .readOnly }}
{{- end }}
{{- end -}}

{{/*
Probes block — native HTTP GET against /health/{startup,live,ready} by default.
Usage: {{ include "reddb.probes" . | nindent 10 }}
*/}}
{{- define "reddb.probes" -}}
{{- $probeType := default "httpGet" .Values.probes.type -}}
{{- if .Values.probes.startup.enabled }}
startupProbe:
  {{- if eq $probeType "exec" }}
  exec:
    command: ["/usr/local/bin/red", "health", "--http", "--bind", "127.0.0.1:5000"]
  {{- else }}
  httpGet:
    path: {{ default "/health/startup" .Values.probes.startup.path }}
    port: http
  {{- end }}
  periodSeconds: {{ .Values.probes.startup.periodSeconds }}
  failureThreshold: {{ .Values.probes.startup.failureThreshold }}
  timeoutSeconds: {{ .Values.probes.startup.timeoutSeconds }}
{{- end }}
{{- if .Values.probes.liveness.enabled }}
livenessProbe:
  {{- if eq $probeType "exec" }}
  exec:
    command: ["/usr/local/bin/red", "health", "--http", "--bind", "127.0.0.1:5000"]
  {{- else }}
  httpGet:
    path: {{ default "/health/live" .Values.probes.liveness.path }}
    port: http
  {{- end }}
  initialDelaySeconds: {{ .Values.probes.liveness.initialDelaySeconds }}
  periodSeconds: {{ .Values.probes.liveness.periodSeconds }}
  timeoutSeconds: {{ .Values.probes.liveness.timeoutSeconds }}
  failureThreshold: {{ .Values.probes.liveness.failureThreshold }}
{{- end }}
{{- if .Values.probes.readiness.enabled }}
readinessProbe:
  {{- if eq $probeType "exec" }}
  exec:
    command: ["/usr/local/bin/red", "health", "ready", "--http", "--bind", "127.0.0.1:5000"]
  {{- else }}
  httpGet:
    path: {{ default "/health/ready" .Values.probes.readiness.path }}
    port: http
  {{- end }}
  initialDelaySeconds: {{ .Values.probes.readiness.initialDelaySeconds }}
  periodSeconds: {{ .Values.probes.readiness.periodSeconds }}
  timeoutSeconds: {{ .Values.probes.readiness.timeoutSeconds }}
  failureThreshold: {{ .Values.probes.readiness.failureThreshold }}
{{- end }}
{{- end -}}

{{/*
Pod anti-affinity presets ("hard" = required 1 pod per node, "soft" = preferred, "none" = omitted).
In primary-replica mode, both primary and replica match `reddb.selectorLabels` so
a primary and any read replica are never scheduled onto the same node.
*/}}
{{- define "reddb.primary.defaultAffinity" -}}
{{- if and (eq .Values.mode "primary-replica") (ne .Values.primary.podAntiAffinityPreset "none") }}
{{- if eq .Values.primary.podAntiAffinityPreset "soft" }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "reddb.selectorLabels" . | nindent 12 }}
{{- else }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector:
        matchLabels:
          {{- include "reddb.selectorLabels" . | nindent 10 }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.replica.defaultAffinity" -}}
{{- if ne .Values.replica.podAntiAffinityPreset "none" }}
{{- if eq .Values.replica.podAntiAffinityPreset "soft" }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "reddb.selectorLabels" . | nindent 12 }}
{{- else }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector:
        matchLabels:
          {{- include "reddb.selectorLabels" . | nindent 10 }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.cluster.defaultAffinity" -}}
{{- if ne .Values.cluster.podAntiAffinityPreset "none" }}
{{- if eq .Values.cluster.podAntiAffinityPreset "soft" }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "reddb.cluster.selectorLabels" . | nindent 12 }}
{{- else }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector:
        matchLabels:
          {{- include "reddb.cluster.selectorLabels" . | nindent 10 }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.witness.defaultAffinity" -}}
{{- if ne .Values.cluster.witness.podAntiAffinityPreset "none" }}
{{- if eq .Values.cluster.witness.podAntiAffinityPreset "soft" }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "reddb.selectorLabels" . | nindent 12 }}
{{- else }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector:
        matchLabels:
          {{- include "reddb.selectorLabels" . | nindent 10 }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "reddb.router.defaultAffinity" -}}
{{- if ne .Values.router.podAntiAffinityPreset "none" }}
{{- if eq .Values.router.podAntiAffinityPreset "hard" }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - topologyKey: kubernetes.io/hostname
      labelSelector:
        matchLabels:
          {{- include "reddb.router.selectorLabels" . | nindent 10 }}
{{- else }}
podAntiAffinity:
  preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "reddb.router.selectorLabels" . | nindent 12 }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Composable affinity renderer (`B-110b`):
Combines nodeAffinity (from `placement.allowedHostnames`, `<role>.allowedHostnames`,
`<role>.nodeAffinity`, and/or `<role>.affinity.nodeAffinity`) WITH the role's
default required `podAntiAffinity` unless the caller explicitly specifies
`<role>.affinity.podAntiAffinity` or sets `podAntiAffinityPreset: none`.

Usage:
  {{ include "reddb.composeAffinity" (dict "root" . "roleValues" .Values.cluster "defaultAntiAffinity" (include "reddb.cluster.defaultAffinity" .)) }}
*/}}
{{- define "reddb.composeAffinity" -}}
{{- $root := .root -}}
{{- $roleValues := .roleValues -}}
{{- $defaultAntiYaml := trim (default "" .defaultAntiAffinity) -}}
{{- $userAffinity := default (dict) $roleValues.affinity -}}
{{- $globalHosts := list -}}
{{- if and $root.Values.placement $root.Values.placement.allowedHostnames -}}
{{- $globalHosts = $root.Values.placement.allowedHostnames -}}
{{- end -}}
{{- $roleHosts := default (list) $roleValues.allowedHostnames -}}
{{- $effectiveHosts := ternary $roleHosts $globalHosts (gt (len $roleHosts) 0) -}}
{{- $explicitNodeAffinity := dict -}}
{{- if and $roleValues.nodeAffinity (gt (len $roleValues.nodeAffinity) 0) -}}
{{- $explicitNodeAffinity = deepCopy $roleValues.nodeAffinity -}}
{{- else if hasKey $userAffinity "nodeAffinity" -}}
{{- $explicitNodeAffinity = deepCopy $userAffinity.nodeAffinity -}}
{{- end -}}
{{- $composedNodeAffinity := dict -}}
{{- if gt (len $effectiveHosts) 0 -}}
{{- $hostExpr := dict "key" "kubernetes.io/hostname" "operator" "In" "values" $effectiveHosts -}}
{{- $composedNodeAffinity = deepCopy $explicitNodeAffinity -}}
{{- $req := default (dict) (index $composedNodeAffinity "requiredDuringSchedulingIgnoredDuringExecution") -}}
{{- $terms := default (list) (index $req "nodeSelectorTerms") -}}
{{- if gt (len $terms) 0 -}}
{{- $mergedTerms := list -}}
{{- range $t := $terms -}}
{{- $termCopy := deepCopy $t -}}
{{- $exprs := default (list) (index $termCopy "matchExpressions") -}}
{{- $exprs = append $exprs $hostExpr -}}
{{- $_ := set $termCopy "matchExpressions" $exprs -}}
{{- $mergedTerms = append $mergedTerms $termCopy -}}
{{- end -}}
{{- $_ := set $req "nodeSelectorTerms" $mergedTerms -}}
{{- else -}}
{{- $_ := set $req "nodeSelectorTerms" (list (dict "matchExpressions" (list $hostExpr))) -}}
{{- end -}}
{{- $_ := set $composedNodeAffinity "requiredDuringSchedulingIgnoredDuringExecution" $req -}}
{{- else if gt (len $explicitNodeAffinity) 0 -}}
{{- $composedNodeAffinity = $explicitNodeAffinity -}}
{{- end -}}
{{- $result := dict -}}
{{- if gt (len $composedNodeAffinity) 0 -}}
{{- $_ := set $result "nodeAffinity" $composedNodeAffinity -}}
{{- end -}}
{{- if hasKey $userAffinity "podAffinity" -}}
{{- $_ := set $result "podAffinity" $userAffinity.podAffinity -}}
{{- end -}}
{{- if hasKey $userAffinity "podAntiAffinity" -}}
{{- $_ := set $result "podAntiAffinity" $userAffinity.podAntiAffinity -}}
{{- else if $defaultAntiYaml -}}
{{- $parsedAnti := fromYaml $defaultAntiYaml -}}
{{- if and $parsedAnti (hasKey $parsedAnti "podAntiAffinity") -}}
{{- $_ := set $result "podAntiAffinity" $parsedAnti.podAntiAffinity -}}
{{- end -}}
{{- end -}}
{{- if gt (len $result) 0 -}}
{{ toYaml $result }}
{{- end -}}
{{- end -}}

{{/*
Regional / host-level topologySpreadConstraints for cluster StatefulSet pods.
Combines the optional `cluster.topologySpreadPreset` ("zone" | "hostname") with
any explicit `cluster.topologySpreadConstraints`.
*/}}
{{- define "reddb.cluster.topologySpreadConstraints" -}}
{{- $preset := default "none" .Values.cluster.topologySpreadPreset -}}
{{- $constraints := list -}}
{{- if eq $preset "zone" -}}
{{- $constraints = append $constraints (dict "maxSkew" 1 "topologyKey" "topology.kubernetes.io/zone" "whenUnsatisfiable" "DoNotSchedule" "labelSelector" (dict "matchLabels" (fromYaml (include "reddb.cluster.selectorLabels" .)))) -}}
{{- else if eq $preset "hostname" -}}
{{- $constraints = append $constraints (dict "maxSkew" 1 "topologyKey" "kubernetes.io/hostname" "whenUnsatisfiable" "DoNotSchedule" "labelSelector" (dict "matchLabels" (fromYaml (include "reddb.cluster.selectorLabels" .)))) -}}
{{- end -}}
{{- range .Values.cluster.topologySpreadConstraints -}}
{{- $constraints = append $constraints . -}}
{{- end -}}
{{- if gt (len $constraints) 0 -}}
{{ toYaml $constraints }}
{{- end -}}
{{- end -}}
