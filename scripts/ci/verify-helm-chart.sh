#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CHART="${ROOT}/charts/reddb"
K8S_EXAMPLES="${ROOT}/examples/kubernetes"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT
require() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "missing required command: $1" >&2
    exit 1
  fi
}
assert_grep() {
  local pattern="$1"
  local file="$2"
  if ! grep -qE -- "$pattern" "$file"; then
    echo "expected pattern not found in ${file}: ${pattern}" >&2
    exit 1
  fi
}
assert_not_grep() {
  local pattern="$1"
  local file="$2"
  if grep -qE -- "$pattern" "$file"; then
    echo "unexpected pattern found in ${file}: ${pattern}" >&2
    exit 1
  fi
}
assert_template_fails() {
  local pattern="$1"
  shift
  local err
  if err="$(helm template smoke "${CHART}" --namespace reddb-test "$@" 2>&1 1>/dev/null)"; then
    echo "expected 'helm template $*' to fail, but it succeeded" >&2
    exit 1
  fi
  if ! printf '%s' "${err}" | grep -qE "$pattern"; then
    echo "expected failure message to match: ${pattern}" >&2
    echo "got: ${err}" >&2
    exit 1
  fi
}
require helm
VAULT=(--set auth.vaultPassphrase.existingSecret=reddb-vault)
helm lint "${CHART}" "${VAULT[@]}"
helm lint "${CHART}" -f "${CHART}/ci/standalone-values.yaml"
helm lint "${CHART}" -f "${CHART}/ci/primary-replica-values.yaml"
helm lint "${CHART}" -f "${CHART}/ci/serverless-values.yaml"
helm lint "${CHART}" -f "${CHART}/ci/cluster-values.yaml"
helm lint "${CHART}" -f "${CHART}/ci/cluster-values.yaml" --set router.enabled=true --set router.autoscaling.enabled=true
helm lint "${CHART}" -f "${CHART}/ci/cluster-values.yaml" --set cluster.witness.enabled=true
helm lint "${CHART}" -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set metrics.serviceMonitor.enabled=true \
  --set monitoring.prometheusRule.enabled=true \
  --set monitoring.grafanaDashboard.enabled=true
helm lint "${CHART}" -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set router.region=us-east-1 \
  --set grpc.tls.enabled=true \
  --set grpc.tls.secretName=reddb-grpc-tls \
  --set grpc.tls.clientCa.secretName=reddb-grpc-ca
helm template smoke "${CHART}" --namespace reddb-test "${VAULT[@]}" >"${TMP}/standalone.yaml"
helm template smoke "${CHART}" --namespace reddb-test "${VAULT[@]}" \
  --set config.startupPolicy=lazy >"${TMP}/standalone-lazy.yaml"
helm template smoke "${CHART}" --namespace reddb-test "${VAULT[@]}" \
  --set primary.persistence.existingClaim=restored.data >"${TMP}/existing-claim.yaml"
helm template smoke "${CHART}" --namespace reddb-test "${VAULT[@]}" \
  --set primary.persistence.enabled=false >"${TMP}/ephemeral.yaml"
helm template smoke "${CHART}" --namespace reddb-test "${VAULT[@]}" --set probes.type=exec >"${TMP}/exec.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/primary-replica-values.yaml" >"${TMP}/primary-replica.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  "${VAULT[@]}" \
  --set mode=primary-replica \
  --set replica.replicaCount=0 >"${TMP}/primary-replica-zero.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/serverless-values.yaml" >"${TMP}/serverless.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" >"${TMP}/cluster.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" --set cluster.replicaCount=5 \
  --set-string cluster.persistence.enabled=true \
  --set cluster.persistence.storageClass=test-retain \
  --set cluster.persistence.size=16Gi >"${TMP}/cluster-five.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set router.autoscaling.enabled=true \
  --set ingress.enabled=true \
  --set 'ingress.hosts[0].host=reddb.example.com' \
  --set 'ingress.hosts[0].paths[0].path=/' \
  --set 'ingress.hosts[0].paths[0].backend=cluster' \
  --set cluster.service.type=LoadBalancer >"${TMP}/cluster-router.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set pgWire.enabled=true \
  --set storage.memoryBudget=1536MiB >"${TMP}/cluster-pgwire.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set 'placement.allowedHostnames={worker-03,worker-06,worker-07}' >"${TMP}/cluster-pinned.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/primary-replica-values.yaml" \
  --set 'primary.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].key=reddb.io/pool' \
  --set 'primary.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].operator=In' \
  --set 'primary.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].values[0]=db' \
  --set 'replica.allowedHostnames={worker-03,worker-06,worker-07}' >"${TMP}/primary-replica-pinned.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=2 \
  --set cluster.replicationFactor=2 \
  --set cluster.region=us-east-1 \
  --set 'cluster.zones={us-east-1a,us-east-1b}' \
  --set 'cluster.voters={smoke-reddb-cluster-0,smoke-reddb-cluster-1}' \
  --set cluster.witness.enabled=true \
  --set cluster.witness.replicas=1 \
  --set cluster.witness.zone=us-east-1c \
  --set cluster.witness.pdb.enabled=true >"${TMP}/cluster-witness.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=2 \
  --set cluster.replicationFactor=2 \
  --set cluster.witness.enabled=true \
  --set cluster.witness.replicas=1 \
  --set grpc.tls.enabled=true \
  --set grpc.tls.secretName=reddb-grpc-tls \
  --set grpc.tls.clientCa.secretName=reddb-grpc-ca >"${TMP}/cluster-witness-tls.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set metrics.serviceMonitor.enabled=true \
  --set monitoring.prometheusRule.enabled=true \
  --set monitoring.prometheusRule.additionalLabels.release=kube-prometheus-stack \
  --set monitoring.grafanaDashboard.enabled=true >"${TMP}/cluster-monitoring.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set router.region=us-east-1 \
  --set grpc.tls.enabled=true \
  --set grpc.tls.secretName=reddb-grpc-tls \
  --set grpc.tls.clientCa.secretName=reddb-grpc-ca >"${TMP}/cluster-router-tls.yaml"
assert_grep 'value: "embedded"' "${TMP}/standalone.yaml"
assert_not_grep 'name: REDDB_STARTUP_POLICY' "${TMP}/standalone.yaml"
assert_grep 'name: REDDB_STARTUP_POLICY' "${TMP}/standalone-lazy.yaml"
assert_grep 'value: "lazy"' "${TMP}/standalone-lazy.yaml"
assert_template_fails 'startupPolicy|value must be one of' "${VAULT[@]}" --set config.startupPolicy=invalid
assert_grep 'value: "primary-replica-production-ha"' "${TMP}/primary-replica.yaml"
assert_grep 'name: smoke-reddb-replica' "${TMP}/primary-replica.yaml"
assert_not_grep 'app.kubernetes.io/component: replica' "${TMP}/primary-replica-zero.yaml"
assert_grep 'volumeClaimTemplates:' "${TMP}/standalone.yaml"
assert_grep 'claimName: "restored.data"' "${TMP}/existing-claim.yaml"
assert_not_grep 'volumeClaimTemplates:|kind: PersistentVolumeClaim' "${TMP}/existing-claim.yaml"
assert_not_grep 'volumeClaimTemplates:|claimName:' "${TMP}/ephemeral.yaml"
for mode in cluster primary-replica serverless; do
  assert_template_fails 'existingClaim requires mode=standalone' \
    -f "${CHART}/ci/${mode}-values.yaml" --set primary.persistence.existingClaim=restored
done
for override in storage.profile=cluster storage.preset=primary-replica-dev \
    'config.extraArgs[0]=--topology=server-less' \
    'config.extraEnv[0].name=REDDB_STORAGE_PROFILE,config.extraEnv[0].value=Clus_ter'; do
  assert_template_fails 'existingClaim requires standalone storage' "${VAULT[@]}" \
    --set primary.persistence.existingClaim=restored --set "$override"
done
for conflict in enabled=false storageClass=fast size=8Gi 'accessModes[0]=ReadWriteMany' annotations.owner=test; do
  assert_template_fails 'existingClaim requires' "${VAULT[@]}" \
    --set primary.persistence.existingClaim=restored --set "primary.persistence.${conflict}"
done
for role in cluster replica; do
  assert_template_fails 'Only primary.persistence.existingClaim' "${VAULT[@]}" \
    --set "${role}.persistence.existingClaim=restored"
done
for name in 'bad/name' 'bad..name' '-claim' 'Claim' ' ' "$(printf '%0254d' 0)"; do
  assert_template_fails 'existingClaim' "${VAULT[@]}" --set-string "primary.persistence.existingClaim=${name}"
done
assert_grep 'kind: ConfigMap' "${TMP}/serverless.yaml"
assert_grep 'name: REDDB_CONFIG_FILE' "${TMP}/serverless.yaml"
assert_grep 'value: "serverless"' "${TMP}/serverless.yaml"
assert_grep 'name: RED_BACKEND' "${TMP}/serverless.yaml"
assert_grep 'name: RED_LEASE_REQUIRED' "${TMP}/serverless.yaml"
assert_grep 'name: RED_SHUTDOWN_TIMEOUT_SECS' "${TMP}/serverless.yaml"
assert_grep 'name: RED_DRAIN_TIMEOUT_SECS' "${TMP}/serverless.yaml"
assert_template_fails 'cluster.persistence.enabled' \
  -f "${CHART}/ci/cluster-values.yaml" --set cluster.persistence.enabled=false
assert_template_fails 'cluster.persistence.enabled' \
  -f "${CHART}/ci/cluster-values.yaml" --set-string cluster.persistence.enabled=false
for size in '' 0Gi -1Gi; do
  assert_template_fails 'cluster.persistence.size' \
    -f "${CHART}/ci/cluster-values.yaml" --set-string "cluster.persistence.size=${size}"
done
assert_template_fails 'cluster and serverless' "${VAULT[@]}" \
  --set storage.preset=serverless --set storage.profile=cluster
for field in preset profile; do
  assert_template_fails 'cluster and serverless' \
    -f "${CHART}/ci/cluster-values.yaml" --set "storage.${field}=serverless"
  assert_template_fails 'cluster and serverless' \
    -f "${CHART}/ci/serverless-values.yaml" --set "storage.${field}=cluster"
done
for key in REDDB_TOPOLOGY REDDB_STORAGE_PRESET REDDB_STORAGE_PROFILE REDDB_DEPLOY_PROFILE; do
  assert_template_fails 'cluster and serverless' \
    -f "${CHART}/ci/cluster-values.yaml" \
    --set "config.extraEnv[0].name=${key},config.extraEnv[0].value=serverless"
done
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/serverless-values.yaml" \
  --set 'config.extraEnv[0].name=REDDB_STORAGE_PROFILE,config.extraEnv[0].value=Clus-ter'
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/serverless-values.yaml" \
  --set 'config.extraEnv[0].name=REDDB_STORAGE_PROFILE,config.extraEnv[0].value=' \
  --set 'config.extraEnv[1].name=REDDB_DEPLOY_PROFILE,config.extraEnv[1].value=cluster'
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/cluster-values.yaml" --set 'config.extraArgs={--storage-profile,server-less}'
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/serverless-values.yaml" --set 'config.extraArgs[0]=--storage-preset=Clus_ter'
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/cluster-values.yaml" --set 'config.extraArgs[0]=--topology=serverless'
assert_template_fails 'cluster and serverless' \
  -f "${CHART}/ci/serverless-values.yaml" --set 'config.extraArgs={--storage-profile,cluster}'
assert_grep 'name: smoke-reddb-cluster' "${TMP}/cluster.yaml"
assert_grep 'name: REDDB_CLUSTER_PEERS' "${TMP}/cluster.yaml"
assert_grep 'name: REDDB_SUPERVISOR_PEERS' "${TMP}/cluster.yaml"
assert_grep 'name: REDDB_NODE_ID' "${TMP}/cluster.yaml"
assert_grep 'name: REDDB_CLUSTER_REPLICATION_FACTOR' "${TMP}/cluster.yaml"
assert_grep 'value: "cluster"' "${TMP}/cluster.yaml"
assert_grep 'name: RED_CLUSTER_HA_INTENT' "${TMP}/cluster.yaml"
assert_grep 'smoke-reddb-cluster-0=http://smoke-reddb-cluster-0.smoke-reddb-cluster-headless.reddb-test.svc.cluster.local:55055' "${TMP}/cluster.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=zone \
  --set cluster.region=us-east-1 \
  --set 'cluster.zones={us-east-1a,us-east-1b,us-east-1c}' \
  --set 'cluster.voters={smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-cluster-2}' \
  --set cluster.topologySpreadPreset=zone >"${TMP}/cluster-regional.yaml"
assert_grep 'name: REDDB_CLUSTER_SPREAD_KEY' "${TMP}/cluster-regional.yaml"
assert_grep 'value: "zone"' "${TMP}/cluster-regional.yaml"
assert_grep 'name: REDDB_CLUSTER_FAILURE_DOMAINS' "${TMP}/cluster-regional.yaml"
assert_grep 'smoke-reddb-cluster-0=region=us-east-1,zone=us-east-1a;smoke-reddb-cluster-1=region=us-east-1,zone=us-east-1b;smoke-reddb-cluster-2=region=us-east-1,zone=us-east-1c' "${TMP}/cluster-regional.yaml"
assert_grep 'name: REDDB_CLUSTER_VOTERS' "${TMP}/cluster-regional.yaml"
assert_grep 'value: "smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-cluster-2"' "${TMP}/cluster-regional.yaml"
assert_grep 'topologyKey: topology.kubernetes.io/zone' "${TMP}/cluster-regional.yaml"
assert_grep 'whenUnsatisfiable: DoNotSchedule' "${TMP}/cluster-regional.yaml"
assert_grep 'maxSkew: 1' "${TMP}/cluster-regional.yaml"
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.topologySpreadPreset=hostname >"${TMP}/cluster-host-spread.yaml"
assert_grep 'topologyKey: kubernetes.io/hostname' "${TMP}/cluster-host-spread.yaml"
assert_grep 'whenUnsatisfiable: DoNotSchedule' "${TMP}/cluster-host-spread.yaml"
assert_template_fails 'cluster.replicationFactor .* cannot exceed cluster.replicaCount' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=4
assert_template_fails 'odd count of at least 3 voters' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set 'cluster.voters={smoke-reddb-cluster-0,smoke-reddb-cluster-1}'
assert_template_fails 'odd count of at least 3 voters' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=5 \
  --set 'cluster.voters={smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-cluster-2,smoke-reddb-cluster-3}'
assert_template_fails 'requires at least 3 distinct cluster.zones' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=zone \
  --set 'cluster.zones={us-east-1a,us-east-1b}'
assert_template_fails 'requires at least 3 distinct cluster.zones' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=zone \
  --set 'cluster.zones={us-east-1a,us-east-1a,us-east-1b}'
for key in zone disk; do
  case "$key" in
    zone) domains='smoke-reddb-cluster-0=zone=z1;smoke-reddb-cluster-1=zone=z2;smoke-reddb-cluster-2=zone=z3' ;;
    disk) domains='smoke-reddb-cluster-0=h1/d1;smoke-reddb-cluster-1=h2/d2;smoke-reddb-cluster-2=h3/d3' ;;
  esac
  helm template smoke "${CHART}" --namespace reddb-test \
    -f "${CHART}/ci/cluster-values.yaml" --set cluster.replicationFactor=3 \
    --set "cluster.spreadKey=$key" --set-string "cluster.failureDomains=$domains" >"${TMP}/spread-$key.yaml"
  assert_grep "$domains" "${TMP}/spread-$key.yaml"
done
assert_template_fails 'requires at least 3 distinct domains in cluster.failureDomains' \
  -f "${CHART}/ci/cluster-values.yaml" --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=disk \
  --set-string 'cluster.failureDomains=smoke-reddb-cluster-0=h1/d1;smoke-reddb-cluster-1=h2/d2;smoke-reddb-cluster-2=h3'
assert_template_fails 'requires at least 3 distinct domains in cluster.failureDomains' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=zone \
  --set-string 'cluster.failureDomains=smoke-reddb-cluster-0=zone=z1;smoke-reddb-cluster-1=zone=z1;smoke-reddb-cluster-2=zone=z2'
assert_template_fails 'requires cluster.zones' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.replicaCount=3 \
  --set cluster.replicationFactor=3 \
  --set cluster.spreadKey=zone
assert_grep '--pg-bind' "${TMP}/cluster-pgwire.yaml"
assert_grep '0.0.0.0:5432' "${TMP}/cluster-pgwire.yaml"
assert_grep 'name: pgwire' "${TMP}/cluster-pgwire.yaml"
assert_grep 'name: REDDB_MEMORY_BUDGET' "${TMP}/cluster-pgwire.yaml"
assert_grep 'value: "1536MiB"' "${TMP}/cluster-pgwire.yaml"
for mode_yaml in standalone serverless primary-replica cluster; do
  assert_grep 'path: /health/ready' "${TMP}/${mode_yaml}.yaml"
  assert_grep 'path: /health/live' "${TMP}/${mode_yaml}.yaml"
  assert_grep 'path: /health/startup' "${TMP}/${mode_yaml}.yaml"
  assert_grep 'failureThreshold: 360' "${TMP}/${mode_yaml}.yaml"
  assert_grep 'terminationGracePeriodSeconds: 600' "${TMP}/${mode_yaml}.yaml"
  assert_grep 'kind: NetworkPolicy' "${TMP}/${mode_yaml}.yaml"
done
assert_grep 'requiredDuringSchedulingIgnoredDuringExecution' "${TMP}/cluster.yaml"
assert_grep 'kind: PodDisruptionBudget' "${TMP}/cluster.yaml"
assert_grep 'requiredDuringSchedulingIgnoredDuringExecution' "${TMP}/primary-replica.yaml"
assert_grep 'kind: PodDisruptionBudget' "${TMP}/primary-replica.yaml"
assert_grep 'value: "http://smoke-reddb-primary-0.smoke-reddb-primary-headless.reddb-test.svc.cluster.local:55055"' "${TMP}/primary-replica.yaml"
assert_grep 'name: REDDB_SUPERVISOR_SHARED_SECRET' "${TMP}/cluster.yaml"
assert_grep 'name: REDDB_SUPERVISOR_SHARED_SECRET' "${TMP}/primary-replica.yaml"
assert_template_fails 'REDDB_SUPERVISOR_SHARED_SECRET' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set supervisor.sharedSecret.autoGenerate=false
assert_template_fails 'REDDB_SUPERVISOR_SHARED_SECRET' \
  -f "${CHART}/ci/primary-replica-values.yaml" \
  --set auth.enabled=true \
  --set supervisor.sharedSecret.autoGenerate=false
assert_template_fails 'internal gRPC/replication services must never be exposed via Ingress' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set ingress.enabled=true \
  --set 'ingress.hosts[0].host=reddb.example.com' \
  --set 'ingress.hosts[0].paths[0].path=/' \
  --set 'ingress.hosts[0].paths[0].backend=grpc'
assert_not_grep 'app.kubernetes.io/component: router' "${TMP}/cluster.yaml"
assert_not_grep 'app.kubernetes.io/component: witness' "${TMP}/cluster.yaml"
assert_grep 'name: smoke-reddb-witness$' "${TMP}/cluster-witness.yaml"
assert_grep 'name: smoke-reddb-witness-headless$' "${TMP}/cluster-witness.yaml"
assert_grep '^ +- --role$' "${TMP}/cluster-witness.yaml"
assert_grep '^ +- witness$' "${TMP}/cluster-witness.yaml"
assert_grep 'smoke-reddb-witness-0=http://smoke-reddb-witness-0\.smoke-reddb-witness-headless\.reddb-test\.svc\.cluster\.local:55055\|witness' "${TMP}/cluster-witness.yaml"
assert_grep 'value: "smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-witness-0"' "${TMP}/cluster-witness.yaml"
assert_grep 'smoke-reddb-witness-0=region=us-east-1,zone=us-east-1c' "${TMP}/cluster-witness.yaml"
assert_grep 'smoke-reddb-witness-0=https://smoke-reddb-witness-0\.smoke-reddb-witness-headless\.reddb-test\.svc\.cluster\.local:55555\|witness' "${TMP}/cluster-witness-tls.yaml"
assert_template_fails 'cluster.witness.enabled=true is only supported in mode=cluster' \
  "${VAULT[@]}" --set mode=standalone --set cluster.witness.enabled=true
assert_template_fails 'odd count of at least 3 voters' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set cluster.witness.enabled=true \
  --set 'cluster.voters={smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-cluster-2}'
assert_grep 'kind: PrometheusRule' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBClusterLeaseLost' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBClusterNodeNotAdmitted' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBClusterDegradedRanges$' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBRouterInventoryMismatch' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBClusterSnapshotThrottleSustained' "${TMP}/cluster-monitoring.yaml"
assert_grep 'alert: RedDBReplicaApplyHalted' "${TMP}/cluster-monitoring.yaml"
assert_grep 'name: smoke-reddb-grafana-dashboard' "${TMP}/cluster-monitoring.yaml"
assert_grep 'grafana_dashboard: "1"' "${TMP}/cluster-monitoring.yaml"
assert_grep 'reddb-cluster-overview.json:' "${TMP}/cluster-monitoring.yaml"
assert_grep 'kind: ServiceMonitor' "${TMP}/cluster-monitoring.yaml"
assert_grep 'name: smoke-reddb-router' "${TMP}/cluster-monitoring.yaml"
assert_grep 'name: REDDB_ROUTER_REGION' "${TMP}/cluster-router-tls.yaml"
assert_grep 'value: "us-east-1"' "${TMP}/cluster-router-tls.yaml"
assert_grep 'name: REDDB_GRPC_TLS_CERT' "${TMP}/cluster-router-tls.yaml"
assert_grep 'name: REDDB_GRPC_TLS_KEY' "${TMP}/cluster-router-tls.yaml"
assert_grep 'name: REDDB_GRPC_TLS_CLIENT_CA' "${TMP}/cluster-router-tls.yaml"
assert_grep 'mountPath: /etc/reddb/grpc-tls$' "${TMP}/cluster-router-tls.yaml"
assert_grep 'mountPath: /etc/reddb/grpc-tls-client-ca$' "${TMP}/cluster-router-tls.yaml"
assert_grep 'prometheus.io/scrape: "true"' "${TMP}/cluster-router-tls.yaml"
assert_grep 'kind: Deployment' "${TMP}/cluster-router.yaml"
assert_grep 'kind: HorizontalPodAutoscaler' "${TMP}/cluster-router.yaml"
assert_grep 'name: smoke-reddb-router' "${TMP}/cluster-router.yaml"
assert_grep 'value: "router"' "${TMP}/cluster-router.yaml"
assert_grep '--role' "${TMP}/cluster-router.yaml"
assert_template_fails 'router.autoscaling.minReplicas must not exceed maxReplicas' \
  -f "${CHART}/ci/cluster-values.yaml" --set router.enabled=true \
  --set router.autoscaling.enabled=true --set router.autoscaling.maxReplicas=1
assert_template_fails 'router HTTP and RedWire ports must be distinct' \
  -f "${CHART}/ci/cluster-values.yaml" --set router.enabled=true --set router.service.httpPort=5050
assert_template_fails 'router.enabled=true is only supported in mode=cluster' \
  "${VAULT[@]}" \
  --set mode=standalone \
  --set router.enabled=true
assert_template_fails 'router.enabled=true is only supported in mode=cluster' \
  -f "${CHART}/ci/primary-replica-values.yaml" --set router.enabled=true
assert_template_fails 'router.enabled=true requires REDDB_SUPERVISOR_SHARED_SECRET' \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set router.enabled=true \
  --set supervisor.sharedSecret.required=false \
  --set supervisor.sharedSecret.autoGenerate=false
assert_grep 'value: "cluster-member"' "${TMP}/cluster.yaml"
assert_not_grep 'name: REDDB_PRESET' "${TMP}/cluster.yaml"
assert_not_grep 'name: REDDB_USERNAME' "${TMP}/cluster.yaml"
assert_not_grep 'name: REDDB_PASSWORD' "${TMP}/cluster.yaml"
assert_not_grep 'name: REDDB_BOOTSTRAP_MANIFEST' "${TMP}/cluster.yaml"
assert_template_fails 'reserved global system range owner' \
  -f "${CHART}/ci/cluster-values.yaml" --set auth.enabled=true
helm template smoke "${CHART}" --namespace reddb-test \
  -f "${CHART}/ci/cluster-values.yaml" \
  --set auth.vault.enabled=true \
  --set auth.vault.certificate.existingSecret=reddb-cluster-cert \
  >"${TMP}/cluster-vault.yaml"
assert_grep 'name: REDDB_CERTIFICATE' "${TMP}/cluster-vault.yaml"
assert_not_grep 'name: REDDB_PASSWORD' "${TMP}/cluster-vault.yaml"
ANONYMOUS=(--set auth.enabled=false)
assert_env_count() {
  local file="$1" var="$2" expected="$3" want="$4" count
  count="$(grep -A1 -E "name: ${var}\$" "${file}" | grep -cF "value: ${expected}" || true)"
  if [ "${count}" != "${want}" ]; then
    echo "${file}: expected ${var}=${expected} ${want} time(s), found ${count}" >&2
    exit 1
  fi
}
for mode in standalone serverless primary-replica cluster cluster-router; do
  values="${mode%-router}"
  router=(--set "router.enabled=$([ "${mode}" = cluster-router ] && echo true || echo false)")
  out="${TMP}/anonymous-${mode}.yaml"
  helm template smoke "${CHART}" --namespace reddb-test \
    -f "${CHART}/ci/${values}-values.yaml" "${ANONYMOUS[@]}" "${router[@]}" >"${out}"
  workloads="$(grep -cE '^kind: (StatefulSet|Deployment)' "${out}")"
  assert_env_count "${out}" REDDB_BOOTSTRAP_PRESET '""' "${workloads}"
  assert_env_count "${out}" REDDB_AUTH '"false"' "${workloads}"
  assert_env_count "${out}" REDDB_REQUIRE_AUTH '"false"' "${workloads}"
  assert_env_count "${out}" REDDB_NO_AUTH '"true"' "${workloads}"
  assert_not_grep 'name: REDDB_(VAULT_PASSPHRASE|REPLICATION_)' "${out}"
done
assert_keeps_image_auth() {
  helm template smoke "${CHART}" --namespace reddb-test "$@" >"${TMP}/image-auth.yaml"
  assert_not_grep 'name: REDDB_(NO_AUTH|AUTH|REQUIRE_AUTH)$' "${TMP}/image-auth.yaml"
}
assert_keeps_image_auth "${ANONYMOUS[@]}" --set config.vault=true
assert_keeps_image_auth "${ANONYMOUS[@]}" --set 'config.extraEnv[0].name=REDDB_PASSWORD_FILE' --set 'config.extraEnv[0].value=/run/secrets/password'
assert_keeps_image_auth "${ANONYMOUS[@]}" --set 'config.extraEnvFrom[0].secretRef.name=reddb-credentials'
assert_keeps_image_auth "${ANONYMOUS[@]}" --set 'config.extraArgs[0]=--require-auth'
assert_keeps_image_auth -f "${CHART}/ci/cluster-values.yaml" --set auth.vault.enabled=true --set auth.vault.certificate.existingSecret=reddb-cluster-cert
assert_template_fails 'auth.vaultPassphrase.existingSecret'
assert_template_fails 'mode=cluster needs auth.enabled=false' --set mode=cluster
assert_keeps_image_auth --set 'config.extraEnv[0].name=REDDB_VAULT_PASSPHRASE' --set 'config.extraEnv[0].value=x'
assert_keeps_image_auth "${VAULT[@]}"
assert_grep 'name: REDDB_PASSWORD$' "${TMP}/image-auth.yaml"
assert_env_count "${TMP}/image-auth.yaml" REDDB_VAULT '"true"' 1
assert_not_grep 'name: REDDB_BOOTSTRAP_PRESET$' "${TMP}/image-auth.yaml"
assert_keeps_image_auth -f "${CHART}/ci/primary-replica-values.yaml" --set replication.commitPolicy=quorum
assert_env_count "${TMP}/image-auth.yaml" REDDB_BOOTSTRAP_PRESET '""' 1
assert_env_count "${TMP}/image-auth.yaml" REDDB_VAULT '"true"' 2
assert_env_count "${TMP}/image-auth.yaml" REDDB_REPLICATION_USERNAME '"$(POD_NAME)"' 1
assert_env_count "${TMP}/image-auth.yaml" REDDB_REPLICATION_API_KEY_FILE '"/run/secrets/reddb-replication/$(POD_NAME)"' 1
assert_env_count "${TMP}/image-auth.yaml" RED_REPLICATION_QUORUM_MIN_REPLICAS '"2"' 2
assert_grep 'secretName: smoke-reddb-replication$' "${TMP}/image-auth.yaml"
commit_policy=(-f "${CHART}/ci/primary-replica-values.yaml" --set replication.commitDeadlineMs=1200)
for policy in "--set replication.commitPolicy=ack_n --set replication.commitAckN=2"   "--set-string replication.commitPolicy=ack_n=2"; do
  # shellcheck disable=SC2086
  helm template smoke "${CHART}" --namespace reddb-test "${commit_policy[@]}" ${policy} >"${TMP}/ack-n.yaml"
  assert_env_count "${TMP}/ack-n.yaml" RED_PRIMARY_COMMIT_POLICY '"ack_n=2"' 2
  assert_env_count "${TMP}/ack-n.yaml" RED_REPLICATION_ACK_TIMEOUT_MS '"1200"' 2
  assert_not_grep 'name: RED_PRIMARY_COMMIT_(ACK_N|DEADLINE_MS)$' "${TMP}/ack-n.yaml"
done
assert_template_fails 'commitPolicy=ack_n needs replication.commitAckN' "${commit_policy[@]}" --set replication.commitPolicy=ack_n
assert_template_fails 'commitAckN needs replication.commitPolicy=ack_n' "${commit_policy[@]}" --set replication.commitAckN=2
assert_template_fails 'commitPolicy' "${commit_policy[@]}" --set replication.commitPolicy=remote_wal
for role in primary replica; do
  if [ "$(grep -A1 -E '^ +- --role$' "${TMP}/image-auth.yaml" | grep -cE "^ +- ${role}\$")" != 1 ]; then
    echo "expected --role ${role} exactly once" >&2
    exit 1
  fi
done
PYTHON_BIN=""
for candidate in python3 python; do
  if command -v "${candidate}" >/dev/null 2>&1 && "${candidate}" -c 'import sys' >/dev/null 2>&1; then
    PYTHON_BIN="${candidate}"
    break
  fi
done
if [ -n "${PYTHON_BIN}" ]; then
  "${PYTHON_BIN}" -m json.tool "${CHART}/dashboards/reddb-cluster-overview.json" >/dev/null
elif command -v jq >/dev/null 2>&1; then
  jq empty "${CHART}/dashboards/reddb-cluster-overview.json"
fi
if [ -n "${PYTHON_BIN}" ]; then
  "${PYTHON_BIN}" - "${TMP}" "${CHART}" "${K8S_EXAMPLES}" <<'PY'
import json
import pathlib
import sys

try:
    import yaml
except ImportError:
    print("PyYAML not installed; skipping structural YAML check (helm lint/template already passed)")
    sys.exit(0)

tmp_dir = pathlib.Path(sys.argv[1])
chart_dir = pathlib.Path(sys.argv[2])
examples_dir = pathlib.Path(sys.argv[3])

# 1. Validate values.schema.json parses as valid JSON and Chart.yaml has Artifact Hub metadata
schema = json.loads((chart_dir / "values.schema.json").read_text(encoding="utf-8"))
assert schema.get("type") == "object", "values.schema.json root must be object"

chart_meta = yaml.safe_load((chart_dir / "Chart.yaml").read_text(encoding="utf-8"))
for key in ("apiVersion", "name", "version", "appVersion", "home", "sources", "keywords", "maintainers", "icon", "annotations"):
    assert chart_meta.get(key), f"Chart.yaml missing required metadata field: {key}"
assert chart_meta["annotations"].get("artifacthub.io/category") == "database", "Chart.yaml missing artifacthub.io/category"

try:
    import jsonschema
    default_values = yaml.safe_load((chart_dir / "values.yaml").read_text(encoding="utf-8"))
    jsonschema.validate(default_values, schema)
except ImportError:
    pass


def check_k8s_docs(label: str, path: pathlib.Path, require_anti_affinity: bool = False, require_pdb: bool = False, require_supervisor_secret: bool = False, expect_kind: str | None = None):
    raw = path.read_text(encoding="utf-8")
    docs = [d for d in yaml.safe_load_all(raw) if d]
    assert docs, f"{label}: rendered empty YAML"

    client_services = []
    headless_services = []
    workloads = []
    pdbs = []
    netpols = []

    for doc in docs:
        kind = doc.get("kind")
        name = doc.get("metadata", {}).get("name", "<unnamed>")
        spec = doc.get("spec", {}) or {}
        if kind == "Service":
            if spec.get("clusterIP") == "None":
                headless_services.append((name, spec))
            else:
                client_services.append((name, spec))
        elif kind in ("StatefulSet", "Deployment"):
            workloads.append((kind, name, spec))
        elif kind == "PodDisruptionBudget":
            pdbs.append((name, spec))
        elif kind == "NetworkPolicy":
            netpols.append((name, spec))

    assert client_services, f"{label}: expected at least one Client Service"
    for name, spec in client_services:
        assert spec.get("sessionAffinity") == "None", f"{label}: Client Service {name} must set sessionAffinity: None"
        for p in spec.get("ports", []) or []:
            pname = str(p.get("name", ""))
            pnum = p.get("port")
            assert pnum not in (55055, 55555) and "grpc" not in pname.lower(), (
                f"{label}: Client Service {name} MUST NOT expose internal gRPC port ({pname}:{pnum})"
            )

    for name, spec in headless_services:
        for p in spec.get("ports", []) or []:
            pname = str(p.get("name", ""))
            pnum = p.get("port")
            assert "grpc" in pname.lower() or pnum in (55055, 55555), (
                f"{label}: Private Headless Service {name} should expose internal gRPC/replication ports only (got {pname}:{pnum})"
            )

    assert workloads, f"{label}: expected at least one StatefulSet or Deployment"
    if expect_kind:
        assert any(k == expect_kind for k, _, _ in workloads), f"{label}: expected workload kind {expect_kind}"

    for kind, name, spec in workloads:
        comp = (spec.get("template", {}).get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/component")
        pod_spec = spec.get("template", {}).get("spec", {}) or {}
        if require_anti_affinity:
            anti = (pod_spec.get("affinity") or {}).get("podAntiAffinity") or {}
            req_terms = anti.get("requiredDuringSchedulingIgnoredDuringExecution") or []
            assert req_terms, f"{label}: {kind}/{name} must configure requiredDuringSchedulingIgnoredDuringExecution podAntiAffinity"
        containers = pod_spec.get("containers") or []
        assert containers, f"{label}: {kind}/{name} has no containers"
        main = containers[0]
        readiness = main.get("readinessProbe") or {}
        if comp == "witness":
            assert (readiness.get("tcpSocket") or {}).get("port") in ("grpc", "grpc-tls"), (
                f"{label}: {kind}/{name} witness readinessProbe must use tcpSocket on grpc/grpc-tls"
            )
        else:
            assert (readiness.get("httpGet") or {}).get("path") == "/health/ready", (
                f"{label}: {kind}/{name} readinessProbe must use httpGet /health/ready"
            )
        if require_supervisor_secret:
            env = main.get("env") or []
            sup = [e for e in env if e.get("name") == "REDDB_SUPERVISOR_SHARED_SECRET"]
            assert sup and "secretKeyRef" in (sup[0].get("valueFrom") or {}), (
                f"{label}: {kind}/{name} must inject REDDB_SUPERVISOR_SHARED_SECRET via secretKeyRef"
            )

    if require_pdb:
        assert pdbs, f"{label}: expected PodDisruptionBudget"

    # Verify NetworkPolicy never mixes port 55055 with external/namespace ingress
    for name, spec in netpols:
        for rule in spec.get("ingress", []) or []:
            ports = [p.get("port") for p in (rule.get("ports") or [])]
            if 55055 in ports or 55555 in ports:
                from_peers = rule.get("from") or []
                assert from_peers, f"{label}: NetworkPolicy {name} gRPC rule must restrict `from`"
                for peer in from_peers:
                    assert "podSelector" in peer and "namespaceSelector" not in peer, (
                        f"{label}: NetworkPolicy {name} gRPC rule must restrict strictly to podSelector (got {peer})"
                    )


# Validate all 4 rendered Helm topologies + optional stateless router tier (`B-118e`)
check_k8s_docs("helm:standalone", tmp_dir / "standalone.yaml")
for filename, expected_volume in [
    ("existing-claim.yaml", {"name": "data", "persistentVolumeClaim": {"claimName": "restored.data"}}),
    ("ephemeral.yaml", {"name": "data", "emptyDir": {}}),
]:
    docs = yaml.safe_load_all((tmp_dir / filename).read_text(encoding="utf-8"))
    sts, = [doc["spec"] for doc in docs if doc and doc["kind"] == "StatefulSet"]
    assert sts["replicas"] == 1 and "volumeClaimTemplates" not in sts
    pod = sts["template"]["spec"]
    assert [v for v in pod["volumes"] if v["name"] == "data"] == [expected_volume]
    assert {"name": "data", "mountPath": "/data"} in pod["containers"][0]["volumeMounts"]

exec_docs = yaml.safe_load_all((tmp_dir / "exec.yaml").read_text(encoding="utf-8"))
workload = next(d for d in exec_docs if d and d.get("kind") in ("Deployment", "StatefulSet"))
container = next(c for c in workload["spec"]["template"]["spec"]["containers"] if "readinessProbe" in c)
for probe, args in [("startupProbe", []), ("livenessProbe", []), ("readinessProbe", ["ready"])]:
    command = container[probe]["exec"]["command"]
    assert command == ["/usr/local/bin/red", "health", *args, "--http", "--bind", "127.0.0.1:5000"], (probe, command)
check_k8s_docs("helm:serverless", tmp_dir / "serverless.yaml")
check_k8s_docs("helm:primary-replica", tmp_dir / "primary-replica.yaml", require_anti_affinity=True, require_pdb=True, require_supervisor_secret=True)
check_k8s_docs("helm:cluster", tmp_dir / "cluster.yaml", require_anti_affinity=True, require_pdb=True, require_supervisor_secret=True)
for filename, members, size, storage_class in [
    ("cluster.yaml", 3, "20Gi", None),
    ("cluster-five.yaml", 5, "16Gi", "test-retain"),
]:
    docs = yaml.safe_load_all((tmp_dir / filename).read_text(encoding="utf-8"))
    sts, = [doc["spec"] for doc in docs if doc and doc["kind"] == "StatefulSet"]
    assert sts["replicas"] == members
    claim, = sts["volumeClaimTemplates"]
    assert claim["metadata"]["name"] == "data"
    assert claim["spec"]["accessModes"] == ["ReadWriteOnce"]
    assert claim["spec"]["resources"]["requests"]["storage"] == size
    assert claim["spec"].get("storageClassName") == storage_class
    pod = sts["template"]["spec"]
    assert all(v["name"] != "data" for v in pod.get("volumes", []))
    assert any(v["name"] == "data" and v["mountPath"] == "/data"
               for v in pod["containers"][0]["volumeMounts"])

check_k8s_docs("helm:cluster-router", tmp_dir / "cluster-router.yaml", require_anti_affinity=False, require_pdb=True, require_supervisor_secret=True, expect_kind="Deployment")

# Verify cluster-router keeps data Service strictly ClusterIP and grants router -> data 55055 via podSelector only
router_docs = [d for d in yaml.safe_load_all((tmp_dir / "cluster-router.yaml").read_text(encoding="utf-8")) if d]
data_svc = [d for d in router_docs if d.get("kind") == "Service" and d.get("metadata", {}).get("name") == "smoke-reddb-cluster"]
assert data_svc and data_svc[0]["spec"]["type"] == "ClusterIP", f"data cluster Service must be forced ClusterIP when router.enabled=true: {data_svc}"
router_dep = [d for d in router_docs if d.get("kind") == "Deployment" and d.get("metadata", {}).get("name") == "smoke-reddb-router"]
assert router_dep, "missing Deployment/smoke-reddb-router"
pdb_components = {d["spec"]["selector"]["matchLabels"]["app.kubernetes.io/component"]
                  for d in router_docs if d["kind"] == "PodDisruptionBudget"}
assert pdb_components == {"cluster", "router"}, f"expected separate disruption budgets: {pdb_components}"
router_pod = router_dep[0]["spec"]["template"]["spec"]
assert not any("persistentVolumeClaim" in v for v in router_pod.get("volumes", [])), "router must have zero PVCs"
ingress_backends = [
    path["backend"]["service"]["name"]
    for d in router_docs if d.get("kind") == "Ingress"
    for rule in d["spec"]["rules"] for path in rule["http"]["paths"]
]
assert ingress_backends == ["smoke-reddb-router"], f"ingress bypasses router: {ingress_backends}"
router_hpa = [d for d in router_docs if d.get("kind") == "HorizontalPodAutoscaler" and d.get("metadata", {}).get("name") == "smoke-reddb-router"]
assert router_hpa, "missing HorizontalPodAutoscaler/smoke-reddb-router"
assert "replicas" not in router_dep[0]["spec"], "HPA must manage replica count"
assert router_hpa[0]["spec"]["scaleTargetRef"]["name"] == "smoke-reddb-router"
router_svc = next(d for d in router_docs if d["kind"] == "Service" and d["metadata"]["name"] == "smoke-reddb-router")
assert {p["port"] for p in router_svc["spec"]["ports"]} == {5000, 5050}
assert router_svc["spec"]["selector"] == router_dep[0]["spec"]["selector"]["matchLabels"]
assert data_svc[0]["spec"]["selector"]["app.kubernetes.io/component"] == "cluster"
assert any(e["name"] == "REDDB_SUPERVISOR_SHARED_SECRET" and "secretKeyRef" in e["valueFrom"]
           for e in router_pod["containers"][0]["env"]), "missing router supervisor Secret reference"
cluster_np = [d for d in router_docs if d.get("kind") == "NetworkPolicy" and d.get("metadata", {}).get("name") == "smoke-reddb-cluster"]
assert cluster_np, "missing NetworkPolicy/smoke-reddb-cluster"
for rule in cluster_np[0]["spec"]["ingress"]:
    ports = {p["port"] for p in rule["ports"]}
    if ports.intersection({5000, 5050}):
        assert all(source["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == "cluster"
                   for source in rule["from"]), f"direct access to data client ports: {rule}"
grpc_rules = [r for r in cluster_np[0]["spec"]["ingress"] if any(p.get("port") == 55055 for p in r.get("ports", []))]
assert grpc_rules and any((p.get("podSelector") or {}).get("matchLabels", {}).get("app.kubernetes.io/component") == "router" for p in grpc_rules[0].get("from", [])), (
    f"cluster NetworkPolicy must allow router pods on 55055: {grpc_rules}"
)

# Validate cluster witness tier (`cluster.witness.enabled=true`)
check_k8s_docs("helm:cluster-witness", tmp_dir / "cluster-witness.yaml", require_anti_affinity=True, require_pdb=True, require_supervisor_secret=True, expect_kind="StatefulSet")
witness_docs = [d for d in yaml.safe_load_all((tmp_dir / "cluster-witness.yaml").read_text(encoding="utf-8")) if d]
witness_sts = next(d for d in witness_docs if d.get("kind") == "StatefulSet" and d["metadata"]["name"] == "smoke-reddb-witness")
assert witness_sts["spec"]["replicas"] == 1
assert witness_sts["spec"]["serviceName"] == "smoke-reddb-witness-headless"
witness_claim, = witness_sts["spec"]["volumeClaimTemplates"]
assert witness_claim["spec"]["resources"]["requests"]["storage"] == "1Gi"
witness_container = witness_sts["spec"]["template"]["spec"]["containers"][0]
assert witness_container["args"][:3] == ["server", "--role", "witness"], witness_container["args"]
assert witness_container["securityContext"]["runAsNonRoot"] is True
assert witness_container["securityContext"]["readOnlyRootFilesystem"] is True
assert witness_container["securityContext"]["allowPrivilegeEscalation"] is False
witness_env = {e["name"]: e.get("value") for e in witness_container["env"]}
assert "|witness" in (witness_env.get("REDDB_CLUSTER_PEERS") or ""), witness_env.get("REDDB_CLUSTER_PEERS")
assert witness_env.get("REDDB_CLUSTER_VOTERS") == "smoke-reddb-cluster-0,smoke-reddb-cluster-1,smoke-reddb-witness-0", witness_env.get("REDDB_CLUSTER_VOTERS")
assert "smoke-reddb-witness-0=region=us-east-1,zone=us-east-1c" in (witness_env.get("REDDB_CLUSTER_FAILURE_DOMAINS") or "")
witness_pdb = [d for d in witness_docs if d.get("kind") == "PodDisruptionBudget" and d["metadata"]["name"] == "smoke-reddb-witness"]
assert witness_pdb, "missing PodDisruptionBudget/smoke-reddb-witness"
witness_np = next(d for d in witness_docs if d.get("kind") == "NetworkPolicy" and d["metadata"]["name"] == "smoke-reddb-witness")
witness_np_from = {p["podSelector"]["matchLabels"]["app.kubernetes.io/component"] for p in witness_np["spec"]["ingress"][0]["from"]}
assert witness_np_from == {"cluster", "witness"}, witness_np_from
cluster_witness_np = next(d for d in witness_docs if d.get("kind") == "NetworkPolicy" and d["metadata"]["name"] == "smoke-reddb-cluster")
cluster_witness_grpc = [r for r in cluster_witness_np["spec"]["ingress"] if any(p.get("port") == 55055 for p in r.get("ports", []))]
assert any((p.get("podSelector") or {}).get("matchLabels", {}).get("app.kubernetes.io/component") == "witness" for p in cluster_witness_grpc[0]["from"]), cluster_witness_grpc

# Validate witness gRPC TLS mounts
witness_tls_docs = [d for d in yaml.safe_load_all((tmp_dir / "cluster-witness-tls.yaml").read_text(encoding="utf-8")) if d]
witness_tls_sts = next(d for d in witness_tls_docs if d.get("kind") == "StatefulSet" and d["metadata"]["name"] == "smoke-reddb-witness")
witness_tls_pod = witness_tls_sts["spec"]["template"]["spec"]
witness_tls_c = witness_tls_pod["containers"][0]
assert {v["name"] for v in witness_tls_pod["volumes"]}.issuperset({"grpc-tls", "grpc-tls-client-ca"})
assert {m["name"] for m in witness_tls_c["volumeMounts"]}.issuperset({"grpc-tls", "grpc-tls-client-ca"})

# Validate PrometheusRule, Grafana Dashboard ConfigMap, and Router ServiceMonitor
mon_docs = [d for d in yaml.safe_load_all((tmp_dir / "cluster-monitoring.yaml").read_text(encoding="utf-8")) if d]
prom_rules = [d for d in mon_docs if d.get("kind") == "PrometheusRule"]
assert len(prom_rules) == 1, f"expected 1 PrometheusRule, got {len(prom_rules)}"
prom_rule = prom_rules[0]
assert prom_rule["apiVersion"] == "monitoring.coreos.com/v1"
assert prom_rule["metadata"]["labels"].get("release") == "kube-prometheus-stack"
rules = prom_rule["spec"]["groups"][0]["rules"]
alert_names = {r["alert"] for r in rules if "alert" in r}
required_alerts = {
    "RedDBClusterLeaseLost",
    "RedDBClusterNodeNotAdmitted",
    "RedDBClusterDegradedRanges",
    "RedDBClusterDegradedRangesCritical",
    "RedDBRouterInventoryMismatch",
    "RedDBClusterSnapshotThrottleSustained",
    "RedDBReplicaApplyHalted",
    "RedDBAutonomousPlacementCircuitOpen",
    "RedDBOnlineSchemaChangeFailures",
    "RedDBDistributedJoinErrors",
    "RedDBRouterTlsReloadFailures",
}
assert required_alerts.issubset(alert_names), f"missing alerts: {required_alerts - alert_names}"
for r in rules:
    assert r.get("expr") and r.get("for") and r.get("labels", {}).get("severity"), f"incomplete alert rule: {r}"
    assert r.get("annotations", {}).get("summary") and r.get("annotations", {}).get("description"), f"missing annotations: {r}"

dash_cm = next(d for d in mon_docs if d.get("kind") == "ConfigMap" and d["metadata"]["name"] == "smoke-reddb-grafana-dashboard")
assert dash_cm["metadata"]["labels"].get("grafana_dashboard") == "1"
assert dash_cm["metadata"]["annotations"].get("grafana_folder") == "RedDB"
dash_json = json.loads(dash_cm["data"]["reddb-cluster-overview.json"])
assert dash_json.get("uid") == "reddb-cluster-overview"
assert dash_json.get("title") == "RedDB Cluster Overview"
panel_titles = [p.get("title", "") for p in dash_json.get("panels", [])]
assert len(panel_titles) >= 6, f"expected cluster overview panels, got {panel_titles}"
dash_exprs = " ".join(t.get("expr", "") for p in dash_json["panels"] for t in p.get("targets", []))
for metric in (
    "reddb_cluster_lease_valid",
    "reddb_cluster_supervisor_term",
    "reddb_cluster_admitted",
    "reddb_cluster_degraded_ranges",
    "reddb_cluster_control_plane_commit_index",
    "reddb_cluster_control_plane_applied_index",
    "reddb_cluster_local_handled_total",
    "reddb_cluster_forwarded_requests_total",
    "reddb_router_local_region_mirror_reads_total",
    "reddb_router_forward_requests_total",
    "reddb_cluster_snapshot_throttle_wait_ms_total",
    "reddb_cluster_snapshot_apply_in_flight",
    "reddb_cluster_snapshot_apply_limit",
    "reddb_router_inventory_mismatch_total",
    "reddb_cluster_parallel_commits_total",
    "reddb_cluster_mirror_inflight_bytes",
    "reddb_cluster_mirror_backpressure_waits_total",
    "reddb_cluster_follower_reads_local_total",
    "reddb_cluster_follower_reads_fallback_total",
    "reddb_cluster_gossip_rounds_total",
    "reddb_cluster_gossip_catalog_sync_triggers_total",
    "reddb_router_pgwire_active_connections",
    "reddb_router_pgwire_queries_total",
    "reddb_router_topology_watch_deltas_total",
    "reddb_router_moved_retries_total",
    "reddb_cluster_dist_join_total",
    "reddb_cluster_dist_join_colocated_total",
    "reddb_cluster_dist_join_broadcast_total",
    "reddb_cluster_dist_join_hash_shuffle_total",
    "reddb_cluster_dist_join_errors_total",
    "reddb_cluster_online_schema_active_jobs",
    "reddb_cluster_online_schema_jobs_completed_total",
    "reddb_cluster_online_schema_jobs_failed_total",
    "reddb_cluster_online_schema_backfill_rows_total",
    "reddb_cluster_autonomous_placement_cycles_total",
    "reddb_cluster_autonomous_placement_actions_applied_total",
    "reddb_cluster_autonomous_placement_circuit_open",
):
    assert metric in dash_exprs, f"Grafana dashboard missing metric {metric}"

service_monitors = [d for d in mon_docs if d.get("kind") == "ServiceMonitor"]
assert {sm["metadata"]["name"] for sm in service_monitors} == {"smoke-reddb", "smoke-reddb-router"}, service_monitors
for sm in service_monitors:
    assert sm["spec"]["selector"]["matchLabels"].get("reddb.io/service-role") == "client"
    assert sm["spec"]["endpoints"][0]["port"] == "http"
    assert sm["spec"]["endpoints"][0]["path"] == "/metrics"

# Validate router.region + grpc.tls + Prometheus scrape annotations on router Deployment
check_k8s_docs("helm:cluster-router-tls", tmp_dir / "cluster-router-tls.yaml", require_anti_affinity=False, require_pdb=True, require_supervisor_secret=True, expect_kind="Deployment")
rtls_docs = [d for d in yaml.safe_load_all((tmp_dir / "cluster-router-tls.yaml").read_text(encoding="utf-8")) if d]
rtls_dep = next(d for d in rtls_docs if d.get("kind") == "Deployment" and d["metadata"]["name"] == "smoke-reddb-router")
rtls_pod = rtls_dep["spec"]["template"]["spec"]
rtls_ann = rtls_dep["spec"]["template"]["metadata"]["annotations"]
assert rtls_ann.get("prometheus.io/scrape") == "true"
assert rtls_ann.get("prometheus.io/port") == "5000"
assert rtls_ann.get("prometheus.io/path") == "/metrics"
rtls_c = rtls_pod["containers"][0]
rtls_env = {e["name"]: e.get("value") for e in rtls_c["env"]}
assert rtls_env.get("REDDB_ROUTER_REGION") == "us-east-1"
assert rtls_env.get("REDDB_GRPC_TLS_CERT") == "/etc/reddb/grpc-tls/tls.crt"
assert rtls_env.get("REDDB_GRPC_TLS_KEY") == "/etc/reddb/grpc-tls/tls.key"
assert rtls_env.get("REDDB_GRPC_TLS_CLIENT_CA") == "/etc/reddb/grpc-tls-client-ca/ca.crt"
assert "https://" in (rtls_env.get("REDDB_CLUSTER_PEERS") or "")
assert {v["name"] for v in rtls_pod["volumes"]}.issuperset({"grpc-tls", "grpc-tls-client-ca"})
assert {m["name"] for m in rtls_c["volumeMounts"]}.issuperset({"grpc-tls", "grpc-tls-client-ca"})

# Validate composable placement.allowedHostnames / affinity.nodeAffinity + required podAntiAffinity (`B-110b`)
def check_composable_affinity(label: str, path: pathlib.Path, expected_exprs_by_component: dict[str, tuple[str, list[str]]]):
    docs = [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]
    seen = set()
    for doc in docs:
        if doc.get("kind") != "StatefulSet":
            continue
        comp = (doc.get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/component")
        if comp not in expected_exprs_by_component:
            continue
        seen.add(comp)
        affinity = ((doc.get("spec") or {}).get("template", {}).get("spec") or {}).get("affinity") or {}
        anti_req = (affinity.get("podAntiAffinity") or {}).get("requiredDuringSchedulingIgnoredDuringExecution") or []
        assert anti_req, f"{label} ({comp}): required podAntiAffinity was dropped when nodeAffinity/allowedHostnames was set!"
        node_terms = ((affinity.get("nodeAffinity") or {}).get("requiredDuringSchedulingIgnoredDuringExecution") or {}).get("nodeSelectorTerms") or []
        assert node_terms, f"{label} ({comp}): missing required nodeAffinity terms"
        exp_key, exp_vals = expected_exprs_by_component[comp]
        matched = False
        for term in node_terms:
            for expr in term.get("matchExpressions") or []:
                if expr.get("key") == exp_key and expr.get("operator") == "In" and expr.get("values") == exp_vals:
                    matched = True
        assert matched, f"{label} ({comp}): expected nodeAffinity {exp_key} In {exp_vals}, got {node_terms}"
    assert seen == set(expected_exprs_by_component.keys()), f"{label}: missing StatefulSet components {set(expected_exprs_by_component) - seen}"

check_composable_affinity(
    "helm:cluster-pinned",
    tmp_dir / "cluster-pinned.yaml",
    {"cluster": ("kubernetes.io/hostname", ["worker-03", "worker-06", "worker-07"])},
)
check_composable_affinity(
    "helm:primary-replica-pinned",
    tmp_dir / "primary-replica-pinned.yaml",
    {
        "primary": ("reddb.io/pool", ["db"]),
        "replica": ("kubernetes.io/hostname", ["worker-03", "worker-06", "worker-07"]),
    },
)

# Validate curated plain Kubernetes examples for all 4 modes + legacy reference
check_k8s_docs("examples:standalone", examples_dir / "standalone" / "manifest.yaml", expect_kind="StatefulSet")
check_k8s_docs("examples:serverless", examples_dir / "serverless" / "manifest.yaml", expect_kind="Deployment")
check_k8s_docs("examples:primary-replica", examples_dir / "primary-replica" / "manifest.yaml", require_anti_affinity=True, require_pdb=True, require_supervisor_secret=True, expect_kind="StatefulSet")
check_k8s_docs("examples:cluster", examples_dir / "cluster" / "manifest.yaml", require_anti_affinity=True, require_pdb=True, require_supervisor_secret=True, expect_kind="StatefulSet")
check_k8s_docs("examples:reddb.yaml", examples_dir / "reddb.yaml", expect_kind="StatefulSet")

for required_doc in (
    examples_dir / "README.md",
    examples_dir / "standalone" / "README.md",
    examples_dir / "serverless" / "README.md",
    examples_dir / "primary-replica" / "README.md",
    examples_dir / "cluster" / "README.md",
):
    assert required_doc.is_file(), f"missing required Kubernetes example doc: {required_doc}"

print("structural Kubernetes YAML, network-separation, anti-affinity, and example checks passed")
PY
fi
COMPOSE_CLUSTER="${ROOT}/examples/docker-compose.cluster.yml"
COMPOSE_VAULT="${ROOT}/examples/docker-compose.vault.yml"
assert_grep 'REDDB_NODE_ROLE: cluster-member' "${COMPOSE_CLUSTER}"
assert_not_grep 'REDDB_USERNAME:' "${COMPOSE_CLUSTER}"
assert_not_grep 'REDDB_PASSWORD:' "${COMPOSE_CLUSTER}"
assert_not_grep 'REDDB_PRESET:' "${COMPOSE_CLUSTER}"
assert_not_grep 'REDDB_BOOTSTRAP_MANIFEST:' "${COMPOSE_CLUSTER}"
assert_grep 'print-certificate' "${COMPOSE_VAULT}"
assert_grep 'Bootstrap the same Docker volume the server will use' "${COMPOSE_VAULT}"
echo "helm chart topology verification passed"
