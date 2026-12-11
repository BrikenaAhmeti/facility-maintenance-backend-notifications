#!/usr/bin/env bash
set -euo pipefail

: "${KUBE_POSTGRES_PASSWORD:?Set KUBE_POSTGRES_PASSWORD}"
: "${KUBE_RABBITMQ_PASSWORD:?Set KUBE_RABBITMQ_PASSWORD}"
: "${KUBE_TLS_CERT_FILE:?Set KUBE_TLS_CERT_FILE}"
: "${KUBE_TLS_KEY_FILE:?Set KUBE_TLS_KEY_FILE}"

repoDir="$(cd -- "$(dirname -- "$0")/.." && pwd)"
kubectlArgs=(--context "${KUBE_CONTEXT:-kind-domus}")

umask 077
bootstrapDir=$(mktemp -d)
trap 'rm -rf -- "$bootstrapDir"' EXIT

printf '%s' "$KUBE_POSTGRES_PASSWORD" > "$bootstrapDir/postgres-password"
printf '%s' "$KUBE_RABBITMQ_PASSWORD" > "$bootstrapDir/rabbitmq-password"

kubectl "${kubectlArgs[@]}" -n domus create secret generic postgres-credentials \
  --from-file="password=$bootstrapDir/postgres-password" --dry-run=client -o yaml \
  > "$bootstrapDir/postgres.yaml"
kubectl "${kubectlArgs[@]}" -n domus create secret generic rabbitmq-credentials \
  --from-file="password=$bootstrapDir/rabbitmq-password" --dry-run=client -o yaml \
  > "$bootstrapDir/rabbitmq.yaml"
kubectl "${kubectlArgs[@]}" -n domus create secret tls domus-tls \
  --cert="$KUBE_TLS_CERT_FILE" --key="$KUBE_TLS_KEY_FILE" --dry-run=client -o yaml \
  > "$bootstrapDir/tls.yaml"
kubectl "${kubectlArgs[@]}" -n domus create configmap postgres-init \
  --from-file="init.sql=$repoDir/database/postgres/init.sql" --dry-run=client -o yaml \
  > "$bootstrapDir/postgres-init.yaml"

kubectl "${kubectlArgs[@]}" apply --server-side -f "$repoDir/infra/kubernetes/namespace.yaml"
kubectl "${kubectlArgs[@]}" -n domus apply --server-side \
  -f "$bootstrapDir/postgres.yaml" \
  -f "$bootstrapDir/rabbitmq.yaml" \
  -f "$bootstrapDir/tls.yaml" \
  -f "$bootstrapDir/postgres-init.yaml"
