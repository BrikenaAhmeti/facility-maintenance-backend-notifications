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

resources=(
  -f "$bootstrapDir/postgres.yaml"
  -f "$bootstrapDir/rabbitmq.yaml"
  -f "$bootstrapDir/tls.yaml"
  -f "$bootstrapDir/postgres-init.yaml"
)

if [[ -n "${GRAFANA_ADMIN_PASSWORD:-}" ]]; then
  printf '%s' "$GRAFANA_ADMIN_PASSWORD" > "$bootstrapDir/grafana-password"
  kubectl "${kubectlArgs[@]}" -n domus create secret generic grafana-admin \
    --from-file="password=$bootstrapDir/grafana-password" --dry-run=client -o yaml \
    > "$bootstrapDir/grafana.yaml"
  resources+=(-f "$bootstrapDir/grafana.yaml")
fi

for appEnv in "$@"; do
  service="${appEnv%%=*}"
  envFile="${appEnv#*=}"
  case "$service" in
    identity|property|maintenance|notification) ;;
    *)
      printf 'Expected a backend env file as <service>=<path>.\n' >&2
      exit 1
      ;;
  esac
  if [[ "$appEnv" != *=* || ! -f "$envFile" || ! -r "$envFile" ]]; then
    printf 'Expected a readable env file for %s.\n' "$service" >&2
    exit 1
  fi

  secretFile="$bootstrapDir/$service-env.yaml"
  if [[ -e "$secretFile" ]]; then
    printf 'Provide one env file for %s.\n' "$service" >&2
    exit 1
  fi
  kubectl "${kubectlArgs[@]}" -n domus create secret generic "$service-env" \
    --from-env-file="$envFile" --dry-run=client -o yaml > "$secretFile"
  resources+=(-f "$secretFile")
done

kubectl "${kubectlArgs[@]}" apply --server-side -f "$repoDir/infra/kubernetes/namespace.yaml"
kubectl "${kubectlArgs[@]}" -n domus apply --server-side "${resources[@]}"
