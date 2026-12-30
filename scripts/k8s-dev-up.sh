#!/usr/bin/env bash
set -euo pipefail

# Bootstraps the local kind cluster and deploys deploy/k8s/overlays/local.
# Usage: scripts/k8s-dev-up.sh [namespace] [--skip-load]
# Optional environment variables:
#   SIMPLEMATCH_KIND_CLUSTER   (default: simplematch-local)
#   SIMPLEMATCH_K8S_NAMESPACE  (default: simplematch-local)
#   SIMPLEMATCH_TRADING_DAY    (default: 2026-08-17)
#   SIMPLEMATCH_TLS_DIR        (default: ~/.simplematch/local-tls)
#   SKIP_LOAD                  (default: false)

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cluster="${SIMPLEMATCH_KIND_CLUSTER:-simplematch-local}"
ns="${SIMPLEMATCH_K8S_NAMESPACE:-simplematch-local}"
trading_day="${SIMPLEMATCH_TRADING_DAY:-2026-08-17}"
tls_dir="${SIMPLEMATCH_TLS_DIR:-${HOME}/.simplematch/local-tls}"
skip_load="${SKIP_LOAD:-false}"

for arg in "$@"; do
  case "${arg}" in
    --skip-load) skip_load=true ;;
    -h|--help) echo "Usage: $0 [namespace] [--skip-load]"; exit 0 ;;
    -*) echo "Unknown option: ${arg}" >&2; exit 2 ;;
    *) ns="${arg}" ;;
  esac
done

for cmd in kind kubectl docker openssl jq; do
  command -v "${cmd}" >/dev/null || { echo "Missing required tool: ${cmd}" >&2; exit 1; }
done
docker info >/dev/null

[[ "${KUBECONFIG:-}" == *:* ]] && { echo "KUBECONFIG must be a single file path" >&2; exit 2; }
export KUBECONFIG="${KUBECONFIG:-${HOME}/.kube/${cluster}}"
ctx="kind-${cluster}"

artifact="${ROOT}/config/market-reference/approved/local/${trading_day}/market_reference.json"
[[ -f "${artifact}" ]] || { echo "Missing market reference artifact: ${artifact}" >&2; exit 1; }
algo_ver="$(jq -er .routingPolicy.algorithmVersion "${artifact}")"

# 1. Kind cluster, StorageClass, local images, and disposable namespace.
if ! kind get clusters | grep -Fxq "${cluster}"; then
  kind create cluster --name "${cluster}" \
    --config "${ROOT}/deploy/kind/local-four-node.yaml" \
    --kubeconfig "${KUBECONFIG}"
fi

kubectl --context "${ctx}" apply -f "${ROOT}/deploy/kind/local-storageclass.yaml"

rendered="$(mktemp)"
trap 'rm -f "${rendered}"' EXIT
kubectl kustomize --load-restrictor LoadRestrictionsNone "${ROOT}/deploy/k8s/overlays/local" > "${rendered}"

if [[ "${skip_load}" != true ]]; then
  mapfile -t images < <(awk '/image:.*:local$/{print $2}' "${rendered}" | sort -u)
  kind load docker-image --name "${cluster}" "${images[@]}"
fi

kubectl --context "${ctx}" create namespace "${ns}" --dry-run=client -o yaml \
  | kubectl --context "${ctx}" label --local -f - simplematch.io/lifecycle=disposable -o yaml \
  | kubectl --context "${ctx}" apply --server-side --force-conflicts -f -

# 2. Persistent local mTLS certs (generated once per machine, never committed to Git).
if [[ ! -f "${tls_dir}/truststore.p12" ]]; then
  command -v keytool >/dev/null || { echo "Missing required tool: keytool" >&2; exit 1; }
  tmp_tls="$(mktemp -d)"
  store_pass="$(openssl rand -hex 12)"
  printf '%s\n' "${store_pass}" > "${tmp_tls}/store.pass"

  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=simplematch-local-ca" \
    -keyout "${tmp_tls}/ca.key" -out "${tmp_tls}/ca.crt"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=simplematch-local" \
    -keyout "${tmp_tls}/srv.key" -out "${tmp_tls}/srv.csr"
  openssl x509 -req -in "${tmp_tls}/srv.csr" -CA "${tmp_tls}/ca.crt" -CAkey "${tmp_tls}/ca.key" \
    -CAcreateserial -days 365 -out "${tmp_tls}/srv.crt" \
    -extfile <(printf 'basicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:market-data-service,DNS:quickfix-gateway,DNS:quickfix-gateway-0,DNS:localhost,IP:127.0.0.1\n')
  openssl req -newkey rsa:2048 -nodes -subj "/CN=simplematch-client" \
    -keyout "${tmp_tls}/cli.key" -out "${tmp_tls}/cli.csr"
  openssl x509 -req -in "${tmp_tls}/cli.csr" -CA "${tmp_tls}/ca.crt" -CAkey "${tmp_tls}/ca.key" \
    -CAcreateserial -days 365 -out "${tmp_tls}/cli.crt" \
    -extfile <(printf 'basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\nsubjectAltName=DNS:localhost\n')

  openssl pkcs12 -export -in "${tmp_tls}/srv.crt" -inkey "${tmp_tls}/srv.key" -certfile "${tmp_tls}/ca.crt" \
    -out "${tmp_tls}/server.p12" -passout "pass:${store_pass}"
  openssl pkcs12 -export -in "${tmp_tls}/cli.crt" -inkey "${tmp_tls}/cli.key" -certfile "${tmp_tls}/ca.crt" \
    -out "${tmp_tls}/client.p12" -passout "pass:${store_pass}"
  keytool -importcert -noprompt -alias ca -file "${tmp_tls}/ca.crt" \
    -keystore "${tmp_tls}/truststore.p12" -storetype PKCS12 -storepass "${store_pass}"

  mkdir -p "$(dirname "${tls_dir}")"
  rm -rf "${tls_dir}"
  chmod 700 "${tmp_tls}"
  mv "${tmp_tls}" "${tls_dir}"
fi
store_pass="$(cat "${tls_dir}/store.pass")"

kubectl --context "${ctx}" -n "${ns}" create secret generic market-data-service-grpc-tls \
  --from-file=ca.crt="${tls_dir}/ca.crt" \
  --from-file=tls.crt="${tls_dir}/srv.crt" \
  --from-file=tls.key="${tls_dir}/srv.key" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

kubectl --context "${ctx}" -n "${ns}" create secret generic market-data-service-grpc-client \
  --from-file=ca.crt="${tls_dir}/ca.crt" \
  --from-file=tls.crt="${tls_dir}/cli.crt" \
  --from-file=tls.key="${tls_dir}/cli.key" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

kubectl --context "${ctx}" -n "${ns}" create secret generic quickfix-gateway-fix-tls \
  --from-file=server.p12="${tls_dir}/server.p12" \
  --from-file=clients.p12="${tls_dir}/truststore.p12" \
  --from-literal=key_store_password="${store_pass}" \
  --from-literal=trust_store_password="${store_pass}" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

kubectl --context "${ctx}" -n "${ns}" create secret generic quickfix-gateway-fix-client-tls \
  --from-file=client.p12="${tls_dir}/client.p12" \
  --from-file=truststore.p12="${tls_dir}/truststore.p12" \
  --from-literal=key_store_password="${store_pass}" \
  --from-literal=trust_store_password="${store_pass}" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

# 3. Runtime ConfigMaps (KRaft cluster ID, daily market reference, session metadata).
if ! kubectl --context "${ctx}" -n "${ns}" get configmap kafka-cluster-id >/dev/null 2>&1; then
  cid="$(openssl rand 16 | base64 | tr '+/' '-_' | tr -d '=\n')"
  while [[ "${cid}" == -* ]]; do
    cid="$(openssl rand 16 | base64 | tr '+/' '-_' | tr -d '=\n')"
  done
  kubectl --context "${ctx}" -n "${ns}" create configmap kafka-cluster-id \
    --from-literal=cluster_id="${cid}"
fi

gen_id="$(kubectl --context "${ctx}" -n "${ns}" get configmap market-data-service-source-config \
  -o jsonpath='{.data.generation_id}' 2>/dev/null || cat /proc/sys/kernel/random/uuid)"

kubectl --context "${ctx}" -n "${ns}" create configmap matching-daily-artifact \
  --from-file=market_reference.json="${artifact}" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

kubectl --context "${ctx}" -n "${ns}" create configmap matching-session-config \
  --from-literal=trading_day="${trading_day}" \
  --from-literal=trading_session_id="${trading_day}-regular" \
  --from-literal=matching_image_digest="$(docker image inspect simplematch-matching:local --format '{{.Id}}')" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

kubectl --context "${ctx}" -n "${ns}" create configmap market-data-service-source-config \
  --from-literal=generation_id="${gen_id}" \
  --from-literal=market_reference_sha256="$(sha256sum "${artifact}" | cut -d' ' -f1)" \
  --from-literal=routing_algorithm_version="${algo_ver}" \
  --dry-run=client -o yaml \
  | kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f -

# 4. Single declarative apply and native readiness waits.
kubectl --context "${ctx}" -n "${ns}" apply --server-side --force-conflicts -f "${rendered}"
kubectl --context "${ctx}" -n "${ns}" wait --for=condition=complete job --all --timeout=360s
kubectl --context "${ctx}" -n "${ns}" wait --for=condition=available deployment --all --timeout=360s
kubectl --context "${ctx}" -n "${ns}" wait --for=jsonpath='{.status.readyReplicas}'=3 statefulset/kafka --timeout=360s
kubectl --context "${ctx}" -n "${ns}" rollout status statefulset/postgres --timeout=360s
kubectl --context "${ctx}" -n "${ns}" rollout status statefulset/matching --timeout=360s
kubectl --context "${ctx}" -n "${ns}" rollout status statefulset/quickfix-gateway --timeout=360s
