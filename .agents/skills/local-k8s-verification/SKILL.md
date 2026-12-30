---
name: local-k8s-verification
description: >-
  Runbook and verified runtime contracts for deploying and verifying SimpleMatch
  on the local 4-node kind cluster (simplematch-local). Use when bootstrapping
  disposable namespaces via scripts/k8s-dev-up.sh, running BackendAcceptanceKubernetesTest,
  or diagnosing local K8s startup, Kafka KRaft, Debezium CDC, FIX, or gRPC failures.
---

# Local Kubernetes Verification (`simplematch-local`)

## Environment and Namespace Rules

- Always target the authorized local cluster with:
  `KUBECONFIG="$HOME/.kube/simplematch-local"` and `--context kind-simplematch-local`.
- Use a disposable namespace (`simplematch-run-*`, labeled `simplematch.io/lifecycle=disposable`) for L3 verification. Reuse an existing disposable namespace during iteration whenever its state does not interfere with the next run; only recreate a fresh namespace when prior state affects the next test (e.g., `CLOSED` trading day, `QUARANTINED` consumer rows, schema/bootstrap changes, or final fresh-state certification). Delete disposable namespaces once verification is complete.
- Never delete or rebuild the `simplematch-local` cluster without explicit owner approval.

## Native Bootstrap Flow (`scripts/k8s-dev-up.sh`)

Usage: `scripts/k8s-dev-up.sh [namespace] [--skip-load]` (override cluster/day/TLS cache via `SIMPLEMATCH_KIND_CLUSTER`, `SIMPLEMATCH_TRADING_DAY`, `SIMPLEMATCH_TLS_DIR`).

1. **Dynamic KRaft `cluster_id`:** Generate once per namespace using `openssl rand 16` encoded as 22-char Base64URL (without leading `-`) and store in ConfigMap `kafka-cluster-id`. Never hardcode `cluster_id` in Kustomize manifests.
2. **Persistent local mTLS certs (`~/.simplematch/local-tls/`):** Generated once per workstation (365-day CA + server/client certs with `basicConstraints=CA:FALSE` and `serverAuth`/`clientAuth` + PKCS12 stores, never committed to Git) and reused across namespaces. Local-only operator tokens (`trading-query-operator-secret`, `quickfix-gateway-operator-secret`) live in `deploy/k8s/overlays/local/kustomization.yaml` `secretGenerator`; FIX Clients/counterparties and Trading Query principals/credentials are provisioned via service APIs.
3. **Single declarative apply:** Render and apply `deploy/k8s/overlays/local` once (`kubectl kustomize --load-restrictor LoadRestrictionsNone ... | kubectl apply --server-side --force-conflicts -f -`) and wait natively (`job --all`, `deployment --all`, `statefulset`). Zero `kubectl exec` and zero stage-orchestration loops.
4. **In-cluster dependency convergence:** Each initialization Job (`postgres-bootstrap`, `*-flyway`, `postgres-publications`, `postgres-publication-readiness`, `kafka-topics-init`, `debezium-connectors-register`) and `kafka-connect` waits natively via `initContainers` / readiness checks on its prerequisite.
5. **Declarative Debezium connector registration (`Job/debezium-connectors-register`):** Mounts `deploy/k8s/base/cdc/*-outbox-connector.json` via ConfigMap `debezium-connector-configs`, waits for PostgreSQL publications and `kafka-connect:8083`, `POST`s each JSON file directly via `curl`, and verifies both connector and tasks reach `RUNNING` (failing fast on `FAILED`).

## Verified Live Runtime Contracts (Avoid Recurring Pitfalls)

- **In-cluster Kafka Admin:** Local KRaft brokers advertise `kafka-{0,1,2}.kafka-headless:9092`, which does not resolve on the host. Never connect a host-side `KafkaAdminClient` through a single `port-forward`; execute native Kafka CLI commands inside `kafka-0` (`KubernetesScenarioContext#execInPod`).
- **Account provisioning:** Seed account limits and positions through `AccountProvisioningService` gRPC (`account-service:50051`), never Flyway SQL seeds or direct test SQL inserts, so `account_service.outbox` receives `AccountCapacity` events.
- **QuickFIX Gateway operations HTTP (`:8080`):**
  - Header: `X-SimpleMatch-Operator-Token` (not `Authorization: Bearer`).
  - Body for `POST /operations/open` and `POST /operations/close-day`: JSON `{"actor":"...","reason":"..."}` with `Content-Type: application/json`.
  - Readiness/gate field in response JSON is `"gateState":"OPEN"` / `"gateState":"CLOSED"` (parse with Jackson `ObjectMapper` rather than substring matching).
  - Evicting a Matching pod escalates Gateway to fail-closed `MARKET_INTERRUPTED`; call `POST /operations/open` after Matching recovers before submitting post-recovery cancellations.
  - Ensure `SERVER_PORT=8080` on services exposing `/internal/*` or `/operations/*` so `@RestController` routes share port `8080` with Actuator probes.
- **Trading Query Bearer auth (`:8086`):** `QuerySecurityPolicy` enforces canonical 32-byte Base64URL tokens (43 chars: `openssl rand -base64 32 | tr '+/' '-_' | tr -d '=\n'`) verified by lowercase SHA-256.
- **FIX concurrent sessions:** QuickFIX/J admits one live session per `SessionID`; crossing-trade tests require distinct acceptor `[SESSION]` entries (e.g., `T123401` buyer and `T123402` seller).
- **Gateway -> Risk deadline budget:** Keep Gateway's Risk client deadline (`5000ms`) strictly above Risk's downstream Account deadline (`2000ms`) so cold Netty channel setup does not time out.

## Fast Verification Iteration

- Run manifest and static checks before cluster deployment:
  `./gradlew :tests:kubernetes:check :tests:kubernetes:manifestTest`
- When `:local` images are already built and loaded into kind, skip image rebuilds during L3 test iteration:
  `KUBECONFIG="$HOME/.kube/simplematch-local" SIMPLEMATCH_K8S_NAMESPACE=<ns> ./gradlew --no-configuration-cache :tests:kubernetes:kubernetesTest -x buildKubernetesMatchingImage -x bootBuildKubernetesImage`
