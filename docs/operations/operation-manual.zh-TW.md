# SimpleMatch 繁體中文操作手冊

本手冊提供目前 SimpleMatch repository 的實際開發、建置、本機 Kubernetes lab、映像發布、認證、資源觀測與清理流程。目標是讓操作者可以從「剛 clone repository」一路走到可重現的 local production-like certification，而不需要先理解所有內部架構文件。

本文件描述的是 **repository-owned local environment**。`staging` 與 `production` 仍是 promotion template；本機驗證成功不能宣稱為 production certification，也不能把本機 registry、明文 Kafka、kind 儲存或 local image identity 當成正式環境證據。

---

## 1. 先理解三個操作層級

SimpleMatch 的操作流程分成三個層級，先判斷自己正在做哪一種工作，避免把不同邊界混在一起。

### 1.1 日常開發驗證

適合修改 Java、C++、Protobuf、Flyway 或單一服務時使用。這一層主要執行 Gradle、CMake、靜態分析與 repository contract tests，不需要每次都啟動完整 kind cluster。

### 1.2 Repository-owned local lab

可重用的本機 resilience lab 是 `simplematch-live` kind cluster，加上 repository-owned local OCI registry。cluster 拓撲固定為一個 tainted control-plane 加三個 worker，並由 repository script 驗證 labels、StorageClass、PV node affinity、registry 整合與 kubelet image GC policy。此 cluster 不等於目前完整認證的預設執行環境。

此環境適用於獲授權的 Matching E2E、resilience 與資源生命週期驗證。完整 Local `verifyAll` 現在要求 `kubernetesMode=disposable`，另建具備 run ownership 的 disposable kind cluster；不得以操作本 canonical cluster 代替。

### 1.3 Staging / production promotion template

`deploy/k8s/overlays/staging` 與 `deploy/k8s/overlays/production` 不是本機測試環境。它們要求外部 PostgreSQL、Kafka、Redis、TLS/SASL、Secret、正式 registry digest 與真實 FIX counterparty 等環境條件。不要把 repository 中的 placeholder endpoint、CIDR 或 image name 直接套用到正式環境。

---

## 2. 必要工具與環境

從 repository root 執行本手冊中的命令。

### 2.1 Java / Gradle

Java modules 使用 Gradle Wrapper，repository conventions 目前要求 Java 25 toolchain。一般情況直接使用：

```bash
./gradlew --version
```

若預設 Gradle cache 不可寫，可使用 repository 外的可寫目錄：

```bash
export GRADLE_USER_HOME=/tmp/simplematch-gradle-cache
```

這只改變 Gradle cache 位置，不是 application runtime 設定。

### 2.2 Native toolchain

Native development 需要：

- CMake >= 3.28
- Ninja
- GCC 或 Clang，支援 C++20
- vcpkg
- `VCPKG_ROOT` 指向可寫且可使用的 vcpkg checkout

例如：

```bash
export VCPKG_ROOT="$HOME/vcpkg"
cmake --version
ninja --version
```

不要把唯讀 vcpkg root 當成正常開發配置。CMake configure 會透過 manifest mode 使用 vcpkg，選定的 preset 也會建立自己的 build tree 與 `vcpkg_installed` 狀態。

### 2.3 Local lab 工具

完整 local lab 至少需要：

- Docker Engine / Docker Desktop 可正常存取 daemon
- Docker Compose v2，或相容的 `docker-compose`
- kind
- kubectl
- jq
- `findmnt`
- GNU `timeout`

可先確認：

```bash
docker info
docker compose version
kind version
kubectl version --client
jq --version
findmnt --version
timeout --version
```

### 2.4 Docker 儲存檔案系統

`manage-simplematch-live.sh create` 會檢查 Docker Root Dir 所在的檔案系統。若 Docker data root 位於 `ntfs`、`ntfs3`、`exfat`、`vfat`、`fuseblk`、`cifs` 或 `smb3`，script 會拒絕建立 kind cluster。

原因不是 Docker image 完全不能存在於這些檔案系統，而是 kind node 內的 containerd 需要 Linux filesystem semantics 來建立自己的 overlayfs snapshot。Docker root 應放在 ext4、XFS 或其他適合 Linux container storage 的檔案系統。

檢查目前位置：

```bash
docker info --format '{{.DockerRootDir}}'
findmnt -T "$(docker info --format '{{.DockerRootDir}}')"
```

### 2.5 本機操作身分、contexts 與映像標籤

在本機以一般使用者 `alexyu` 執行 Docker、kind 和 kubectl 指令。不要使用
`sudo docker`、`sudo kind` 或 `sudo kubectl`。Docker daemon 可能仍以 root
執行；這與使用 root 身分呼叫 Docker CLI 不同。清理時按容器、volume、映像與
建置快取的可確認歸屬逐項處理，不能依檔案 owner 判斷建立 CLI 的使用者。

```bash
id -un                         # alexyu
docker context show            # default
kubectl config current-context # kind-simplematch-live
kubectl config view --minify --output 'jsonpath={..namespace}'
```

Docker context `default` 指向 Native Docker Engine。本機 Kubernetes context
是 `kind-simplematch-live`，而非名稱為 `default` 的 context；Kubernetes
namespace 預設為 `default`。需要顯式選取時，使用
`kubectl config use-context kind-simplematch-live`。在 kind cluster 刪除後，
要先由本專案管理入口重建 cluster，才能選取該 context。

`scripts/build-local-images.sh --tag local` 產生供開發者使用的 `:local`
映像。完整本機驗證則使用 `local-<nonce>` 標籤，避免不同 Live run 共用同一個
可變映像名稱。Spring Boot 建置中間映像使用對應的 `-boot` 後綴。驗證必須依
source fingerprint、run identity 和 image digest 確認身分，不能只憑標籤
宣告通過。

---

## 3. Repository 主要操作入口

日常操作應優先使用 repository 已提供的入口，不要直接拼接底層 `docker`, `kind` 或 `kubectl` 指令取代管理腳本。

| 目的 | 主要入口 |
| --- | --- |
| Java build / test / analysis | `./gradlew` |
| Native configure / build / test | CMake presets + `ctest` |
| 建立本機映像 | `scripts/build-local-images.sh` |
| 管理 canonical kind cluster | `scripts/manage-simplematch-live.sh` |
| 管理 local OCI registry | `scripts/manage-local-registry.sh` |
| 準備 Kubernetes images | `scripts/prepare-local-kubernetes-images.sh` |
| 發布 images 並產生 digest lock | `scripts/publish-local-images.sh` |
| Render local Kubernetes manifest | `scripts/render-local-kubernetes-manifest.sh` |
| S5 complete-local 驗收 | `./gradlew verifyAll`（未完成的 requirement 由 `verifyAllScope` 拒絕） |
| Rendered manifest checks | `./gradlew manifestCheck` |
| Runtime recovery diagnostics | 使用第 13 節的 property-specific focused runners |
| 資源報告 | `scripts/local-resource-report.sh` |
| 日常清理 | `scripts/simplematch-clean-local-disk.sh` |
| 專案 hard reset | `scripts/hard-reset-local.sh` |

`scripts/archive/` 保存的是重構期間用來固定 shell 結構或 delegation contract 的歷史 development checks，不是正常 operator entry point。

---

## 4. Java 日常開發

### 4.1 優先執行 focused task

修改單一 service 時，先跑該 module 的 compile/test，再執行較大的 quality gate。例如修改 Risk：

```bash
./gradlew -q :services:risk-service:test
```

修改 Account：

```bash
./gradlew -q :services:account-service:test
```

QuickFIX runtime 有額外 certification tests：

```bash
./gradlew --no-daemon \
  :services:quickfix-gateway:test \
  :services:quickfix-gateway:certificationTest
```

### 4.2 Static analysis

Repository-level Java quality gate：

```bash
./gradlew --no-daemon -q staticAnalysis
```

此 gate 由 repository build logic 統一 Checkstyle、PMD、SpotBugs 與 Error Prone policy。不要因為單一 module 可編譯就跳過 quality gate。

### 4.3 Dependency lock

Gradle dependency locks 是 repository contract。一般開發不應手動修改 lockfile。
針對特定依賴的 lock 問題，依[依賴管理規則](../development/dependencies.md#updating-dependency-locks)
使用 `--update-locks <group:artifact>`，只更新受影響的 dependency 與必要 transitive locks；
只有經核准且刻意對選定專案全面刷新 lock 狀態，才使用 `--write-locks`。
Catalog／BOM 版本修改要另行審查；兩種操作均須逐項檢查 lockfile diff。

---

## 5. Native C++ 日常開發

### 5.1 一般開發 preset

```bash
export VCPKG_ROOT="$HOME/vcpkg"
cmake --preset dev-debug
cmake --build --preset dev-debug --parallel
ctest --preset dev-debug --output-on-failure
```

`dev-debug` 是一般 native development policy。

### 5.2 完整 native capability preset

需要驗證完整 native dependency set 時：

```bash
cmake --preset full-native-dev
cmake --build --preset full-native-dev --parallel
ctest --preset full-native-dev --output-on-failure
```

### 5.3 CI-oriented presets

`ci-fast` 使用較小的 dependency closure；`ci-sanitize` 在同一類 policy 上加入 ASan/UBSan。不要把 CI preset 和本機 `dev-debug` 的 dependency policy 視為完全相同。

---

## 6. Market Reference artifact

Risk 與 Matching 必須使用同一份核准的 Market Reference identity。Local production-like certification 也需要對應 trading day 的 delivery manifest。

Builder entry point：

```bash
./gradlew :tools:market-reference-builder:run --args='...'
```

### 6.1 建立 review-only candidate

使用已捕捉的官方來源：

```bash
./gradlew :tools:market-reference-builder:run \
  --args='candidate \
    --trading-day 2026-08-11 \
    --source-dir /secure/captures/2026-08-11 \
    --output-dir /secure/market-reference-review'
```

Candidate 只供 review，不是可部署 artifact。

### 6.2 建立 final artifact

以下為重建 **2026-08-11 歷史交易日** 的範例，前提是已保存該交易日完整的官方
來源及擷取時間。不能使用 `--fetch-live` 取得今天的資料，卻將
`--trading-day` 指定為歷史日期；FINAL 的 TWSE 擷取日期必須等於目標交易日。
若要取得當日即時官方來源，須改用實際當日交易日與 `--fetch-live`，並完成來源
新鮮度及人工核准檢查。

```bash
./gradlew :tools:market-reference-builder:run \
  --args='final \
    --trading-day 2026-08-11 \
    --source-dir /secure/captures/2026-08-11 \
    --approved-root /secure/market-reference/approved \
    --approved-by trading-operator'
```

有前一個核准 artifact 時，加入：

```text
--previous-artifact /secure/market-reference/approved/YYYY-MM-DD/market_reference.json
```

Final artifact 會產生 canonical JSON、checksum、approval report 與 delivery plan。Builder 不會自行 apply Kubernetes resource，也不會打開交易 session。

### 6.3 Certification 明確指定 trading day

目前 Local `verifyKubernetes` 的 trading day 透過 Gradle property
`-PkubernetesTradingDay=YYYY-MM-DD` 選擇，並須與核准的 FINAL artifact 一致。
以下是**已退役 Shell aggregate 的歷史環境變數範例**，只供追溯，
不是目前 `verifyAll` 的有效輸入，請勿複製為現行 Local 驗證設定：

```bash
export SIMPLEMATCH_CERTIFICATION_TRADING_DAY=2026-08-11
export SIMPLEMATCH_MARKET_REFERENCE_DELIVERY_MANIFEST=\
tools/market-reference-builder/data/2026-08-11/delivery/manifest.yaml
```

現行 Local 使用選定的 approved delivery 與 Gradle `kubernetesTradingDay`，
不應藉修改上述退役變數來切換 artifact。

---

## 7. 建立 canonical local kind cluster

Canonical cluster 名稱是 `simplematch-live`，Kubernetes context 是 `kind-simplematch-live`。

### 7.0 使用指定的 Docker Desktop disk image

**本節 socket、使用者名稱及磁碟路徑只適用原記錄的特定工作站，並非通用 Local 開發前提。**
若該 local lab 必須使用外接 ext4 磁碟上的 Docker Desktop backend，所有 kind、registry
與 cleanup 命令都要明確指向 Desktop socket，不要依賴 Docker CLI 的 current context：

```bash
export DOCKER_HOST=unix:///home/alexyu/.docker/desktop/docker.sock
export KUBECONFIG=/tmp/simplematch-kind-desktop.kubeconfig
export SIMPLEMATCH_LOCAL_REGISTRY_PORT=5002
```

目前 Desktop VM 的 QEMU disk argument 應指向：
`/media/alexyu/250g_ext4/.docker/desktop/vms/0/data/DockerDesktop/Docker.raw`。
`docker info` 顯示的 `/var/lib/docker` 是 VM 內部路徑，不代表另一個 host backend。
建立或清理前可用以下唯讀檢查確認實際 endpoint 與 disk image：

```bash
docker info --format 'Name={{.Name}} Root={{.DockerRootDir}} Driver={{.Driver}}'
ps -eo pid,args | rg 'qemu-system-x86_64.*Docker.raw'
```

同一個 `simplematch-live` 名稱可能同時存在於不同 Docker daemon；因此 reset、create、
verify 與 cleanup 都必須保留上述 `DOCKER_HOST`。若要操作 native `/var/run/docker.sock`，
請另行明確設定該 endpoint 並先完成 inventory，不能用 `env -u DOCKER_HOST` 猜測目標。

### 7.1 首次建立

這會建立共用 canonical kind cluster、連接 registry 並更動本機
Kubernetes context／resource baseline，**不是本輪 Local `verifyAll`
的 disposable 驗證步驟**。執行前先確認 Docker daemon、
同名 cluster／registry inventory 與其他工作負載的權責，
取得工作站擁有者對這次建立的明確授權；不得僅因手冊列出命令就執行。

```bash
bash scripts/manage-simplematch-live.sh create
```

`create` 會：

1. 驗證必要工具與 Docker storage filesystem。
2. 拒絕修改已存在的同名 cluster。
3. 建立或啟動 repository-owned local registry。
4. 建立一個 control-plane、三個 worker 的 kind cluster。
5. 將 registry endpoint 接到每個 kind node 的 containerd registry config。
6. 套用 `simplematch-rwo-pod` StorageClass。
7. 驗證 topology、worker slots 與 kubelet image GC policy。
8. 建立 disposable PVC/Pod probe 驗證 PV node affinity。
9. 等待 probe cleanup 完成。
10. 建立乾淨 resource baseline，預設寫到 `out/local-resource-baseline.json`。

建立後切換 context：

```bash
kubectl config use-context kind-simplematch-live
```

這是 reusable canonical lab 的 context，不是完整 Local `verifyAll`
要求使用的叢集。`verifyAllScope` 強制 `kubernetesMode=disposable`，
由測試擁有者建立具唯一 run identity 的 disposable kind cluster。

### 7.2 驗證既有 cluster

```bash
bash scripts/manage-simplematch-live.sh verify
```

這不是單純 `kubectl get nodes`。它會再次驗證 kind container identity、topology、labels、kubelet image GC、registry、StorageClass 與實際 PV affinity probe。

### 7.3 刪除 cluster

這是破壞性操作。必須先確認 canonical cluster 的實際身分、保留證據與依賴，
並取得工作站擁有者對本次刪除或重建的明確授權，才可執行：

```bash
bash scripts/manage-simplematch-live.sh delete
```

這是 explicit rebuild 操作，不是每次 test 結束都要做。正常 resilience/certification cleanup 應保留 reusable cluster。

`delete` 會保留 local registry cache；下一次 `create` 會建立新的 cluster generation 與新的 resource baseline。

---

## 8. Local OCI registry

Registry 預設：

- logical host: `localhost`
- port: `5001`
- container: `simplematch-local-registry`
- image: `registry:3`
- data volume: `simplematch-local-registry-data`
- Docker network: `kind`

Logical host 故意固定為 `localhost`，避免 local publication workflow 被改成向遠端 registry push。

一般情況不需要手動管理 registry，因為 cluster manager 會處理。
此 registry 是共用 canonical 資源；`create`、`connect` 或其他
state-changing 操作前，必須先核對 Docker daemon、registry 與 kind
cluster 身分、其他使用者的依賴，並取得該資源擁有者對本次操作的明確授權。
故障排查時的可用命令如下，**列出命令不代表授權執行**：

```bash
bash scripts/manage-local-registry.sh create
bash scripts/manage-local-registry.sh connect --cluster simplematch-live
bash scripts/manage-local-registry.sh verify --cluster simplematch-live
```

只驗證 registry 本身：

```bash
bash scripts/manage-local-registry.sh verify --registry-only
```

移除 container 但保留 cache（仍會中斷其他 workload 的 registry
存取）：也須先取得工作站／registry owner 對此次刪除的明確授權，
確認 Docker daemon 與 container identity：

```bash
bash scripts/manage-local-registry.sh delete
```

連 data volume 一起刪除（**不可復原 registry 資料**）：執行前必須先確認
Docker daemon、registry container/volume 的實際身分、其他工作負載依賴，
並取得工作站擁有者對此次資料清除的明確授權。這不是一般 Local
驗證或 cleanup 的步驟；不可對 canonical registry 逕行執行：

```bash
bash scripts/manage-local-registry.sh delete --purge-data
```

---

## 9. 建立 local images

### 9.1 先查看 canonical image inventory

```bash
bash scripts/build-local-images.sh --list
```

Inventory 是 build、publication、rendering 與 legacy kind-load 共用的來源，不應另外手動維護一份 image 清單。

### 9.2 建立完整 image set

```bash
bash scripts/build-local-images.sh --tag local
```

Spring Boot images 使用 `bootBuildImage`；Matching、Flyway runner 與 verifier 等使用 repository Dockerfile。

### 9.3 只建立單一 service

```bash
bash scripts/build-local-images.sh --service matching --tag local
```

`--service` 可重複指定。也可使用 `--skip-spring`、`--skip-native`、`--skip-flyway` 或 `--skip-verifier` 縮小範圍。

先查看會執行什麼：

```bash
bash scripts/build-local-images.sh --dry-run
```

### 9.4 BootBuildImage local run-image 問題

若 Docker data migration 或 multi-platform metadata 導致 Paketo run image 無法正常 export，可顯式指定已驗證的 local run image：

```bash
export SIMPLEMATCH_BOOT_RUN_IMAGE='<local-image-reference>'
export SIMPLEMATCH_BOOT_PULL_POLICY=IF_NOT_PRESENT
```

Script 會在 Spring image build 前驗證 local run image/platform。不要用大範圍 Docker prune 當作第一個修復方式。

---

## 10. Image transport：registry 是 default

目前 Kubernetes image transport contract：

```text
registry   # default
kind-load  # compatibility fallback
```

### 10.1 Registry path

完整準備流程：

```bash
bash scripts/prepare-local-kubernetes-images.sh \
  --transport registry \
  --tag local \
  --cluster simplematch-live \
  --image-lock out/local-images.lock
```

Registry path 會驗證 cluster/registry integration、push canonical images，並產生 immutable digest lock。它 **不會** 執行 `normalize-local-images-for-kind.sh`。

### 10.2 Legacy kind-load fallback

```bash
bash scripts/prepare-local-kubernetes-images.sh \
  --transport kind-load \
  --tag local \
  --cluster simplematch-live
```

完整 kind-load fallback 會在需要時 normalize Spring Boot images，再執行 `kind load docker-image`。這條路徑保留是為了 compatibility，不是 registry path 的一部分。

### 10.3 Matching-only transport

```bash
bash scripts/prepare-local-kubernetes-images.sh \
  --transport registry \
  --matching-only \
  --tag local \
  --cluster simplematch-live \
  --image-lock out/matching-images.lock
```

Matching-only 是 renderer 明確支援的 partial profile。不要假設任意單一 service 的 partial lock 都能拿去 render 完整 local overlay。

---

## 11. Digest lock 與 manifest rendering

### 11.1 手動發布 images

通常由 image preparation 或 certification runner 呼叫；需要獨立 debug 時可執行：

```bash
bash scripts/publish-local-images.sh --tag local --output out/local-images.lock
```

Lock 格式：

```text
service|source-image|registry-tag|registry-digest-reference
```

Runtime identity 使用最後一欄的 immutable digest reference，而不是 mutable `:local` tag。

### 11.2 Render local manifest

```bash
bash scripts/render-local-kubernetes-manifest.sh \
  --transport registry \
  --image-lock out/local-images.lock \
  --namespace simplematch-local \
  --output out/simplematch-local.yaml
```

Registry full render 會拒絕殘留的 mutable `:local` application image。輸出檔案採 atomic replacement，render 失敗不應破壞上一份有效輸出。

Kind-load 模式不需要 digest substitution：

```bash
bash scripts/render-local-kubernetes-manifest.sh \
  --transport kind-load \
  --namespace simplematch-local \
  --output out/simplematch-local-kind-load.yaml
```

---

## 12. S5 complete-local verification

Issue #202 已移除原本獨立的 62-phase Shell certification runner。
目前完整本機驗收的唯一選取入口：

```bash
KAFKA_OPTS="${KAFKA_OPTS:-}"
export KAFKA_OPTS="$KAFKA_OPTS -XX:NativeMemoryTracking=summary"
./gradlew --no-daemon verifyAll
```

依 `AGENTS.md`，任何涉及 Kafka 的專案驗證，都須先在**實際執行
Gradle 的 shell** 保留既有 `KAFKA_OPTS` 並設定 Native Memory Tracking。
Host export **不會傳入 Kubernetes Pods**；現行 Local broker 與 critical
Connect Pod 另由 overlay 的 `kafka-broker-nmt-verification-patch.yaml`、
`kafka-connect-nmt-verification-patch.yaml` 設定。需獨立記錄實際 NMT
可用性、RSS/cgroup/peak/OOM、resource limits；旗標本身不是記憶體驗收證據。

執行前先完成[部署測試預檢](../development/development-workflow.md#deployment-tests)，
並提交所有追蹤來源碼。`verifyAllScope` 會拒絕未追蹤的非私人建置輸入、
未清理 Kubernetes 資源的保留模式，並檢查 `full-native-dev`、
`resting-buy` Kubernetes scenario，以及 S5 Shell 數量門檻。
`verifyAll` 連接 Java、靜態分析、Native、Flyway／依賴、QuickFIX
與 run-owned Kubernetes 驗證；Kubernetes owner 會準備需要的映像與資源。

`./gradlew verifyAll --dry-run` 只列出所選任務，不能證明前置閘門或 runtime 驗收通過。
舊 runner 的 `--skip-*`、`--matching-fleet-only`、`--keep-resources`
及 per-phase PASSED 已退役，沒有一對一的 Gradle 替代。
單獨的 Compose Kafka／CDC、Kafka topic capacity 與本機資源預算報告
也不再構成完整驗收要求。詳見
[退役後的證據界線](../verification/archive/local-certification-phase-dag.md)。
2026-11-06 的 selected Live PASS 不能宣告 P6 `verifyAll` PASS。

### 12.1 已退役 aggregate 的歷史 CDC 診斷

以下為舊版 production-like namespace 使用的歷史命令，**目前不可用於續跑
P5b 前的證據**。P5b 已修改 runtime provenance 的雜湊輸入並移除原本的
62-phase aggregate，因此使用舊來源簽章的 retained run 都會被拒絕。

舊命令 `scripts/run-local-cdc-delivery-focused-diagnostic.sh` 與 Risk CDC observer
已整組退役。舊診斷曾檢查 namespace owner、來源簽章、image lock、Risk CDC
lag／Actuator 與清理。現行程式不能產生與舊診斷相容的 retained run-context。
不可重新執行舊命令，也不可重用 `FOCUSED_DIAGNOSTIC` PASS。
新的 CDC transport 驗證使用 `./gradlew verifyCdc`；它不涵蓋已退役的 Kubernetes
Risk CDC telemetry 場景，也不能單獨完成 P6 驗收。

### 12.2 已退役的獨立 Kubernetes requests 預算工具

原 Ruby 預算工具只計算 manifest requests 與指定的 host-memory 門檻，未觀測實際配置。
S5 已退役該命令及其專屬測試，不再提供獨立的 phase-budget 與 init-container 峰值計算。
執行 `./gradlew manifestCheck` 檢查目前的清單契約；執行選定的 `verifyKubernetes`
情境驗證 runtime。兩者都不等於整機容量驗證或完整 S5 驗收。

---

## 13. Local resilience

<a id="131-static-contract-profile"></a>

### 13.1 Static deployment contract

```bash
./gradlew manifestCheck
```

此命令檢查渲染清單的 schema 與基本 probe policy。S5 已退役獨立的 resilience snapshot validator，不再逐項比對 replica、placement、PDB、toleration 與 probe timing 的固定值。這是刻意移除的靜態驗證責任，不代表已執行 runtime resilience 測試。詳見 [S5 disposition](../plans/archive/shell-test-reduction-s5.md)。

部署前的渲染清單檢查使用 `./gradlew manifestCheck`，CI 使用相同的 Gradle 任務。
S4 已退役原 Phase 1 Shell 回歸集合。部署、故障與業務行為由各自的 runtime 入口驗證。
原 `run-local-resilience.sh --profile contract` 集合入口與其 `run-result.json` 已退役。
以 Gradle 結果與 named test report 判斷渲染清單檢查結果。

### 13.2 Runtime recovery diagnostics

Repository 不再維護 `full-local` 的 workload-by-fault aggregate scenario matrix。Runtime
recovery 應依要驗證的 recovery property 選擇 focused diagnostic，例如 dependency recovery、
Connect task reassignment 或 Java placement/serving。每個 report 只支持它實際觀察的
failure/recovery path，不能升級成完整 resilience、production HA 或其他元件的 recovery
證據。


### 13.3 依賴生命週期 focused diagnostic

依賴恢復報告使用 schema version 2，由 Java 的 `recovery-evidence-verifier` 判定。
runner 會先透過既有 Gradle application task 準備程式，再建立 marker 或注入故障。
因此執行環境需具備本專案的 JDK 與 Gradle 建置條件。
判定器先檢查恢復事實，再依元件與故障種類界定 local scope，不再要求英文宣稱逐字相等。
既有 schema version 1 報告保留為歷史紀錄。
目前判定器只接受新產生的 version 2 報告，不可直接更改舊報告的版本。

必要規則及本輪 E 尚待分開評估的責任，見 [E 重審](../plans/archive/category-e-reassessment.md)。

以下保留 #154/#155 時期的 dependency-recovery focused diagnostic。工具仍支援
`redis`，但現行五 owner Local overlay 已不部署 Redis；不得在目前 Local
環境將 Redis 指令視為有效測試或要求其 PASS。PostgreSQL/Kafka 的 focused
fault 僅能在已授權、隔離並確認所有權的測試環境執行；Redis 項目
另須具備明確部署 Redis 的隔離歷史情境。依實際存在的元件與所需
worker-loss／Pod restart 證據選擇操作，無須先執行已退休的 aggregate runner。
此工具的**預設 `--fault-mode worker-stop` 會停止整個 kind worker
container**，其影響跨越該 node 上的所有 namespaces；
`--namespace-run-id` 只核對目標 namespace ownership，**不能限制 worker-stop 的
blast radius**。worker-stop 必須另取得整個 cluster/worker 的擁有者明確授權，
確認 worker 為隔離且獨佔、上面沒有其他工作負載，並核對 Docker daemon、
kind cluster/context 與 worker identity；只取得 disposable namespace 授權並不足夠。
僅測試目標 Pod 故障時，明確使用 `--fault-mode pod-restart`，但它
**不能充當 worker-loss recovery 的驗收證據**。

以下範例只執行受 namespace-run-id 限定的 **Pod restart diagnostic**；
在已存在且具 `disposable` ownership label 的 namespace 中，必須同時提供
與 label 完全相符的 `--namespace-run-id`。這仍是 state-changing 故障注入，
應先取得該 namespace owner 授權，且不能指向 canonical 環境中的未隔離工作負載：

```bash
bash scripts/run-local-resilience-dependencies.sh \
  --component postgresql --fault-mode pod-restart --namespace <run-namespace> --namespace-run-id <namespace-run-id>
bash scripts/run-local-resilience-dependencies.sh \
  --component redis --fault-mode pod-restart --namespace <run-namespace> --namespace-run-id <namespace-run-id>
bash scripts/run-local-resilience-dependencies.sh \
  --component kafka --fault-mode pod-restart --namespace <run-namespace> --namespace-run-id <namespace-run-id>
```

每次執行只注入一個明確的 fault，使用單一 300 秒 monotonic deadline；所有可能阻塞的
`kubectl`、`docker`、`kind`、Pod exec 與等待命令都套用剩餘 deadline 的 bounded timeout；失敗
清理則另有 30 秒 best-effort 上限，並在
`out/resilience/dependencies-<run-id>/` 保存一份 component report。collector 必須驗證並記錄
原本的 worker slot、Pod、RWO PVC/PV 與 Flyway 管理的 `risk_service.local_resilience_marker` row
在 recovery observation 時存在並被記錄；worker-stop 期間並確認沒有 PostgreSQL replacement Pod
被指派到其他 worker；該 marker
與 observer-owned 的 `risk_service.cdc_delivery_lag` 分離，不可用來偽造
CDC 健康資料。Kafka collector 必須驗證並記錄
三個固定 ordinal 的 cluster/node identity、RF3 marker、兩個存活 broker 與恢復後 ISR3；
Redis worker-stop 報告必須觀察到新的 Ready Pod 已移到另一個 worker。Redis 同時明確容忍
自訂 `simplematch.io/portable-workload` 與 Kubernetes node controller 實際使用的
`node.kubernetes.io/not-ready`/`node.kubernetes.io/unreachable` `NoExecute` taint，三者均為
30 秒；診斷最多等待 150 秒觀察跨 worker 的新 Pod。worker-stop 後 kubelet 可能將被停止的
worker 回報為 `Ready=Unknown`，這與 `Ready=False` 同樣表示該 worker 不可用，只能作為已注入
worker-stop 的故障證據；健康基線與 worker 恢復仍要求唯一且嚴格的 `Ready=True`，缺少、重複或
未知的 Ready condition 一律 fail closed。pod-restart 則要求新的 Pod UID，並明確標示
`emptyDir` state 可遺失。Namespace、
kind cluster、worker container identity 或上述資料契約不一致時會 fail closed；PostgreSQL
durable marker row 與 Kafka marker topic 都只在觀察結果已捕捉、且 PASS 報告發布前清除；cleanup
失敗也會讓診斷 fail closed。

這是針對 #154/#155 的 focused local diagnostic，只支持實際執行的 dependency recovery
property；不宣稱跨節點 PVC takeover、production HA、外部環境認證，也不存在需要由
parent #151 聚合的 fault-family verdict。

### 13.4 Kafka Connect worker-loss focused diagnostic（#156）

**歷史流程（Issue #202 已退役）**：原本專用的 Kubernetes Connect worker-loss runner
與對應 Java verifier、fixtures 已移除，不可再使用該舊命令。現行保留的 CDC 驗證入口是
`./gradlew :tools:dependency-tests:cdcTest`，涵蓋 RF1/RF3 broker outage、connector pause/recovery、
worker crash 與真正事件 redelivery，但**不驗證** Kubernetes Connect Pod 消失後 task 重新指派。
本節其餘敘述與歷史證據只適用於 #156 當時的程式碼及環境。

以下保留 #156 原診斷的驗證條件，僅供追溯既有報告。原流程使用具 `disposable`
ownership label 的 production-like namespace。這些步驟已無可執行的 Shell 入口。
現行 `recovery-evidence-verifier cdc` 的 Java Module 保留 outbox 與 Kafka publication
的驗證能力。舊 `scripts/lib/cdc-verifier.sh` 已無執行呼叫者，因此已移除。

保留規則前先確認它保護的實際風險。已解決問題的 debug 檢查、重複摘要與來源寫法檢查可以刪除。
必要的 ownership、故障後資料正確性與清理結果則必須透過實際介面保留。

原命令的 `--retained-evidence-dir` 必須指向同一個 production-like run；其 `run-context` 的 namespace、
run-id、`cdc_runtime_signature` 與 `cdc_verifier_signature` 都必須存在。舊命令在任何 Pod mutation
前比較 runtime fingerprint；runtime 不一致會 fail-closed。verifier fingerprint 不一致時不會重用舊 diagnostic，而是記錄 drift、先執行
當時的 fixture contract，再用舊版 verifier 產生新的 report。原命令先確認 Kafka topic provisioning、Account 與 Risk 的
Flyway Job、PostgreSQL、兩個無 PVC 的 Connect worker、RF3/minISR2 internal topic、
service-owned connector table 與 task-owning Pod identity。直接刪除 Pod 不測試 PDB eviction，
因此不要求 PDB 或與此操作無關的其他服務 migration。這些應用層 prerequisite 通過後，才用一個 bounded runtime precondition 檢查
Deployment 指向的 Connect image 在 eligible kind worker 上有一致的 node-local identity，且
containerd 能以 `/bin/sh -c true` 啟動；這不重複驗證 Docker/Kubernetes 工具本身。`--deadline-seconds`
只計算真正 Pod deletion 後的 worker-loss/reassignment recovery window（預設 600 秒，上限
900 秒），不會被 setup 或 image preflight 消耗。接著用 JSON-Patch 的 UID test 加上 run-unique marker，只刪除唯一被標記且仍是
原始 UID 的 Account connector task-owning Pod，並確認原始 UID 已消失，要求相同
task id 改由不同 worker 與新 Pod UID 執行；單獨的 `RUNNING` status、Ready replacement Pod 或
REST task listing 不能通過歷史 recovery gate。原 runner 曾捕捉 aggregate
outbox baseline，再定位唯一的 post-transition row 並核對 Kafka exact record。

Connect 報告使用 schema version 3。Java 驗證刪除前 UID、原始 Pod 消失、相同 task 的新 worker
與新 Pod UID，以及 baseline、transition、publication 的事件關係。新 Pod 可以位於原節點。
當時的 Shell adapter 曾負責 Kafka payload、key、timestamp 與完整 headers 的精確比對。
最終報告不再重複驗證整套 prerequisite 或保留環境的前置檢查。

`target-delete-observation.json` 記錄原始 Pod name 與 UID 已不存在。
`account-publication.json` 仍使用共用 CDC schema version 2。命令必須先清除自己的 outbox fixture
並關閉 REST tunnel，才發布 PASSED。任何清理失敗都保留 FAILED。舊版報告保留原日期與來源。

這個報告是 diagnostic-only：其中的 run-owned Account lifecycle row 是 transport-level fixture，
只證明 outbox → Debezium → Kafka 的重指派後傳輸，不宣稱 Account RPC 或完整 business
transaction semantics，也不能直接升級成 #151 的 `full-local` certification PASS。失敗時會保留
原始 task/Pod identity、故障目標與 bounded diagnostics；命令不會套用 manifest，也不會刪除 kind
cluster。

### 13.5 Java placement/serving focused diagnostic（#157）

Issue #202 已將獨立 `run-local-java-placement-serving-check.sh` 與 placement 專用 Java
報表／fixtures 退役。原 #157 的獨立 60 秒 Redis outage 診斷及其 PASS 報表是歷史證據，
不能當成目前版本的部署驗收。

`KubernetesQueryHealth` 是保留在舊 `KubernetesMarketData`／Redis
情境中的 Java helper。它預期兩個 Query Pod 和 Redis outage，**不是**
目前 Local `RestingBuyKubernetesTest` 的 R21 驗證 owner。當前 Local
已改成一個 `Recreate` Query Pod，且不部署 Redis；選定的 Jupiter
情境呼叫 `KubernetesUnifiedMarketData` 與
`KubernetesQueryPolicyReplacement`。不能將舊的兩 Pod Redis
測試或歷史 PASS 當成目前 Local 容錯驗收。

---

## 14. Read-only resource report

不要用「看起來大概幾 GB」決定是否 recycle cluster。Repository 使用 clean baseline + growth classification。

### 14.1 查看目前資源狀態

```bash
bash scripts/local-resource-report.sh
```

若 `out/local-resource-baseline.json` 存在，預設會自動比較。

### 14.2 只輸出 JSON

```bash
bash scripts/local-resource-report.sh --json
```

### 14.3 保存 snapshot

```bash
bash scripts/local-resource-report.sh --output out/local-resource-current.json
```

### 14.4 建立 baseline

一般不需要手動做，因為 `manage-simplematch-live.sh create` 會建立 baseline。需要手動建立時，cluster 必須完全 clean/idle：

```bash
bash scripts/local-resource-report.sh \
  --write-baseline out/local-resource-baseline.json
```

Baseline 綁定 **同一個 kind cluster generation**。node Docker container IDs 會形成 fingerprint；cluster 刪掉重建後，舊 baseline 不能拿來當新 cluster 的正常比較基準。

### 14.5 Growth classification

主要結果：

- `NO_CONTAINERD_GROWTH`：沒有觀察到 containerd growth。
- `ACTIVE_WORKLOAD_GROWTH`：cluster 尚有 active/run-owned workload，不能把 growth 當成 idle residue。
- `IDLE_RESIDUAL_GROWTH`：cluster 已 idle，但 containerd 儲存仍高於 baseline，可視為 recycle candidate。

`IDLE_RESIDUAL_GROWTH` 不是自動 delete 指令，也沒有固定 GB threshold。

---

## 15. Routine cleanup

**此預設清理不是「只清本次 run」的命令。** 腳本依
`SIMPLEMATCH_CERTIFICATION_COMPOSE_PROJECT`（預設
`simplematch-local-production-like`）關閉 Compose project **及其 volumes**，
並刪除目標 kind cluster 上**全部**具有
`simplematch.io/lifecycle=disposable` label 的 namespaces；
它**不**以 `managed-by` 或 `run-id` 限定本次工作。
之後還會對該 cluster **所有 kind worker** 執行 unused CRI image prune。
`--report-details` 不會縮小這些破壞性範圍。

執行前必須先確認 Docker daemon、Compose project、kind cluster/context 的
**實際身分**；列出所有符合該 lifecycle label 的 namespace，逐一核對
`managed-by`、`run-id`、owner、是否已結束及其 PVC/PV／保留證據；
同時審核 Compose volumes、所有 kind workers 的 image/cache 依賴。
只有上述**全部**資源均在本次明確授權的清理範圍內，
且已取得各擁有者允許，才能執行預設清理。可先使用
`--dry-run` 輔助預檢，但其輸出不代替獨立 inventory 或授權。
若發現任何其他進行中、共用或身分不明的資源，**禁止執行此全域預設路徑**；
改採逐一驗證身分的 exact run-owned cleanup。
詳見[清理權責契約](local-registry-resource-lifecycle.md#1-cleanup-ownership-and-ordering)。

完成上述 preflight 且取得授權後，才可執行：

```bash
bash scripts/simplematch-clean-local-disk.sh
```

預設行為：

1. 關閉指定的 local production-like Compose project 並移除其 volumes。
2. 找出有 `simplematch.io/lifecycle=disposable` label 的 namespaces。
3. 同步等待 namespace deletion 完成。
4. 確認 run-owned PV claim references 已消失。
5. 只有上述 lifecycle 完成後，才在 kind nodes 執行 unused CRI image prune。
6. 保留 reusable kind cluster、registry cache、daemon-global caches 與其他 Docker projects。

這個順序是 correctness requirement，不是效能優化。Kubernetes API observation 失敗不能被當成「資源不存在」。

### 15.1 看清理前後資源變化

```bash
bash scripts/simplematch-clean-local-disk.sh --report-details
```

### 15.2 同時刪除 canonical cluster

需先取得工作站擁有者對本次 canonical cluster 刪除的明確授權；例行清理不得附加此選項。

```bash
bash scripts/simplematch-clean-local-disk.sh --delete-cluster
```

這會透過 `manage-simplematch-live.sh delete` 執行 cluster deletion，而不是自行繞過 manager。

### 15.3 清掉 registry data

這會清除整個 local registry 的持久資料，不是淘汰單一舊 Image 的方式。必須先審核
仍在使用的 digests、回滾版本及驗證證據，並取得工作站擁有者的明確授權。

```bash
bash scripts/simplematch-clean-local-disk.sh --purge-registry
```

### 15.4 Aggressive cleanup

```bash
bash scripts/simplematch-clean-local-disk.sh --aggressive
```

這會碰到 **全 Docker daemon** 的 unused images、volumes 與 builder/buildx caches，可能影響其他專案。日常情況不要開啟。

先預覽：

```bash
bash scripts/simplematch-clean-local-disk.sh --dry-run
```

---

## 16. Hard reset

當 local environment 已嚴重漂移、需要從 repository-owned runtime state 重新開始時才使用。
**本工具預設會刪除 canonical kind cluster 並清除 registry data。任何 hard reset
（包括 `--yes`）均須先由工作站擁有者明確批准本次破壞性範圍，
逐項核對 Docker daemon、canonical cluster/context、registry volume、
其他 projects 與應保留的 evidence；本節列出高風險維護操作，不能視為操作授權。**
目前文件審查不執行下列任何命令：

```bash
bash scripts/hard-reset-local.sh
```

預設 hard reset 會移除：

- canonical `simplematch-live` kind cluster
- canonical local-certification Compose project
- 明確選定的額外 SimpleMatch clusters/projects
- local registry container 與 registry data
- 未被 container 使用的 SimpleMatch-tagged host images
- repository-generated build/evidence state

它 **不會** 預設執行 daemon-global prune，也不會直接刪 containerd snapshot metadata。

### 16.1 一律先 dry-run

```bash
bash scripts/hard-reset-local.sh --dry-run
```

### 16.2 執行時的確認

未指定 `--yes` 時，script 要求輸入：

```text
HARD-RESET-SIMPLEMATCH
```

僅已取得相同明確授權、完成獨立 target identity/preflight 檢查的自動化環境才考慮
`--yes`；它**跳過互動確認，不會提供額外安全授權**：

```bash
bash scripts/hard-reset-local.sh --yes
```

### 16.3 保留 registry cache

```bash
bash scripts/hard-reset-local.sh --keep-registry-cache
```

### 16.4 保留 build/evidence state

```bash
bash scripts/hard-reset-local.sh --keep-project-build-state
```

### 16.5 Daemon-global aggressive mode

```bash
bash scripts/hard-reset-local.sh --aggressive-unused-docker
```

這會清除 Docker daemon 上所有 globally unused containers、images、volumes、networks、builder 與 buildx caches，可能破壞其他專案的開發快取。除非你確定 daemon 是專用的，否則不要使用。

### 16.6 Scope ambiguity 會 fail closed

若 Docker daemon 上還存在沒有列入本次 reset scope 的 `simplematch*` kind cluster 或 Compose project，hard reset 會拒絕開始。這是刻意的安全邊界，避免共用 registry/build state 被某一個 runtime 單方面清除。

---

## 17. 建議工作流程

### 17.1 第一次執行完整 Local 驗證

```bash
# 1. 檢查 toolchain
./gradlew --version
export VCPKG_ROOT="$HOME/vcpkg"
cmake --version
docker info
kind version
kubectl version --client

# 2. 確認此 Local 5/400 profile 實際選取的已核准 2026-08-17 delivery
test -f config/market-reference/approved/local/2026-08-17/delivery/manifest.yaml

# 3. 在執行 Kafka 驗證的同一個 shell 啟用 NMT（保留既有 JVM options）
KAFKA_OPTS="${KAFKA_OPTS:-}"
export KAFKA_OPTS="$KAFKA_OPTS -XX:NativeMemoryTracking=summary"

# 4. 執行 S5 完整本機驗證（須先滿足 verifyAllScope 和工具前提）
./gradlew --no-daemon verifyAll -PnativePreset=full-native-dev \
  -PkubernetesScenario=resting-buy -PkubernetesRetain=false \
  -PkubernetesDockerContext=default -PkubernetesMode=disposable \
  -PkubernetesTradingDay=2026-08-17

# 5. 核對由本次驗證產生的 cleanup receipt、來源與映像身分、NMT/RSS/cgroup/OOM 證據
```

`-PkubernetesDockerContext=default` 明確覆蓋使用者層級 Gradle properties 可能留存的
`desktop-linux` 設定。`verifyAllScope` 會在開始部署前拒絕非 `default` 的 Docker context。
`verifyAll` 不需要先建立或選取 canonical `simplematch-live` cluster。
上述 Local delivery 路徑對應 `KubernetesSettings.approvedDelivery(LOCAL_5_400)`；
`tools/market-reference-builder/config/market-reference/approved/2026-08-17/`
是保留的 Standard profile 來源，不能代替五分區 Local 交付驗證。
測試會自行建立及清理 disposable run-owned cluster。先確認 Java 25、
`kind`、bootstrapped `VCPKG_ROOT`、乾淨已提交的建置來源及其它 scope
前提。Kubernetes owner 會準備所需測試映像。若只診斷單一 service 的
image build，使用第 9 節的 focused image commands。

### 17.2 日常修改單一 Java service

```bash
./gradlew -q :services:risk-service:test
./gradlew --no-daemon -q staticAnalysis
bash scripts/build-local-images.sh --service risk-service --tag local
```

若要做完整 Kubernetes deploy/certification，仍應讓 image publication 產生完整受支援的 lock profile，不要把任意單 service partial lock 當成 full overlay lock。

### 17.3 日常修改 Matching

```bash
cmake --preset dev-debug
cmake --build --preset dev-debug --parallel
ctest --preset dev-debug --output-on-failure
bash scripts/build-local-images.sh --service matching --tag local
```

需要只驗證 Matching transport/fleet 時，可使用 Matching-only image preparation 與 certification profile；其 evidence boundary 必須維持 PARTIAL。

### 17.4 一般測試結束後

一般測試結束後**不要直接執行全域預設清理**。
`--report-details` 仍會關閉 Compose project、刪除所有
lifecycle-labelled disposable namespaces 並 prune 整個 kind cluster 的
unused CRI images。必須先完成[§15 清理範圍盤點與逐一授權](#15-routine-cleanup)；
否則只清理該測試確切擁有的 resources。以下僅是已完成 preflight
並獲得完整 scope 授權時的選用命令：

```bash
bash scripts/simplematch-clean-local-disk.sh --report-details
```

不要每次都 hard reset，也不要每次都 delete canonical cluster。Reusable cluster 的目的就是保留穩定 lab，並用 lifecycle cleanup + baseline growth 觀察殘留狀態。

---

## 18. 常見故障排查

### 18.1 `create` 說 cluster 已存在

`manage-simplematch-live.sh create` 不會修改既有 cluster。先：

```bash
bash scripts/manage-simplematch-live.sh verify
```

若 verify 通過就繼續使用。若確認需要 rebuild，先保留診斷證據，
取得工作站擁有者對 canonical cluster 刪除與重建的明確授權，再執行：

```bash
bash scripts/manage-simplematch-live.sh delete
bash scripts/manage-simplematch-live.sh create
```

### 18.2 Docker root 使用 NTFS / ntfs3

不要嘗試繞過 filesystem guard。將 Docker data root 移到 Linux-backed filesystem。
若仍需重建 canonical kind cluster，須先保留資料與診斷證據，取得工作站擁有者明確授權。

### 18.3 Certification 說 current context 不正確

```bash
kubectl config current-context
```

先區分用途。Canonical `simplematch-live` lab 的手動操作才選擇
`kind-simplematch-live`。完整 `verifyAll` 要求 disposable mode，
不能藉切換 canonical context 來修復前置條件。使用本次 run receipt
中的 Kubernetes context／Docker identity，並由測試 owner 管理資源。

### 18.4 Registry verify 失敗

依序檢查：

```bash
bash scripts/manage-local-registry.sh verify --registry-only
bash scripts/manage-local-registry.sh connect --cluster simplematch-live
bash scripts/manage-local-registry.sh verify --cluster simplematch-live
```

不要把 logical registry host 改成 remote hostname；local workflow 只允許 `localhost:<port>`。

### 18.5 Publisher 說 local image 不存在

先查看 inventory：

```bash
bash scripts/build-local-images.sh --list
```

再建立缺少的 image：

```bash
bash scripts/build-local-images.sh --service <service> --tag local
```

### 18.6 Registry render 拒絕 partial lock

這通常不是 renderer bug。Full local overlay 要求完整 lock；目前另外明確支援 Matching-only profile。任意 service subset 不應被默認成有效 runtime identity。

### 18.7 Resource baseline 無法比較

如果 cluster 被刪除重建，generation fingerprint 會改變。建立新 cluster 時讓 manager 重建 baseline，不要強迫舊 baseline 與新 nodes 比較。

### 18.8 Routine cleanup 沒刪掉舊 namespace

Routine cleanup **只**相信 `simplematch.io/lifecycle=disposable` label，不再用 namespace prefix 推測 ownership。歷史 unlabeled namespace 必須先人工確認後標記，或透過明確 cluster rebuild 處理。

### 18.9 Gradle cache 唯讀

```bash
export GRADLE_USER_HOME=/tmp/simplematch-gradle-cache
```

不要把 cache permission 問題誤判成 dependency 或 application 設定問題。

### 18.10 vcpkg root 唯讀

確認：

```bash
printf '%s\n' "$VCPKG_ROOT"
test -w "$VCPKG_ROOT" && echo writable || echo read-only
```

若 root 不可寫，換成使用者擁有的 vcpkg checkout。不要修改 repository 的 CMake policy 來掩蓋 host toolchain 權限問題。

### 18.11 舊的 resume 命令被拒絕

`--resume` 已於 2026-10-28 退役。請選擇新的證據目錄並重新執行。
既有的 schema version 1 報告保留原日期與來源，不可修改成新的認證結果。

---

## 19. 操作安全規則

1. **Namespace ownership 看 label，不看 prefix。** `simplematch.io/lifecycle=disposable` 是 routine deletion authority。
2. **先等 namespace/PV lifecycle 完成，再 prune node image cache。** 不要平行化這兩個步驟。
3. **Registry runtime identity 使用 digest，不使用 mutable `:local`。** `:local` 只是 source/build identity。
4. **`kind-load` 是 compatibility fallback。** Registry path 不應執行 legacy normalizer。
5. **每次認證使用新證據目錄。** 選定階段在本次執行，建置工具繼續使用自己的快取。
6. **明確省略階段會得到 `PARTIAL`。** 舊的 PASS 不會補足本次省略的驗證。
7. **不要直接刪 containerd snapshot files。** 讓 Kubernetes、kubelet 與 containerd 管理 runtime lifecycle。
8. **Routine cleanup 與 hard reset 是不同工具。** 前者維持 reusable lab；後者是重建手段。
9. **Daemon-global prune 必須是明確 aggressive opt-in。** 不能因為資源目前 unused 就假設屬於 SimpleMatch。
10. **Local pass 不等於 production certification。** Local kind、local registry、local storage 與 bounded workload 只能證明 repository-owned local contract。

---

## 20. 延伸文件

需要理解操作背後的設計與 claim boundary 時，再閱讀以下文件：

- `README.md`：系統目標與 service landscape。
- `docs/development/dependencies.md`：Java/Gradle、CMake、vcpkg 與 dependency policy。
- `deploy/k8s/README.md`：local/staging/production overlays、Secrets、Matching fleet 與 local cluster contract。
- `docs/verification/archive/local-certification-phase-dag.md`：已退役的 Shell phase DAG 與舊版證據界線，不是目前認證的執行順序。
- `docs/verification/archive/local-certification-phase-dag-implementation.md`：已退役模組的歷史入口。
- `docs/verification/archive/local-certification-reuse-measurement.md`：自製重用量測的退役說明。
- `docs/operations/local-registry-resource-lifecycle.md`：local registry、digest transport、baseline 與 cleanup 設計。
- `docs/verification/local-production-like-certification.md`：local gate 與 staging/production certification boundary。
- `config/market-reference/README.md`：Market Reference builder。
- `docs/verification/risk-matching-command-e2e.md`：Risk-to-Matching accepted-command E2E。
- `docs/plans/archive/shell-test-reduction-s5.md`：舊 Risk／Kafka Connect restart / equivalent replay operator 的退役決策、仍由哪些驗證負責，以及未保留的聯合證明。
- `docs/verification/cdc-publication-verification.md`：transactional outbox 與 CDC publication verification。

Query 驗證入口：[query-service certification](../verification/archive/query-service-certification.md)。
其中的 Redis fallback、兩個 Query Pod 與十五分區 replay 為原 S5 歷史驗收邊界；
現行 Local Query 使用單副本 `Recreate`、五個 Matching 分區並停用 Redis。
現行選定的 Jupiter 情境驗證 Query read/replay、policy replacement，以及 Query
不可用期間的一筆公開 FIX IOC active-processing；新的 `PASS` 須以相符來源、
環境及完成清理的結構化證據為準，不可沿用舊 Redis PASS。

延伸文件也包含 query-service certification runbook，供操作員依 retained evidence 入口執行。

本手冊應保持「操作入口與安全邊界」導向；若 script interface 或 lifecycle ownership 改變，應同步更新本文件，而不是保留已失效的命令範例。
