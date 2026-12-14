# Tools 標準工具優先重構：實作順序與驗收方案

狀態：**PROPOSED / 尚未實作**。日期：2026-12-05。依據：[SourceIdentity 與 tools/ 業界慣例審查](../research/source-identity-tools-industry-audit-20261205.md)。本計畫以 LIVE repository 的已查核程式為基礎，**不**代表所有替代工具已證明等價。本次僅規劃，不修改 CI、產品、測試、工作樹、Docker 或 Kubernetes。

**2026-12-09 現行修訂：** #310 強制記憶體量測與靜態預算退役；
#329 採原生 Kind 生命週期，不保留自製 daemon/cluster/Node/volume
身分清冊。下列歷史方案的對應保留要求被取代，業務斷言與 CI wiring 不變。
實作及證據見 #326。

## 決策與目標

採三個先後主階段：**I. 隔離驗證來源 → II. 移除重複的來源與部署描述 → III. 使用成熟標準工具取代自製觀測／診斷／報表工具**。每階段按下方 ticket 單獨交付；專案原本的 Java 25、Kafka ACK-before-commit、PG commit-before-Kafka ACK、deterministic replay、最高連續完成 watermark、run-owned self-fencing 等契約不因「精簡」而放鬆。

第三階段的新增工具原則：

1. **L0 首選（零自製）**：用既有、官方維護的 CLI、Gradle Test/Exec、JUnit、Testcontainers、Kustomize、kubectl、Flyway、clang-tidy、kubeconform 與現有 `jq` 直接滿足需求。要產生結構化輸出時優先使用上游的 JSON / YAML / JSON Schema、SARIF / export-fixes、JUnit XML 與 CI artifact。
2. **L1 僅允許薄包裝**：如果已有 CLI 只缺少選項、固定輸入、環境隔離或錯誤碼連接，可用短小的 Gradle task 或 CLI invocation 包裝；僅接線、設定 timeout、資源範圍、輸出位置，不加入新解析引擎、domain state machine、長 shell、通用 Java CLI framework 或 regex-based stdout protocol。
3. **L2 必要領域 oracle 例外**：標準工具無法證明的 Kafka 物理 offset 與來源身分、ACK 與 durability、重放、DB privilege / publication、cgroup peak、Pod UID/run ownership 必須保留或最小化現有程式碼。任何例外都需附上「既有 CLI 不能滿足的具體 oracle」、正負測試、維護 owner 與替代 POC 結果；**不允許為達成零自製指標而取消契約**。

定量目標不是武斷的「零行程式碼」，而是：**新增通用工具框架數 = 0；原有領域 oracle 覆蓋不減少；替代區域的自製程式碼淨減少；新增外部依賴逐一證明比現有 CLI 更值得維護**。單純把 Java logic 搬進巨大的 shell、YAML、`jq` expression 或另一套 DSL 不算簡化。

## 共同先決條件與固定門檻

- **S0 基準**：在開始變更前記錄當時的 HEAD、`git status`、工作項 owner、全部現存 WIP、Gradle task graph、GitHub Actions workflow 的 paths/steps、測試案例清單及結果、schema/manifest 結果、可能的 runner 資源限制。現有多個 linked worktrees 由各 agent 擁有，不能直接拿別人的工作樹當作可寫入驗證環境。先選擇**既有、未被占用、內容匹配目標提交**的驗證目錄；若沒有合適者，使用 Hosted CI checkout 或另行取得明確授權，不能擅自建立 worktree/branch。
- **來源與資料**：區分兩種用途：(1) 開發 WIP 的功能回饋，可使用 dirty 工作樹但不得冒充提交版本驗收；(2) 可簽核的固定 revision 驗證，必須有獨立且不受其他 writer 修改的 checkout。即便 Git worktree HEAD 獨立，仍需隔離 Docker daemon 上的容器名稱、Kafka topic、Postgres DB、port、kind namespace 等資源。
- **所有 gate 不得弱化**：不刪改或跳過既有 CI 範圍、tests、staticAnalysis、manifestCheck、`verifyCdc`、`verifyAll`；不得設定 `continue-on-error` 使失敗顯示為通過、縮小 includeTestsMatching 以避開負向測試、用 mock 替代現有實體故障注入。
- **安全**：只用明確 run-owned 的 disposable 環境；不得接觸 canonical `kind-simplematch-live`／`localhost:5001`；不讀寫秘密資料、修改既有 WIP、在未授權下 push/merge。環境尚不足以重現時明列 BLOCKED，不宣稱 PASS。
- **每 ticket**：固定 pre/post contract → 針對回歸失敗的 RED → 最小 GREEN → focused 與交叉 gate → Standards/Spec 兩軸 review → 事後 retro；若要移除舊實作，必須先證明新路徑能拒絕相同負向樣本。

## 排序與依賴 DAG

| Ticket | 項目 | 前置依賴 | 修改方向 | 完成定義 |
|---|---|---|---|---|
| S0 | 契約／測試／來源基線 | 無 | 只讀 baseline、保留既有 WIP | 可列出每個保留 oracle、輸入、輸出、負向測試與對應 gate |
| I1 | 固定版本的隔離驗證流程 | S0 | Git worktree / CI checkout 使用規範；外部 run-owned 資源隔離 | 另一個 worktree 的無關 commit 不改變驗證 checkout HEAD；驗證仍無法對錯誤版本簽核 |
| I2 | `SourceIdentity` 責任縮減 | I1 | 分離 commit metadata 與有效來源輸入檢查；去除不必要整庫 HEAD gate | 無關 commit 不造成 CDC 假失敗；dirty input mutation、missing file、source drift 必須失敗 |
| II1 | Kustomize 情境 manifest 建模 | S0、I1 | 用明確 risk-command / resting-buy overlay 或 components 表達資源選擇 | render 前後資源集合、RBAC、NetworkPolicy、鏡像與 owner fields 等價 |
| II2 | 退役 Java 重新挑選／改寫 manifest | II1 | 縮減 `KubernetesProfile`、`KubernetesDocuments` 中已可由 Kustomize 處理的部分 | 原 schema、namespace/UID、runId、cleanup、負向 policy 測試全部保留 |
| II3 | 原始碼 provenance 的單一責任 | I2、II2 | 檢討 `KubernetesSource`、CDC / Native 重複 file inventory；從 Gradle/tool outputs 取得來源範圍 | 可追溯 runtime 和 verifier 差異；新增／刪除檔案與 WIP 仍可正確辨識 |
| III1 | Native 診斷標準化 | S0、II3 | 官方 `run-clang-tidy` + structured diagnostics，取代手寫 stdout regex | 同版工具同範圍、同 diagnostics、同退出碼；未掃描 TU 不可通過 |
| III2 | Kubernetes / host 診斷標準化 | II2 | `kubectl get/describe/logs/events/wait/rollout`、現有 CI artifact；評估 `kubectl top`／runtime CLI | 不丟失 Pod 重生、OOM、cgroup peak、UID 與 node 壓力所需證據 |
| III3 | Evidence 驗證標準化 | I2、II2 | JUnit XML、JSON Schema、既有 `jq -e`；把深層 domain assertions 留在 JUnit | 缺欄位、數據不連續、跨階段不一致、故障證據缺失仍正確失敗 |
| III4 | Kafka observer transport 取代實驗 | II2、III3 | 先比較 Kafka 原生 CLI 與（需新增時）`kcat -J` + `jq`、Job stdout / `kubectl logs`；可替代才退役 HTTP adapter | 實體 broker failover、read_committed、barrier、持續 warm session、物理 offset/headers 不退化 |
| F1 | 整體品質驗收與退役舊路徑 | I2、II3、III1–III4 | 刪除已等價替代的檔案／dead code，修 README、ADR、CI 文檔 | `verifyAll` Local + Hosted relevant CI、負向契約、Standards/Spec 全部 PASS 才合併 |

可按依賴做小票，但**共享 dirty master 只能序列整合**；若須跨 agent 併行，使用各自已授權的隔離工作環境，禁止同時覆寫同一 LIVE 檔案。若其他 Issue（例如 #285 bootstrap）未完成，F1 的完整 Local business gate 標為 BLOCKED，不可把簡化成功與完整系統 PASS 混為一談。

## 階段 I — SourceIdentity 與 worktree 隔離

**I1：先修環境，不急著移除 guard。** `.github/workflows/ci-cdc.yml:46-58` 已使用 `actions/checkout` 和 `GITHUB_SHA` 進行確認；Local 的 `verifyCdc` 過去因其他 agent 在 master 上 commit 而被 `CdcRunEvidence.java:175-177` 拒絕。優先選定可重複使用、乾淨、單一 writer、commit 固定的驗證 checkout；跨 worktree 的另一個 commit 不應再造成 local HEAD drift。每次執行須綁定具體 SHA 和固定輸出目錄，不共用會互相覆寫的 Gradle build outputs 或 Testcontainers resources。

**I2：再縮減 SourceIdentity。** `CdcRunEvidence.java:169-259` 現在用整庫 HEAD、手工 paths、`Files.walk`、SHA-256；`tools/dependency-tests/build.gradle.kts:54-71` 同時宣告了一部分 Gradle inputs。設計上把 revision 當 provenance、把 effective inputs 的一致性當具體 guard，先對 source 修改、有效檔案新增／刪除、Flyway owner 配置變更、Git HEAD 無關 commit 建立正負回歸案例。禁止把 Gradle up-to-date/cache 當成「測試期間檔案不會變」的證明。若來源指紋的明確用途是比較執行前後的 mutable WIP，保留最小範圍實作，不因「有 worktree」就無條件消除。

官方依據：[Git worktree](https://git-scm.com/docs/git-worktree)、[Gradle incremental build](https://docs.gradle.org/current/userguide/incremental_build.html)、[GitHub Actions variables](https://docs.github.com/en/actions/reference/workflows-and-actions/variables)。

## 階段 II — 單一宣告來源：Kustomize + Gradle

**II1：先確立 render contract。** `KubernetesProfile.java:15-35,49-71,126-145` 已從 `deploy/k8s/overlays/local` render，再由 Java 的 `OWNERS`、`TRADING_OWNERS`、`EXTRA` 等清單挑選。針對 risk-command 與 resting-buy 產生 canonical render 清單與精確的 resource identity / image / policy snapshot，建立 fail-closed 負向用例，再以 Kustomize overlay/components 表達集合。不能只做更大 Java filter，也不能讓兩個情境因改名漏掉 manifest。

**II2：去掉重複 transforms。** `KubernetesDocuments.java:14-42` 的 namespace、labels、image 與 pull policy，優先交給 Kustomize 的 `namespace`、`labels`、`images`、`patches`。對 runId、immutable Secret、動態憑證與 RoleBinding subject namespace 等 Kustomize 不易表達的部分，使用既有 `kubectl` 操作與最小化輸入生成，仍須保有原有的 service-account、RBAC/NetworkPolicy 與 run-owned UID 證據。

**II3：整理 provenance，不造通用 hash 框架。** `KubernetesSource.java:17-74`、`CdcRunEvidence.java:183-259` 和 `tools/native/clang_tidy_ci.py:104-109` 都各有目的，不能僅合併為整庫 SHA。為每個 consumer 清楚指定一個「來源身分」的真實提供者，優先取 Gradle task inputs、Git checkout SHA、build artifacts/compile DB 既有輸出；自製 digest 只限現成工具無法涵蓋的脆弱邊界。

官方依據：[Kubernetes Kustomize](https://kubernetes.io/docs/tasks/manage-kubernetes-objects/kustomization/)、[kubectl wait](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_wait/)、[kubeconform](https://github.com/yannh/kubeconform)。

## 階段 III — 零自製工具優先的退役清單

此階段不啟動大型工具重構框架，只做**替換一條既有工具流程 → 證實等價 → 刪掉舊程式**。工具引入順序以「專案已存在」優於「新加一個工具」。

| 次序 | 現行自製區域 | 首選標準工具 | 目標 | 不可替代時的處理 |
|---|---|---|---|---|
| III1 | `tools/native/clang_tidy_ci.py`，手工 parse 文字 warning、`[i/n]` 進度 | **已有** LLVM `clang-tidy`、`run-clang-tidy`、compile DB、`--export-fixes`；SARIF 僅在 pinned LLVM 版本支援及實測後使用 | 退役 stdout regex parser；產出官方結構化 artifact；以 compile DB + 所有 tracked TU 資料對照保障 coverage | 若 upstream runner 不保證每 TU 完整失敗回傳，保留**單一小型 coverage assertion**，不用重建診斷解析器 |
| III2a | `tools/ci/host_capacity.py` advisory sampler | **已有** GitHub Actions runner summary + artifact、Linux `/proc` CLI、`df`、`docker stats`（純診斷） | 能用現有 log/artifact 表示的資訊不再維護 CSV sampler + parser | 若精確取樣窗屬必要 evidence，縮成薄 CLI invocation，不用擴充 Python framework |
| III2b | `LocalMemoryPlan` / `LocalMemoryLive` / `LocalMemoryEvidence` | **已有** Kubernetes `kubectl get -o json`、`describe`、`logs`、`wait`；可考慮 `kubectl top` 或標準 kubelet/CRI/cgroup 指標 | 退役多餘的靜態估算／重複 Pod parser；保留 Pod UID、OOM/cgroup 與 node ownership 驗證 | `kubectl top` 面向 autoscaling，**不保證 peak/OOM history**；無等價來源時保留最小 kernel-level assertion |
| III3 | `recovery-evidence-verifier` CLI 中純格式與欄位驗證 | **已有** JUnit、`jq -e`；新增成熟 JSON Schema validator（例如 `ajv-cli`）僅當資料格式驗證足夠複雜且確有收益 | 純 schema 驗證移到 schema/官方 CLI；JUnit assertions 提供語義驗證；若 CLI 只有重複消費者才退役 | 跨 offset/phase、source provenance、durability 絕不以單純 JSON Schema 取代 |
| III4 | `KafkaObservationHttpServer`、遠端 HTTP control plane | **已有** Kafka CLI、`kubectl exec/logs/job`；若不夠，再評估受版本 pin 的 **kcat `-J` + 既有 jq** | 消除需要維護的自製 HTTP endpoints、JSON request/response adapter，讓 verification job 的 stdout/exit code 可用 | 如果原介面有 stateful warm session、物理 record identity、barrier 的不可替代語意，僅刪 transport，保留最小 domain verifier；不得用 grep log 宣稱 replay 正確 |
| III5 | `PinnedManifestTools` 手工下載、檔案驗證、快取 | **已有** GitHub Actions pin + SHA、Gradle dependency/toolchain 管理、`kubeconform` 與 `kustomize` | supply-chain 下載／快取統一到既有流程；縮小 Java downloader | 若 local/offline strict pin 不能以現有機制保證，保留必要 pin 校驗與校驗失敗拒絕，不移除 schema check |

**現況確認**：`.github/workflows/ci-native-clang-tidy.yml:69-109` 已下載固定版本 LLVM `run-clang-tidy`；`jq` 已在開發環境與 repo CLI 使用。主機目前**未找到** `kcat` 或 `yq`；因此它們只能是實際 POC 證明成本效益後才引入的新依賴，不列為必裝。原本 `tools/native/clang_tidy_ci.py` 驗證 300+ checks 並 parse stderr/stdout，不應為了符合某個數字門檻持續維護自製解析協定；實際品質門檻應以已核准的 `.clang-tidy` 設定、選定 checker、完整 TU coverage 與現行 CI advisory/blocking 語意決定。

**III4 的特別注意**：`kcat -J` 能提供 record 的 topic / partition / offset / headers 等結構化資訊，但未必完整支援應用特有的 event envelope、topic-instance、連續來源前綴、PG commit-before-ACK 或持續連線語意。先做同 broker／同流量的 shadow observation，在 raw bytes / timestamps / offsets / fencing / isolation level / timeout 等關鍵維度建立逐一等價證據；**任何失配就不退役現有 observer**，且不能設計另一個更大自製 Kafka CLI 作替代。

**第三階段 Done 定義**：各已證實替代的子項有負向測試、出錯時非零退出、保留的 artifacts、明確可刪原始碼與實測差異報告；沒有新增 Java/Python 工具框架。找不到等價標準工具時標示 `RETAIN DOMAIN ORACLE`，不算失敗；無證據的模組不刪。

官方依據：[LLVM clang-tidy](https://clang.llvm.org/extra/clang-tidy/)、[kcat 官方 README](https://github.com/edenhill/kcat)、[jq manual](https://jqlang.org/manual/)、[kubectl logs](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_logs/)、[kubectl top](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_top/)、[ajv-cli](https://github.com/ajv-validator/ajv-cli)、[Testcontainers Toxiproxy](https://java.testcontainers.org/modules/toxiproxy/)。

## 完整驗證、回退與交付次序

**每一票的最低順序**：現有用途／消費者與 negative cases 列表 → 同固定來源版本 baseline → 用成熟工具做取代路徑（並存做 shadow compare）→ 有效與失效樣本均等價 → 刪除舊程式碼／配置／fixture 和死路徑 → focused gate + staticAnalysis + manifestCheck + 交叉 repo gate → 獨立 Standards/Spec review → retro。若等價性 POC 失敗，**回退到原工具而非關閉 gate**；可保留 POC 證據與不採用理由。

**終局驗收 F1**：

1. 同一固定、可歸屬版本下，`verifyCdc` 原有完整 test scope（目前 12 個）及 Risk/Account/Market Data 重要正負向測試未減少；Kafka ACK、replay、故障恢復、checkpoint、Debezium role、publication 仍有 real dependency oracle。
2. `manifestCheck` 對全部應支援 overlay 維持 strict schema/no-skips、原 RBAC/NetworkPolicy/credential、run-owned namespace/UID 與 cleanup 不變，Rendered resources 經獨立比對且無遺漏。
3. Native `clang-tidy` 同 pinned 版本執行完整 TU 範圍、沒有默默跳過的 source 或 diagnostic；CI 的 advisory/blocking 規則不弱化。
4. 所有受影響 Gradle/JUnit tasks、`staticAnalysis`、Local `verifyAll` 與相關 Hosted CI 通過。若其他 OPEN 功能前置（如 #285）仍阻擋，結果只可記 `PARTIAL / BLOCKED`；不能刪除受阻測試換綠。
5. 提交前核對 diff **確實淨減少**工具維護面、未觸碰他人 WIP、無新增分支／推送／合併未經授權；最終兩軸 review、對應 issue 與文件同步。

## 流程選擇（/ask-matt）

本需求屬已完成 survey 且已選定方向的**多階段 codebase health 重構**，不是單一 flaky bug。建議以本文件與既有 research 作為 `/to-spec` 的輸入，再用 `/to-tickets` 將上述 DAG 轉成可追蹤且含 blocking edges 的小票；每票以 `/implement` 的 RED→GREEN 與雙軸 `/code-review` 驗證，完成再 `/retro`。若專案的 Matt Pocock skills tracker 尚未設定，依其官方 skill 先完成 `/setup-matt-pocock-skills`；**不在此規劃步驟擅自建立分支、工作樹或 issue**。其中 III1、III4 仍有需要可執行的等價性問題，適合先做有限的 POC；驗證結果回寫到對應 ticket 才決定是否刪除舊路徑。
