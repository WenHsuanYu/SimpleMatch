# SourceIdentity 與 `tools/` 業界慣例、必要性及過度工程審查

日期：2026-12-05（Asia/Taipei）。範圍：LIVE checkout `/simplematch_worktree/SimpleMatch` 的原始碼唯讀審查，基準觀察 HEAD `b35036da`，工作樹含其他工作的未提交變更。本文件是設計與維護成本評估，**不是**程式修正、CI 驗證通過證明或可直接刪除檔案的授權。

## 摘要與判準

**結論：部分工具確實過度客製化，但沒有證據支持整個 `tools/` 都屬過度工程。** 最值得改善的是「共用工作樹造成的來源漂移，透過複雜指紋規則使整合測試失敗」與「Kustomize 已描述的資源集合再由 Java 名稱清單挑選」。另一方面，Kafka 物理 offset、PostgreSQL 最小權限、run-owned 資源、replay / ACK 正確性是領域與安全驗收契約，不能因已有通用工具就移除。

本研究所稱「業界慣例」是對官方工具支援的可重用能力與典型測試責任劃分的**工程判斷**，不是 ISO、Java、Git 或 CNCF 頒布的單一強制標準。缺乏完整運行與替代方案對照測試時，僅標示「高優先簡化候選」，不宣稱已證實能刪除。

評估尺度：

1. **必要性**：有無不可由標準工具提供的業務／安全不變量，例如最高連續完成 watermark、Kafka commit-before-ACK、DB restricted identity、run-owned cleanup。
2. **重複性**：是否自行重造已由 Git、Gradle、JUnit、Kustomize、kubectl、Flyway、clang-tidy 或 Testcontainers 提供的功能。
3. **維護成本**：每次升級依賴、版本、manifest、測試範圍，都需否同步更新手工名單、正規表示式、解析器或報表。
4. **可觀測效益**：額外程式碼有無獨立測試 oracle、實際風險緩解、或清晰的使用者；若只是重複記錄同一事實，優先簡化。
5. **替代等價性**：是否能在不降低 CI、fail-closed、證據、領域驗證及資源 ownership 的前提下替換。

## 官方一次來源與適用範圍

| 目的 | 第一手文件 | 可支持的主張 |
|---|---|---|
| 工作樹隔離 | [Git `git-worktree`](https://git-scm.com/docs/git-worktree) | linked worktree 有獨立的 `HEAD`、index、工作目錄；Git objects/多數 refs 共享。**不同 worktree 的 commit 不會自動移動驗證 worktree 的 HEAD**。 |
| CI revision | [GitHub `GITHUB_SHA`](https://docs.github.com/en/actions/reference/workflows-and-actions/variables)、[Actions concurrency](https://docs.github.com/en/actions/concepts/workflows-and-actions/concurrency) | workflow 有觸發它的 commit SHA；並行控制可按 job/run 設定，但不替代本機 checkout 隔離。 |
| Gradle 輸入 | [Gradle Incremental Build](https://docs.gradle.org/current/userguide/incremental_build.html)、[Build Cache](https://docs.gradle.org/current/userguide/build_cache.html) | 透過 task 宣告 inputs/outputs 追蹤變更、up-to-date 與 cache；**不保證執行中的外部檔案完全不可變**。 |
| Gradle 測試 | [Gradle JVM Testing](https://docs.gradle.org/current/userguide/java_testing.html)、[TestKit](https://docs.gradle.org/current/userguide/test_kit.html) | 既有 Test / TestKit 適合模組與 build-logic 的行為及真正 Gradle build 驗證。 |
| Kubernetes 宣告式設定 | [Kubernetes Kustomize](https://kubernetes.io/docs/tasks/manage-kubernetes-objects/kustomization/) | overlays、namespace、labels、image transforms、patches、resource target selectors。 |
| Kubernetes 狀態檢查 | [`kubectl wait`](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_wait/)、[`kubectl apply`](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_apply/) | 標準資源條件等待、套用、dry-run；不等價於應用層 Kafka/CDC 正確性 oracle。 |
| 測試環境 | [Testcontainers JUnit 5](https://java.testcontainers.org/test_framework_integration/junit_5/)、[Toxiproxy](https://java.testcontainers.org/modules/toxiproxy/) | disposable container 生命週期、可控網路故障；不自動驗證業務正確性。 |
| Migration | [Redgate Flyway migrate](https://documentation.red-gate.com/flyway/reference/commands/migrate)、[validate](https://documentation.red-gate.com/flyway/reference/commands/validate)、[schema history](https://documentation.red-gate.com/flyway/flyway-concepts/migrations/flyway-schema-history-table) | 版本遷移、checksum 與歷史驗證內建；但不提供 SimpleMatch 專用的每個 role / table 最小權限策略。 |
| Manifest schema | [kubeconform 官方 README](https://github.com/yannh/kubeconform) | strict / JSON 報表與 schema 驗證已存在；不需自寫 Kubernetes schema 驗證器。 |
| Native 靜態分析 | [LLVM clang-tidy](https://clang.llvm.org/extra/clang-tidy/)、[LLVM run-clang-tidy](https://clang.llvm.org/extra/doxygen/run-clang-tidy_8py_source.html) | compilation database、`-export-fixes`、多檔執行已有機制；SARIF 輸出視版本支援，不宜直接假定。 |

## 1. SourceIdentity 的必要性與偏離

**現行實作**：`tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcRunEvidence.java:169-180` 由 `git rev-parse HEAD` 取得 revision，並對固定檔案／目錄清單計算 SHA-256，於測試啟動、建立證據及完成時比對（`CdcEnvironment.java:269-274`、`CdcRunEvidence.java:33-45,114-118`）。完整輸入清單與 `Files.walk` / `Files.readAllBytes` 位於 `CdcRunEvidence.java:183-259`；受範圍限制的來源包含 Gradle 配置、不同服務的 `src/main`、Flyway migrations 與 CDC connector JSON。

**證實的設計問題（高優先）**：`revision` 對**整個 repository HEAD** 進行嚴格比較，而 `fingerprint` 卻只關注 CDC 相關路徑。即使其他 agent 僅提交無關 Native 或文件變更，HEAD 仍會改變，導致來源身分驗證失敗。先前兩次本機 `verifyCdc` 的 11/12 失敗，分別在其他 agent 提交 HEAD 之後由 `CdcRunEvidence.java:175-177` 拒絕；不能把它判成 Kafka WAL 內容錯誤，也不應取消 check 來讓測試變綠。

**重複性**：`tools/dependency-tests/build.gradle.kts:54-71` 已將多個 Flyway、connector、schema、class 輸入宣告給 Gradle；`.github/workflows/ci-cdc.yml:46-58` 也透過 checkout 與 `GITHUB_SHA` 先檢查 Hosted CI 的 commit。這些工具能完成建置來源／測試輸入追蹤，而手工 SHA-256 名單要與 Gradle 新增模組同步調整，存在 scope 漂移風險。不過 Gradle 的 task invalidation **不能代替**「長時間測試期間輸入沒有被另一程序修改」的證明；兩者不是完全等價。

**建議目標架構**：驗證使用自己既有或受控的、固定 commit、沒有外部 writer 的獨立 worktree（或 CI checkout），並以 run-owned Docker/Kafka/DB 命名與 lifecycle 隔離外部資源。把 Git SHA 作為測試證據 metadata，而非在共用 mutable worktree 上用「任何 commit 都 fail」當協調機制。如仍要求「測試中任何有效輸入異動都不得通過」，保留**精準的測試輸入**前後比對，但由 Gradle 宣告 inputs 為單一真實來源，或明確文件化超出 Gradle 的 artifact attestation 範圍。不能直接用 `git rev-parse HEAD` 取代 dirty tree 檢查，也不能把跨 worktree 隔離誤當外部 cluster 隔離。

**判定**：需求合理、**目前實作與執行拓撲組合過度工程化**。可減少 HEAD drift 假失敗與重複 input inventory；在未建立隔離驗證流程與等價來源完整性測試之前，不建議立即刪除 fail-closed 驗證。

## 2. `tools/` 規模盤點

方法：以 `git ls-files tools` 為 tracked 範圍，統計副檔名 `.java`、`.kt`、`.kts`、`.py`、`.sh`、`.cpp`、`.hpp` 的行數；包含測試，排除 build artifacts、非程式碼檔案。不代表所有程式碼都在執行、複雜度或缺陷數。

| 路徑 | 程式碼行數 | 初步判斷與候選 |
|---|---:|---|
| `tools/kubernetes-tests` | 24,589（main 5,923；test 18,348） | **高優先盤整**：依 Java 名單重組 Kustomize、input hash、client wrapper、diagnostics、image probes、memory model |
| `tools/dependency-tests` | 7,840（test 7,719） | CDC/PG/Kafka 整合測試屬必要 oracle；SourceIdentity 與手工 fingerprint 高優先簡化 |
| `tools/risk-matching-e2e-verifier` | 7,133（main 4,622；test 2,383） | 領域驗證必要；自製 Kafka observation HTTP sidecar 評估是否可由測試 Pod / Job + `kubectl logs` 取代 |
| `tools/market-reference-builder` | 3,666（main 2,770；test 875） | 交易所官方資料取得、標準化、核准與版本產物屬業務邏輯；**暫無可一對一取代工具** |
| `tools/postgresql-bootstrap` | 3,343（main 1,583；test 1,689） | PG 登入身分、run-owned、publication 與 restricted role 合約；應保留必要權限驗證 |
| `tools/postgresql-migration` | 2,642（main 1,231；test 1,375） | 已以 Flyway 實作遷移，額外 SQL/ACL 契約應按可替代性再審 |
| `tools/recovery-evidence-verifier` | 1,614（main 973；test 619） | Domain oracle 可保留，CLI + 多處輸出是否重複需查實際消費者 |
| `tools/ci` | 359 | Host capacity sampler 為 advisory 診斷；可考慮簡化 |
| `tools/native` | 193 | clang-tidy log-parser 與內建結構化輸出可能重疊，建議 POC |

補充：`tools/query-evidence-verifier` 資料夾在本次 `git ls-files` 查詢中沒有 tracked 檔案，僅檔案系統看到 `build/`、`src/`；沒有證據認定它是當前有效模組，不納入已追蹤程式碼統計，也**不應直接刪除未追蹤資料**。

## 3. 具體過度客製化候選

### A. Kustomize 產物再由 Java 硬編碼挑選：高

- `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesProfile.java:15-35,49-71,126-145`：先執行 `kubectl kustomize deploy/k8s/overlays/local`，再用 `OWNERS`、`EXTRA`、`TRADING_OWNERS`、`TRADING_EXTRA`、resource name 規則挑出不同情境。新增／改名 manifest 時須同步修改 Java 名單，屬**重複的部署 manifest selection source of truth**。
- `KubernetesDocuments.java:14-42`：程式化改 namespace、owner label、RoleBinding subject namespace、image 與 pull policy。這部分多可透過 Kustomize 的 `namespace`、`labels`、`images`、`patches` 完成，但是否覆蓋特殊 RoleBinding 行為須用 render golden + schema +實際 namespace/UID 測試確認。
- **建議**：依情境新增／重整明確的 Kustomize overlays/components，讓測試只讀取指定 overlay、注入 run metadata 與驗證 ownership。不降低原有 owner label、UID、NetworkPolicy、credential、fail-closed 契約。

### B. 重複的來源 hashing／指紋索引：高

- CDC：`CdcRunEvidence.java:183-259` 手工 list、`Files.walk`、SHA-256。
- Kubernetes：`tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesSource.java:17-74` 以 `git ls-files -co --exclude-standard -z` 過濾大量 prefix 再 hashing，並分 runtime/verification scopes；`KubernetesPrerequisites.java:53-65` 使用 fingerprint。
- Native：`tools/native/clang_tidy_ci.py:104-109,159-169` 又建立 C++ 來源指紋。
- **判定**：重複實作值得整併或替代，但三者用途不同（CDC test consistency、K8s image/source identity、Native analyzer report），不可簡單以單一全域 SHA 替代。優先統一 provenance **語意與輸入宣告**；不建議抽出大型通用檔案 hash framework 來解決原先的過度設計。

### C. clang-tidy 輸出解析器：中高

- `tools/native/clang_tidy_ci.py:22-31,65-101` 依 `[i/n][seconds]` 進度行與文字 warning 正規式解析輸出，並要求每個 TU 的索引正確。`clang_tidy_ci.py:128-139` 另以 check 數量（`>=300`）與 family 假設實作 policy guard。
- LLVM 提供 compilation database、`run-clang-tidy.py`、`-export-fixes`；可先做 **POC 對照**：同一組 translation units 的診斷數量、啟用規則、錯誤碼、報表與完整 coverage 等價，才轉到結構化輸出。保留「每個 tracked TU 有被掃描」的實質驗證，避免為了消除正規式而喪失 coverage。
- **判定**：自製 stdout parser 隨工具輸出格式變化易脆弱，優先改用官方結構化輸出；是否全退役需依固定 LLVM 版本實測。

### D. 自製 Kubernetes process、memory 與 schema 週邊：中，分項處理

- `KubernetesClient.java:13-45,116-119` 本來就使用 `kubectl --kubeconfig --context --namespace` 與 `kubectl wait`。這不是重造 Kubernetes API；薄包裝把 run 參數集中是合理設計。
- `BoundedCommand.java:18-174` 自行處理 process streams、timeout、process descendants、輸出限制與錯誤 redaction；對執行 Docker/kubectl 的自動化有防卡死價值，但需要長期維護 process-tree 邊界。若使用外部標準 process runner，必須比較 cancellation、孤兒 process、redaction、bounded output；不能僅改成 `ProcessBuilder.waitFor`。
- `ManifestSchemas.java:22-26,68-93` 已使用既有 **kustomize + kubeconform**，不是自寫 Kubernetes schema checker。`PinnedManifestTools.java:21-53,68-108` 又維護 pin、下載、檔案雜湊與快取；可考慮移到統一 toolchain/CI 供應鏈管理，但 SHA pin 與 strict/no-skips gate 應保留。
- `LocalMemoryPlan.java:9-46` 自製 manifest 資源預估，註明「not an acceptance threshold」；`LocalMemoryLive.java:15-108`、`LocalMemoryEvidence.java:27-75` 實測 node、Pod/cgroup/run-owned 身分。**優先檢討預估模型**是否對 gate 真有必要；實測記憶體、OOM、run-owned 身分屬不同要求，不能等同 `kubectl top` 而盲刪。

### E. 自訂 Kafka observation HTTP server：中，待替代性實驗

`tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaObservationHttpServer.java:15-46,63-120` 在 helper Pod 實作 `/health`、`/matching-events-page`、`/close-barriers` 等 HTTP endpoints，內部以 Kafka observer 維持讀取連線。可比較：測試 Job 中直接跑 verifier、讀取 JSON stdout/exit code，或 `kubectl exec/logs`。但保留同一個 warm session、物理 Kafka offset 與 barrier consistency 可能是原設計必要條件；缺量測前**不可斷言 HTTP adapter 一定多餘**。領域 oracle 不應被 `kubectl logs` 或 `kcat` 簡單取代。

### F. 重複的 CI 診斷採樣：中低

`tools/ci/host_capacity.py:1-25,70-96,98-129,185-211` 取 `/proc`/filesystem/network snapshot 並驗證 CSV 連續性，明示僅 advisory，Kubernetes test 自己決定業務 gate。可用 GitHub runner metrics、container/Pod events、既有 artifact 取代部分摘要；若故障取證依賴精確 host sample 時序則保留最小化版本。無證據認定它目前拖慢 Hosted CI。

## 4. 不宜當作多餘工具的模組

- **PostgreSQL**：`PostgresMigration.java:13-48,118-151` 明確分離 migrator/runtime role；`MigrationExecutor.java:39-67` 已使用 `Flyway.configure().migrate().validate()`。Flyway 提供 migration/version/history/checksum，但不會替 SimpleMatch 制定每表 grants、run-owned PG system identity 或 CDC publications 的授權策略。優先做**冗餘檢查逐條比對**，不可退役 runtime ACL oracle。
- **Market Reference**：`DailyMarketReferenceWorkflow.java:33-103` 實作候選、交易日 Final artifact、人工核准與 SHA 產物；它是 domain data pipeline，非一般建置腳本。現有工具可簡化輸送／排程，但不替代官方來源正規化、核准及產物契約。
- **CDC/recovery**：`MarketDataCdcRecovery.java:490-524` 真實 broker failover、probe partition 的 leader + ISR、ACK 與恢復；`CdcElectedLeaderProbePhase.java:98-130` 分類 Kafka delivery timeout vs Future wait timeout。這是 integration oracle，不能由 SourceIdentity、Gradle 或 JUnit 單獨取代。可減少 harness 內的重複 helper 與自訂報告，但不能降低測試涵蓋範圍。
- **Recovery evidence verifier**：`RecoveryEvidenceVerifierMain.java:15-40` 是小型 CLI adapter；`scripts/lib/local-resilience.sh:20-21` 與 `tools/dependency-tests/build.gradle.kts:115` 已有使用者。需先證實哪些檢查與 JUnit assertion 重複，之後才決定是否退役 CLI。

## 5. 建議遷移次序與驗收標準

| 優先 | 最小可行調整 | 可量測收益 | 不可犧牲的驗收 |
|---|---|---|---|
| 1 | 將長時間 `verifyCdc` 放在固定 revision 的**獨立驗證 checkout/worktree**；確認外部進程不會修改該工作目錄 | 解除無關 commit 導致的 11/12 false failure | 仍核對有效輸入、無 WIP 覆蓋；原 12 CDC cases 不減少 |
| 2 | `SourceIdentity` 改為 provenance metadata + 精準的有效測試輸入 guard；以 Gradle inputs 定義檢查範圍，避免重複手工 list | 降少 scope drift 與無關改版 false failure | dirty-source mutation、檔案新增／刪除、不同版本與結果歸屬仍 fail-closed |
| 3 | Kubernetes 情境 selection 移入 Kustomize overlays/components | 移除 Java name lists 與重複 transformation | render 結果等價、schema、NetworkPolicy、角色、namespace/runId/UID、清理證據全通 |
| 4 | Native `clang-tidy` runner 嘗試官方 structured fixes/SARIF（依工具版本） | 降低 stdout regex 脆弱性 | exact source coverage、check policy、完整診斷及失敗碼不變 |
| 5 | 合併純 advisory 的資源估算／host diagnostics，或保留最小 evidence collector | 減少維護與測試 fixture 成本 | OOM、cgroup、run-owned 所有必要實測證據仍有來源 |
| 6 | 對 Kafka HTTP observer、evidence CLI 做對照實驗 | 只有確認等效才減少自製 IPC 與 wrappers | 同一 Kafka session、物理 offset、barrier、replay、timeout、ACK/commit 依舊可證 |

**驗收方法**：先建立現行 gate、契約、輸入輸出及 negative oracle 對照表；做 RED（能識別必要故障）→ 替代實作 GREEN；確認 Local `verifyAll` 與相應 Hosted CI 完整 scope 未遭修改或 skip；分別進行 Standards/Spec 審查。不得以暫停測試、`continue-on-error`、刪掉斷言、放寬 resource ownership、或改用固定假資料的方式取得表面綠燈。

## 6. 研究限制與仍待驗證

1. 此報告為**原始碼與官方文件靜態審查**；沒有執行完整 CI、Docker/kind、故障注入或替代方案 POC。因此「可以替換」是工程建議，不是已完成驗證。
2. 目前 LIVE checkout 是 dirty 且其他工作可能同時提交，行號與 HEAD 均為觀察時的快照；沒有使用 worker isolated committed-base 覆蓋 LIVE 未提交變更。
3. `git worktree list` 已證實存在多個 linked worktree，但未核對每個 worktree 是否對應正確功能分支／未提交內容。工作樹隔離 Git HEAD 與 working files，**不會**隔離 Docker daemon、網路 port、Kubernetes cluster、Kafka topic、Postgres instance、共用 build cache 或外部 registry。
4. 無可信的跨公司量化基準證明「`tools/` 超過多少行就違反標準」；行數僅是審查投資順序。真正的去留取決於用例、fault coverage、成本及替代等價性。

## 最終判斷

**最有根據的過度工程指標**不是單純 LOC，而是三類「重複 source of truth」：全 repository HEAD 比對阻擋無關 commit、CDC/K8s/Native 多套手工 fingerprint path inventory，以及 Kustomize render 後再次以 Java 名單決定部署內容。這些應優先去重；對 PostgreSQL 最小權限、Kafka replay/ACK、run-owned 自動清理與實測故障 oracle，則應保留嚴格測試、只做薄化與邊界清晰化。
