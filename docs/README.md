# SimpleMatch 文件導覽

這裡是開發者與 AI 協作者的文件入口。**現況契約優先查看[每服務單一維護入口](../services/docs/README.md)**；根目錄 [CONTEXT.md](../CONTEXT.md)、[GLOSSARY.md](../GLOSSARY.md) 定義跨服務語言與邊界。實作狀態以現行 source、有效設定、測試與 owning GitHub Issues 為準，不可把計畫、已接受的 ADR 或歷史 PASS 直接當成 runtime PASS。[Phase 1 能力清單](status/archive/phase-1-capability-inventory.md) 保留原始驗收基線，不代表後續 ADR-0018／0019 的實作已完成。

## 新加入成員的閱讀順序

1. [系統與文件上手](onboarding/README.md)：看懂主要訂單路徑、各服務的責任，以及目標設計與實作現況的查閱方式。
2. [本機開發](onboarding/local-development.md)：依 Java 或 native 工作範圍準備工具，完成最小建置與測試。
3. [第一次修改](onboarding/first-change.md)：從 Issue 與驗收條件找到 owning module、規格和測試，完成範圍明確的修改與驗證。

## 先判斷需要哪一種依據

| 要回答的問題 | 權威入口與閱讀方式 |
| --- | --- |
| 業務名詞是什麼、誰擁有哪項責任？ | 根目錄 [CONTEXT.md](../CONTEXT.md) 集中描述多個 bounded contexts 的領域語言、ownership 與不變條件。 |
| 系統應如何設計、跨服務契約是什麼？ | [目標規格入口](../services/docs/README.md) 串起跨服務架構、平台規格和各服務擁有的契約；[ADR](#架構決策研究與歷史) 說明決策理由與取代關係。 |
| 目前實作了什麼、還欠哪種證據？ | [Phase 1 能力清單](status/archive/phase-1-capability-inventory.md) 保留歷史 release scope；後續狀態以 owning Issues、目前 source、設定及 source-aligned 測試證據共同核對。 |
| 工作現在是 open、blocked、assigned 還是 completed？ | [GitHub Issues](https://github.com/WenHsuanYu/SimpleMatch/issues) 擁有可執行的工作狀態；[Issue tracker 規則](agents/issue-tracker.md) 定義與能力清單的分工。`tasks.md` 僅供歷史導航。 |
| 修改時應遵守哪些流程與規則？ | [AGENTS.md](../AGENTS.md)、[開發流程](development/development-workflow.md) 與相關的政策／服務規格；以工作涉及的邊界選擇要讀的文件。 |
| 如何操作、如何驗證、某次執行證明了什麼？ | 下方 operations 提供操作步驟；verification 分別提供驗收契約、程序、工具設計與有來源版本的紀錄。讀取證據時一併核對日期、source revision、環境與適用範圍。 |

資料夾表示文件用途，不代表規範效力。服務現況與仍適用但未完成的要求集中到各服務入口；`AGENTS.md` 保留 repository 工作規則，`CONTEXT.md` 與 `GLOSSARY.md` 保留跨服務契約。其餘已完成、過時或無現行維護價值的文件移入**原分類的 `archive/`**，保留原始日期、SHA、失敗與限制供追溯。

### 目前文件審查與驗收範圍：Local only（2026-12-01）

本輪只判斷 **Local** 使用的 source、設定、單一五-owner／400-book topology、操作與驗收。
Staging／Production 的部署、憑證、HA、容量及 promotion-template 工作不構成目前 Local
文件或 `verifyAll` 的完成前置條件；原歷史內容保留供日後獨立決策，不因此宣告已實作或通過。
相同的核心身分、持久化、fencing、replay 與 fail-closed 規則若在 Local 生效，仍須驗證。
**現行工具差異（尚未修復）：**`gradle/complete-verification.gradle.kts` 的 `verifyAll`
仍依賴 `manifestCheck`；`tools/kubernetes-tests` 的 `ManifestSchemaTest`
仍執行 `local`、`staging`、`production` 三種 render／static assertions，
包含歷史 Standard 15-owner profile。這是目前程式碼的實際測試選擇，
不能因文件採 Local-only 準則就宣稱已排除非 Local 測試。
如需真正縮小驗證執行範圍，必須另外修改並驗證具體測試 owner，
而非跳過 `manifestCheck`、關閉 CI 或把未執行測試填成 PASS。

ADR／plan 的待辦適用性須**先**依現行 source、後繼決策和 Local 驗收契約判斷，
再決定是否存在未完成義務。已被取代的設計即使原文曾標示 `accepted`，
仍應標示 `SUPERSEDED`／`HISTORICAL`／`NOT_APPLICABLE`，不得要求舊方案
的測試先 PASS 才能結束該方案；原始失敗與證據不能改寫成 PASS。
例如 [已封存 ADR-0013](adr/archive/0013-market-data-cdc-publication.md) 的 Market Data Outbox／Connect／Streamer
已由 [ADR-0015](adr/0015-local-portfolio-runtime-and-unified-market-data.md) 的
Unified Local 契約取代；ADR-0015 的資料與復原不變條件仍適用，
其保留 Standard legacy 的條款則由 [ADR-0018](adr/0018-single-five-owner-topology-and-unified-market-data.md) 取代。
新提出的可選擴充與尚未授權的研究，也不自動成為 Local complete gate。
此處是**適用範圍政策**，不宣稱全部 Active Markdown 已逐篇完成 source 契約審查。

### 文件生命週期與驗證紀錄

`docs/adr/` 保留**經現行 Local 契約確認仍適用、尚未完成實作或驗收的 ADR**；
已被正式取代、退休或確認不再適用的義務，不得僅因舊驗收未 PASS 就保持為目前的 blocker。
歸檔前仍須逐一核對 source、後繼權威、引用與唯一決策價值；`docs/plans/`
的有效實施工作不得只因日期久遠就移除；`docs/verification/` 的有效可執行 runbook
不得因歷史 PASS 已存在而歸檔。保留的驗證摘要須明確寫出來源版本、環境、
PASS／FAIL／SKIP、適用邊界及原始證據位置；歷史結果不代表現行來源碼已通過驗收。

一次性測試的完整 log、來源 hash、編譯輸出與失敗重試紀錄，原則上放在 run-owned `out/verification/`。若結果涉及重大架構決策、無法由現有測試重現的缺陷或獨立驗收責任，才保留必要的有日期驗證文件。整理舊檔前須確認 Issue／ADR 引用、唯一證據與替代入口；不應僅因文件日期久遠就刪除。英文操作程序採用簡短、單一動作的句子，保留技術條件及不確定性，不宣稱通過 ASD-STE100 官方字典認證。

## 依用途找文件

### 開發流程與實作指引

- [開發流程](development/development-workflow.md)：開始修改、設計、測試、檢查與交付的共同順序。
- [依賴管理](development/dependencies.md)：Gradle conventions、版本目錄、BOM 與 dependency locking 的 ownership。
- [資料庫實作指引](development/database-implementation-guide.md)：Flyway、schema 演進、connector 與驗證的實作入口；目標 topology 與資料擁有權見[平台資料庫規格](../services/docs/platform/database-architecture.md)。
- [領域參數與介面 review](development/domain-parameter-safety-refactor.md)：現行設計原則、review 指引與歷史修改批次；搭配 [PMD 政策](reference/pmd-quality-policy.md) 閱讀。
  需要設計或 code-smell 審查時，使用 `codebase-design` 與 `code-review` skills。

### 政策、契約與實作參考

| 涉及的工作 | 文件 |
| --- | --- |
| runtime 設定、profile 與設定權威 | [Runtime configuration](reference/runtime-configuration.md) |
| 交易邊界、原子性與 phase gates | [Transaction and consistency policy](reference/transaction-and-consistency-policy.md)；跨服務 identity、retry 與 recovery 見[平台契約](../services/docs/platform/consistency-recovery-identity-and-errors.md)。 |
| Account reservation 的責任與本地交易 | [Account 目前契約](../services/account-service/docs/README.md)；[Phase 6 參考紀錄（封存）](reference/archive/account-reservation-authority.md) |
| Risk admission 的持久化結果與恢復 | [Risk 目前契約](../services/risk-service/docs/README.md)；[Phase 7 參考紀錄（封存）](reference/archive/durable-risk-admission.md) |
| 離線 Market Reference 的輸入與輸出 | [官方來源契約](reference/market-reference-official-source-contract.md)、[每日 artifact 契約](reference/market-reference-artifact-contract.md) |
| Matching journal 的 Kafka 耐久性設定 | [Matching Kafka durability profile](reference/kafka-matching-durability-profile.md) |
| Java 靜態分析與開發者核准制的 PMD 規則集 | [PMD quality policy](reference/pmd-quality-policy.md) |
| Native C++ Google 風格與 clang-tidy 報告 | [Native static analysis](reference/native-static-analysis.md) |

兩項政策的原始決策與歷史驗證範圍，分別見 [PMD 擴充規格](plans/pmd-static-analysis-policy-expansion-spec.md)
與 [Native clang-tidy 試行規格](plans/archive/native-clang-tidy-google-spec.md)。現行執行方式仍以上表的參考文件與實際來源碼為準。

### 操作指南

- [繁體中文操作手冊](operations/operation-manual.zh-TW.md)：完整本機 lab 的建置、操作、認證、觀測與清理入口；首次做最小開發驗證可先走[本機開發](onboarding/local-development.md)。
- [Market Reference 核准流程](operations/market-reference-approval-workflow.md)：candidate、review、approval 與每日 artifact 的交付。
- [本機 registry 與資源生命週期](operations/local-registry-resource-lifecycle.md)：映像、建置快取、digest 保留、namespace ownership 與清理順序。

### 驗證、認證與執行紀錄

[本機 complete-local 驗證 runbook](verification/local-production-like-certification.md) 說明 `./gradlew verifyAll` 的唯一完整驗證入口。`verifyAllScope` 檢查已提交來源碼、所選 profile 與 Shell 數量門檻。部署前先完成適用的[部署測試預檢](development/development-workflow.md#deployment-tests)。[ADR 0011](adr/0011-local-production-like-certification-boundary.md) 定義本機程序、特定來源版本的執行紀錄，以及 staging／production promotion templates 的適用邊界。檔名中的 live 或 certification 須連同文件的環境和證據契約解讀。

| 要驗證或查核的範圍 | 文件及角色 |
| --- | --- |
| Native build 與 CTest | [Native verification](verification/native-verification.md)：透過 `./gradlew nativeTest` 執行既有 CMake/CTest suite，並說明須獨立 Kafka Broker 的測試與其驗收邊界。 |
| 靜態 Kubernetes manifest 契約 | [Manifest validation](verification/manifest-validation.md)：`manifestCheck` 驗證 Kustomize render 和 schema/probe 規則；不代表實際部署、資源或恢復行為已通過。 |
| GitHub focused CI | [Focused CI contract](verification/focused-ci-contract.md)：各 workflow 的 source-filter、測試與 evidence 分工；hosted workflow PASS 不等於目前 clean-source `verifyAll` 或完整 Local 驗收。 |
| Risk → Account reservation | [Account v2 live verification](verification/account-reservation-v2-live-verification.md)：跨 gRPC、Account、DB 與 outbox 的本機驗收程序。 |
| Risk → Matching 與 replay | [Risk-to-Matching deployed E2E](verification/risk-matching-command-e2e.md)：保留公開命令與實際 Kafka delivery；Risk／Kafka Connect 聯合重啟後的 equivalent replay 舊 operator 已依 [S5 範圍決策](plans/archive/shell-test-reduction-s5.md)退役，不視為目前部署測試的證明。 |
| CDC publication | [Risk／Account CDC verification](verification/cdc-publication-verification.md)：應用交易與 Connect／Kafka 觀察的證據分層、retained evidence 與共用觀察介面。 |
| Critical Matching Event consumers | [Repository verification 紀錄](verification/critical-matching-event-consumer-verification.md)、[S5 最終驗收](plans/archive/shell-test-reduction-s5.md#2026-11-09-final-s5-p6-evidence-and-handoff)：服務層 durable restart、`verifyKubernetes` 真實 PostgreSQL 故障／恢復及 Persistence 單 Pod 進度恢復。最終可執行來源 `1a3fa704` 的完整 P6 已於 2026-11-08 PASS；舊多 Pod／Kafka 無流量重啟矩陣仍屬刻意退役範圍。 |
| Gateway admission 與 FIX 整合 | [Gateway admission](verification/gateway-admission-verification.md)：目前契約、驗證方式與有日期的證據；[QuickFIX/J integration evidence](verification/archive/quickfixj-integration-evidence.md)：repository 內 FIX simulator 的整合驗證。 |
| Query 與 runtime market data | [Query certification](verification/archive/query-service-certification.md) 保留原 S5 雙副本／Redis 測試的歷史界線；現行 Local Query 為單副本且停用 Redis。[Unified Market Data Local 操作契約](../services/docs/platform/unified-market-data-local.md) 描述現行五分區來源、PostgreSQL 及 gRPC；[舊 Projection certification](verification/archive/runtime-market-data-projection-certification.md) 僅保留歷史證據，不是 Unified 驗收。 |
| 已退役的 Shell aggregate | [歷史 phase graph 與證據界線](verification/archive/local-certification-phase-dag.md)、[已退役的執行框架與 focused helper](verification/archive/local-certification-phase-dag-implementation.md)、[歷史重用量測](verification/archive/local-certification-reuse-measurement.md)。 |
| 2026-10-20 歷史開發驗證與吞吐量 | [Current development verification（歷史紀錄）](verification/archive/current-local-certification.md)：保留當時的 source、aggregate manifest、公開介面與復原 verdict，以及吞吐量量測。[S5 P6 紀錄](plans/archive/shell-test-reduction-s5.md#2026-11-09-final-s5-p6-evidence-and-handoff) 僅為當時來源的歷史驗收結果；現行完整本地驗收必須依 runbook 以當前已提交來源重新執行 `verifyAll`、核對證據及清理。[S6 CI 選擇與責任對照](plans/archive/shell-test-reduction-s6.md) 記錄 hosted 驗收範圍。 |
| 歷史認證證據的可用性 | [Evidence audit](verification/archive/local-certification-evidence-audit.md)：2026-10-18 歷史查核快照，區分 r13 完整歷史紀錄、r14 無法確認的整體完成狀態，以及原始檔缺失的引用；這些歷史來源的結果不代表現行 source 的 PASS。 |
| Schema 修改與當時驗證 | [Cleanup record](verification/archive/schema-contract-cleanup-record.md)、[Follow-up record](verification/archive/schema-contract-followup-record.md)、[Hardening record](verification/archive/schema-contract-hardening-record.md)：不同來源批次的 schema 決策與檢查紀錄。 |

### 能力狀態與演進計畫

- [Phase 1 能力清單](status/archive/phase-1-capability-inventory.md)：保留第一階段能力基線及當時證據；後續 ADR-0018／0019 的實作與驗收狀態，請查 owning Issues、現行來源與相符驗證結果。
- [Gateway session-aware scale-out plan（封存）](plans/archive/quickfix-gateway-session-scale-out.md)：記錄未選定的 multi-owner／standby 方案；現行 Local 只維護單一 Gateway 的 same-owner 恢復契約。

### AI 協作指引

AI 協作者先依根目錄 [AGENTS.md](../AGENTS.md) 執行 repository 工作；需要下列背景時，讀取對應指引：

- 進行領域探索、命名或決策修改時，讀[領域文件規則](agents/domain.md)。
- 查找或同步工作狀態時，讀 [Issue tracker](agents/issue-tracker.md)；處理 triage 時再讀 [label 對應](agents/triage-labels.md)。
- 執行會套用 Compose、Docker、kind 或 Kubernetes 資源的測試前，完成適用的[部署測試預檢](development/development-workflow.md#deployment-tests)。

## 依系統主題交叉查找

先從該主題的目標規格確認責任和契約，再按工作需要選擇實作參考、操作或驗證入口；所有主題的 capability 現況都回到 [Phase 1 能力清單](status/archive/phase-1-capability-inventory.md)。

| 主題 | 目標架構與契約入口 | 實作、操作或驗證入口 |
| --- | --- | --- |
| 系統邊界與主要資料流 | [System boundaries](../services/docs/architecture/system-boundaries.md)、[Eventing／CQRS](../services/docs/architecture/eventing-and-cqrs.md) | [CONTEXT.md](../CONTEXT.md)、[新人導覽](onboarding/README.md) |
| 每日 Market Reference 與 routing | [離線 Builder 契約](../config/market-reference/README.md)、[Artifact 契約](reference/market-reference-artifact-contract.md) | [官方來源](reference/market-reference-official-source-contract.md)、[核准流程](operations/market-reference-approval-workflow.md)；[舊架構說明](../services/docs/architecture/archive/routing-policy-projection.md)僅供歷史查考 |
| FIX Gateway 與 admission | [Gateway 規格](../services/quickfix-gateway/docs/README.md)、[Gateway admission operations](../services/docs/platform/gateway-admission-operations.md) | [Admission 驗證](verification/gateway-admission-verification.md)、[QuickFIX/J 整合](verification/archive/quickfixj-integration-evidence.md)、[封存的 Scale-out 研究](plans/archive/quickfix-gateway-session-scale-out.md) |
| Risk 與 Account | [Risk 現況契約](../services/risk-service/docs/README.md)、[Account 現況契約](../services/account-service/docs/README.md)、[v2 wire contracts](../services/docs/contracts/v2-domain-contracts.md) | [Phase 6/7 歷史紀錄](reference/archive/account-reservation-authority.md)、[Reservation 驗證](verification/account-reservation-v2-live-verification.md) |
| Native Matching、Kafka 與恢復 | [Matching ingress](../services/docs/architecture/matching-ingress.md)、[Matching fleet recovery](../services/docs/platform/matching-fleet-recovery.md)、[Kafka events](../services/docs/contracts/kafka-events.md) | [Kafka durability profile](reference/kafka-matching-durability-profile.md)、[Risk-to-Matching E2E](verification/risk-matching-command-e2e.md)、[Consumer durable restart 驗證](verification/critical-matching-event-consumer-verification.md)、[現行 R11 故障驗收](plans/archive/shell-test-reduction-s5.md) |
| Projection、Query 與市場資料 | [Persistence 規格](../services/persistence/docs/README.md)、[Query 規格](../services/docs/query-service/README.md)、[Unified Market Data Local](../services/docs/platform/unified-market-data-local.md) | [Query 驗證與歷史 S5 範圍](verification/archive/query-service-certification.md)、[舊 Projection rebuild](../services/docs/platform/archive/marketdata-projection-rebuild.md) 與[歷史 certification](verification/archive/runtime-market-data-projection-certification.md)；後兩者不可用於現行 Unified 復原 |
| DB、交易與 CDC | [Database topology](../services/docs/platform/database-architecture.md)、[Consistency／recovery 契約](../services/docs/platform/consistency-recovery-identity-and-errors.md) | [交易政策](reference/transaction-and-consistency-policy.md)、[DB 實作指引](development/database-implementation-guide.md)、[CDC verification](verification/cdc-publication-verification.md) |
| 本機環境、部署與驗證 | [開發流程](development/development-workflow.md)、[依賴與工具鏈](development/dependencies.md)、[Deployment](../services/docs/platform/deployment.md)、[Testing](../services/docs/platform/testing.md) | [最小本機開發](onboarding/local-development.md)、[操作手冊](operations/operation-manual.zh-TW.md)、[完整本機認證](verification/local-production-like-certification.md) |

## 架構決策、研究與歷史

ADR 保存選擇理由與取代關係。閱讀各篇的 status、context 與後續決策；其中 context 描述的是作成決策當時的條件。

| 決策主題 | ADR |
| --- | --- |
| Java 品質與介面 | [0001 PMD adoption](adr/0001-pmd-quality-policy.md)、[0002 Domain values](adr/0002-domain-values-for-wide-call-boundaries.md)；現行品質規則見 [PMD policy](reference/pmd-quality-policy.md)。 |
| Account／Risk aggregate ownership | [0003 Account roots](adr/0003-separate-account-authority-aggregate-roots.md)、[0004 Risk Admission root](adr/0004-risk-admission-aggregate-root.md)；保留尚未獨立證實完成全部驗收義務的決策，現況以 [Account](../services/account-service/docs/README.md)／[Risk](../services/risk-service/docs/README.md) 契約為準。 |
| Market Reference 決策鏈 | [0005 Routing Policy（封存）](adr/archive/0005-market-reference-routing-policy.md)、[0006 One policy per day（封存）](adr/archive/0006-one-routing-policy-per-trading-day.md)、[0008 Offline artifact（保留）](adr/0008-offline-market-reference-artifact.md)；0005／0006 已被後續決策取代。 |
| Cutover 與 runtime ownership | [0007 Retire pre-release compatibility](adr/0007-retire-pre-release-compatibility.md)、[0009 Kafka-journaled Matching](adr/0009-kafka-journaled-lmax-matching.md)、[0010 Fixed fleet／Gateway admission](adr/0010-fixed-matching-fleet-and-admission.md) |
| 認證邊界 | [0011 Local certification／environment promotion](adr/0011-local-production-like-certification-boundary.md) |

研究文件保留當時的選型依據：[多節點 kind 的 Kafka／Debezium 拓撲研究（封存）](research/archive/kafka-debezium-multinode-kind.md)與 [kind worker loss 的儲存／恢復判斷](research/archive/kind-storage-worker-loss.md)。採用前應核對研究日期、適用條件與現行 executable 配置。

[Archive 索引](archive/README.md) 逐份說明歷史文件的歸檔理由與現行替代來源，包含舊 Phase 0／1／4／5 紀錄、field-typing gates、Taiwan master plan、舊重構計畫、品質研究、文件整理及 Kubernetes startup 調查。歷史日期、來源版本與失敗／阻擋結果按原有範圍閱讀；其中保留的靜態 acceptance sections 仍有其檢查用途。

根目錄三個舊入口保留相容轉址：[Parameter-safety](domain-parameter-safety-refactor.md)、[Taiwan refactor plan](taiwan-event-driven-refactor-plan.md)、[Kubernetes workload startup](local-production-like-kubernetes-workload-startup.md)。建立新連結時使用它們指向的 canonical 文件。
