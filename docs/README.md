# SimpleMatch 文件導覽

這裡是開發者與 AI 協作者的文件入口。**現況契約優先查看[每服務單一維護入口](../services/docs/README.md)**；根目錄 [CONTEXT.md](../CONTEXT.md)、[GLOSSARY.md](../GLOSSARY.md) 定義跨服務語言與邊界。實作狀態以現行 source、有效設定、測試與 owning GitHub Issues 為準。

## 新加入成員的閱讀順序

1. [系統與文件上手](onboarding/README.md)：看懂主要訂單路徑、各服務的責任，以及目標設計與實作現況的查閱方式。
2. [本機開發](onboarding/local-development.md)：依 Java 或 native 工作範圍準備工具，完成最小建置與測試。
3. [第一次修改](onboarding/first-change.md)：從 Issue 與驗收條件找到 owning module、規格和測試，完成範圍明確的修改與驗證。

## 先判斷需要哪一種依據

| 要回答的問題 | 權威入口與閱讀方式 |
| --- | --- |
| 業務名詞是什麼、誰擁有哪項責任？ | 根目錄 [CONTEXT.md](../CONTEXT.md) 集中描述多個 bounded contexts 的領域語言、ownership 與不變條件。 |
| 系統應如何設計、跨服務契約是什麼？ | [目標規格入口](../services/docs/README.md)；[ADR](#架構決策)。 |
| 目前實作了什麼、還欠哪種證據？ | Owning Issues、目前 source、設定及 source-aligned 測試證據。 |
| 工作現在是 open、blocked、assigned 還是 completed？ | [GitHub Issues](https://github.com/WenHsuanYu/SimpleMatch/issues)；[Issue tracker 規則](agents/issue-tracker.md)。 |
| 修改時應遵守哪些流程與規則？ | [AGENTS.md](../AGENTS.md)、[開發流程](development/development-workflow.md) 與相關的政策／服務規格；以工作涉及的邊界選擇要讀的文件。 |
| 如何操作、如何驗證？ | Operations 提供操作步驟；verification 提供現行驗收契約及程序。 |

文件管理依[開發流程](development/development-workflow.md#6-keep-documentation-in-sync)：現行規格、操作程序與正在實現的 ADR／plan 為有效文件；archive 僅保存原始退役設計，不保存歷史流水帳。

### 目前文件審查與驗收範圍：Local only

目前只將 **Local** source、設定、單一五-owner／400-book topology、操作與驗收作為完整驗收目標。
Staging／Production 的部署、憑證、HA、容量及 promotion-template 工作不構成目前 Local
文件或 Local 驗收的完成前置條件。
相同的核心身分、持久化、fencing、replay 與 fail-closed 規則若在 Local 生效，仍須驗證。
`:tools:kubernetes-tests:manifestTest` 中的 `ManifestSchemaTest`
正向驗證 Local render，並以負向測試明確拒絕
`test`、`staging`、`production` 作為驗證 profile，
**並未**驗證那些環境的 manifest。這些是目前 source-selected
的必要測試，不可為縮小 Local 範圍而跳過或改寫成 PASS。

ADR／plan 的待辦適用性須依現行 source、有效決策和 Local 驗收契約判斷。已被取代或不再適用的義務直接移除，保留仍有效的契約與未完成事項；尚未授權的研究不構成 Local gate。

## 依用途找文件

### 開發流程與實作指引

- [開發流程](development/development-workflow.md)：開始修改、設計、測試、檢查與交付的共同順序。
- [依賴管理](development/dependencies.md)：Gradle conventions、版本目錄、BOM 與 dependency locking 的 ownership。
- [資料庫實作指引](development/database-implementation-guide.md)：Flyway、schema 演進、connector 與驗證的實作入口；目標 topology 與資料擁有權見[平台資料庫規格](../services/docs/platform/database-architecture.md)。
- [領域參數與介面 review](development/domain-parameter-safety-refactor.md)：現行設計原則與 review 指引；搭配 [PMD 政策](reference/pmd-quality-policy.md) 閱讀。
  需要設計或 code-smell 審查時，使用 `codebase-design` 與 `code-review` skills。

### 政策、契約與實作參考

| 涉及的工作 | 文件 |
| --- | --- |
| runtime 設定、profile 與設定權威 | [Runtime configuration](reference/runtime-configuration.md) |
| 交易邊界、原子性與 phase gates | [Transaction and consistency policy](reference/transaction-and-consistency-policy.md)；跨服務 identity、retry 與 recovery 見[平台契約](../services/docs/platform/consistency-recovery-identity-and-errors.md)。 |
| Account reservation 的責任與本地交易 | [Account 目前契約](../services/account-service/docs/README.md) |
| Risk admission 的持久化結果與恢復 | [Risk 目前契約](../services/risk-service/docs/README.md) |
| 離線 Market Reference 的輸入與輸出 | [官方來源契約](reference/market-reference-official-source-contract.md)、[每日 artifact 契約](reference/market-reference-artifact-contract.md) |
| Matching journal 的 Kafka 耐久性設定 | [Matching Kafka durability profile](reference/kafka-matching-durability-profile.md) |
| Java 靜態分析與開發者核准制的 PMD 規則集 | [PMD quality policy](reference/pmd-quality-policy.md) |
| Native C++ Google 風格與 clang-tidy 報告 | [Native static analysis](reference/native-static-analysis.md) |

### 操作指南

- [繁體中文操作手冊](operations/operation-manual.zh-TW.md)：完整本機 lab 的建置、操作、認證、觀測與清理入口；首次做最小開發驗證可先走[本機開發](onboarding/local-development.md)。
- [Market Reference 每日建置](operations/market-reference-approval-workflow.md)：唯一 FINAL artifact 與交付。
- [本機 registry 與資源生命週期](operations/local-registry-resource-lifecycle.md)：映像、建置快取、digest 保留、namespace ownership 與清理順序。

### 目前的驗證與驗收入口

[Complete Local 驗證 runbook](verification/local-production-like-certification.md) 定義 L0–L3 驗收與原生驗證入口。部署前須完成[預檢](development/development-workflow.md#deployment-tests)；正式驗收須使用乾淨且穩定的已提交來源，同一 Docker daemon 上的固定標籤驗證須序列執行。[Matching Local 安全、功能與驗收](plans/matching-local-safety-and-verification.md) 定義 Matching 的現行要求；[ADR-0020](adr/0020-native-verification-gates-not-custom-verdicts.md) 定義原生 Gate、證據與資源清理權威。

| 要驗證或查核的範圍 | 文件及角色 |
| --- | --- |
| Native build 與 CTest | [Native verification](verification/native-verification.md)：透過 `./gradlew nativeTest` 執行既有 CMake/CTest suite，並說明須獨立 Kafka Broker 的測試與其驗收邊界。 |
| 靜態 Kubernetes manifest 契約 | [Manifest validation](verification/manifest-validation.md)：`:tools:kubernetes-tests:manifestTest` 驗證 Kustomize render 和 schema/probe 規則；不代表實際部署、資源或恢復行為已通過。 |
| GitHub focused CI | [Focused CI contract](verification/focused-ci-contract.md)：各 workflow 的 source-filter、測試與 evidence 分工；hosted workflow PASS 不等於目前 clean-source 完整 Local 驗收。 |
| Risk → Account reservation | [Account v2 live verification](verification/account-reservation-v2-live-verification.md)：跨 gRPC、Account、DB 與 outbox 的本機驗收程序。 |
| Risk → Matching 命令 | [Risk-to-Matching deployed E2E](verification/risk-matching-command-e2e.md)：focused Kubernetes/Jupiter 命令鏈契約。 |
| CDC publication | [Risk／Account CDC verification](verification/cdc-publication-verification.md)：應用交易與 Connect／Kafka 觀察的證據分層、retained evidence 與共用觀察介面。 |
| Critical Matching Event consumers | [Critical consumer verification](verification/critical-matching-event-consumer-verification.md)：查閱 Persistence、Account、Gateway 的 durable consumption/restart 契約；對應實際測試與 Local 部署前提查核。 |
| Gateway admission 與 FIX 整合 | [Gateway admission](verification/gateway-admission-verification.md)：目前的 admission/FIX 契約與驗證；測試以當前服務來源與 JUnit owner 為準。 |
| Query 與 Unified Market Data | [Unified Market Data Local 契約](../services/docs/platform/unified-market-data-local.md)：五分區資料來源、PostgreSQL、gRPC；[Query service 契約](../services/docs/query-service/README.md)：現行查詢與授權邊界。Local 不執行已退役的 Streamer／Redis 測試。 |

### AI 協作指引

AI 協作者先依根目錄 [AGENTS.md](../AGENTS.md) 執行 repository 工作；需要下列背景時，讀取對應指引：

- 進行領域探索、命名或決策修改時，讀[領域文件規則](agents/domain.md)。
- 查找或同步工作狀態時，讀 [Issue tracker](agents/issue-tracker.md)；處理 triage 時再讀 [label 對應](agents/triage-labels.md)。
- 執行會套用 Compose、Docker、kind 或 Kubernetes 資源的測試前，完成適用的[部署測試預檢](development/development-workflow.md#deployment-tests)。

## 依系統主題交叉查找

先從該主題的現行規格確認責任與契約，再選擇實作、操作或驗證入口；完成狀態以目前來源碼、現行 Issues 與有效 Gate 結果為準。

| 主題 | 目標架構與契約入口 | 實作、操作或驗證入口 |
| --- | --- | --- |
| 系統邊界與主要資料流 | [System boundaries](../services/docs/architecture/system-boundaries.md)、[Eventing／CQRS](../services/docs/architecture/eventing-and-cqrs.md) | [CONTEXT.md](../CONTEXT.md)、[新人導覽](onboarding/README.md) |
| 每日 Market Reference 與 routing | [離線 Builder 契約](../config/market-reference/README.md)、[Artifact 契約](reference/market-reference-artifact-contract.md) | [官方來源](reference/market-reference-official-source-contract.md)、[核准流程](operations/market-reference-approval-workflow.md) |
| FIX Gateway 與 admission | [Gateway 規格](../services/quickfix-gateway/docs/README.md)、[Gateway admission operations](../services/docs/platform/gateway-admission-operations.md) | [Admission 驗證](verification/gateway-admission-verification.md) |
| Risk 與 Account | [Risk 現況契約](../services/risk-service/docs/README.md)、[Account 現況契約](../services/account-service/docs/README.md)、[v2 wire contracts](../services/docs/contracts/v2-domain-contracts.md) | [Reservation 驗證](verification/account-reservation-v2-live-verification.md) |
| Native Matching、Kafka 與恢復 | [Matching Local 安全與驗收主文件](plans/matching-local-safety-and-verification.md)、[Matching ingress](../services/docs/architecture/matching-ingress.md)、[Kafka events](../services/docs/contracts/kafka-events.md) | [Matching fleet recovery](../services/docs/platform/matching-fleet-recovery.md)、[Kafka durability profile](reference/kafka-matching-durability-profile.md)、[Risk-to-Matching E2E](verification/risk-matching-command-e2e.md)、[Consumer durable restart 驗證](verification/critical-matching-event-consumer-verification.md) |
| Projection、Query 與市場資料 | [Persistence 規格](../services/persistence/docs/README.md)、[Query 規格](../services/docs/query-service/README.md)、[Unified Market Data Local](../services/docs/platform/unified-market-data-local.md) | [Query rebuild](../services/docs/platform/query-service-rebuild.md)、[Local 驗證](verification/local-production-like-certification.md) |
| DB、交易與 CDC | [Database topology](../services/docs/platform/database-architecture.md)、[Consistency／recovery 契約](../services/docs/platform/consistency-recovery-identity-and-errors.md) | [交易政策](reference/transaction-and-consistency-policy.md)、[DB 實作指引](development/database-implementation-guide.md)、[CDC verification](verification/cdc-publication-verification.md) |
| 本機環境、部署與驗證 | [開發流程](development/development-workflow.md)、[依賴與工具鏈](development/dependencies.md)、[Deployment](../services/docs/platform/deployment.md)、[Testing](../services/docs/platform/testing.md) | [最小本機開發](onboarding/local-development.md)、[操作手冊](operations/operation-manual.zh-TW.md)、[完整本機認證](verification/local-production-like-certification.md) |

## 架構決策

| 決策主題 | ADR |
| --- | --- |
| Java 品質與介面 | [0001 PMD adoption](adr/0001-pmd-quality-policy.md)、[0002 Domain values](adr/0002-domain-values-for-wide-call-boundaries.md)；現行品質規則見 [PMD policy](reference/pmd-quality-policy.md)。 |
| Account／Risk aggregate ownership | [0003 Account roots](adr/0003-separate-account-authority-aggregate-roots.md)、[0004 Risk Admission root](adr/0004-risk-admission-aggregate-root.md)；保留尚未獨立證實完成全部驗收義務的決策，現況以 [Account](../services/account-service/docs/README.md)／[Risk](../services/risk-service/docs/README.md) 契約為準。 |
| Market Reference | [0008 Offline artifact](adr/0008-offline-market-reference-artifact.md) |
| Cutover 與 runtime ownership | [0007 Retire pre-release compatibility](adr/0007-retire-pre-release-compatibility.md)、[0009 Kafka-journaled Matching](adr/0009-kafka-journaled-lmax-matching.md)、[0010 Fixed fleet／Gateway admission](adr/0010-fixed-matching-fleet-and-admission.md) |
| 認證邊界 | [0011 Local certification／environment promotion](adr/0011-local-production-like-certification-boundary.md) |
